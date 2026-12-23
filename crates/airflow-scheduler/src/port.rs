//! The scheduler's manual-run loop.
//!
//! Sources: `jobs/scheduler_job_runner.py:3163-3262` (`_start_queued_dagruns`),
//! `:765-806` in `models/dagrun.py` (running runs to examine), `:1279-1478`
//! (`DagRun.update_state`), `:1720-1837` (`_get_ready_tis`), `:2659-2760` (`schedule_tis`),
//! `:690-1233` (critical section: pool, advisory lock, queue) and
//! `jobs/job.py:283-302,411-424` (job row and heartbeat).
//!
//! Scope: enough to drive a manual run with `all_success` upstreams, retries and deferred tasks to
//! a terminal state with the Python worker. See `docs/research/scheduler.md` for what is deferred.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Acquire, PgPool, Postgres, Row, Transaction};

use airflow_config::executor::{
    CELERY_EXECUTOR_PATH, ExecutorName, LOCAL_EXECUTOR_PATH, resolve_executor_name,
};
use airflow_dags::task_settings::DagTasks;
use airflow_executor::{BundleInfo, TiRef, Workload, WorkloadType, frame, publish, token};
use airflow_timetable::RunInfo;

#[path = "schedule.rs"]
mod schedule;

#[path = "dag_changed.rs"]
mod dag_changed;

/// `DBLocks.SCHEDULER_CRITICAL_SECTION` (`utils/db.py`).
const SCHEDULER_LOCK: i64 = 2;

/// The public map index/region of a TI row (`task_instance.region_index`; the sentinel region is
/// "no region"). Shared by the Dag and task callback contexts.
pub(crate) fn ti_json(row: &sqlx::postgres::PgRow) -> Value {
    let sentinel = "00000000-0000-0000-0000-000000000000";
    let region_id: String = row.get("region_id");
    let (region_id, region_index) = if region_id == sentinel {
        (None, None)
    } else {
        (Some(region_id), row.get::<Option<i32>, _>("region_index"))
    };
    json!({
        "id": row.get::<String, _>("id"),
        "task_id": row.get::<String, _>("task_id"),
        "dag_id": row.get::<String, _>("dag_id"),
        "run_id": row.get::<String, _>("run_id"),
        "try_number": row.get::<i32, _>("try_number"),
        "dag_version_id": row.get::<Option<String>, _>("dag_version_id"),
        "map_index": row.get::<i32, _>("map_index"),
        "region_id": region_id,
        "region_index": region_index,
        "hostname": row.get::<Option<String>, _>("hostname"),
        "context_carrier": row.try_get::<Option<Value>, _>("context_carrier").ok().flatten(),
        "queue": row.get::<String, _>("queue"),
    })
}

/// The Execution API `DagRun` the callback contexts carry (`taskinstance.py:376-405`).
pub(crate) fn run_json(row: &sqlx::postgres::PgRow, dag_id: &str, run_id: &str) -> Value {
    json!({
        "dag_id": dag_id,
        "run_id": run_id,
        "logical_date": isoformat_z(row.get("logical_date")),
        "data_interval_start": isoformat_z(row.get("data_interval_start")),
        "data_interval_end": isoformat_z(row.get("data_interval_end")),
        "run_after": isoformat_z(row.get("run_after")),
        "start_date": isoformat_z(row.get("start_date")),
        "end_date": isoformat_z(row.get("end_date")),
        "clear_number": row.get::<i32, _>("clear_number"),
        "run_type": row.get::<String, _>("run_type"),
        "state": row.get::<String, _>("state"),
        "conf": row.try_get::<Option<Value>, _>("conf").ok().flatten(),
        "triggering_user_name": row.get::<Option<String>, _>("triggering_user_name"),
        "consumed_asset_events": [],
        "partition_key": row.get::<Option<String>, _>("partition_key"),
        "partition_date": isoformat_z(row.get("partition_date")),
        "note": row.get::<Option<String>, _>("note"),
        "team_name": Value::Null,
    })
}

/// `datetime.isoformat()` with `Z`, the format the API writes.
fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|dt| {
        let base = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
        let micros = dt.timestamp_subsec_micros();
        if micros == 0 {
            format!("{base}Z")
        } else {
            format!("{base}.{micros:06}Z")
        }
    })
}

/// One Dag's stored data is unusable: it did not decode, or it is not the shape the scheduler
/// reads. Unlike a database failure this skips only that Dag for the pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagDataError {
    pub dag_id: String,
    pub version: Option<String>,
    pub reason: String,
}

impl std::fmt::Display for DagDataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.version {
            Some(version) => write!(
                f,
                "dag {} version {}: {}",
                self.dag_id, version, self.reason
            ),
            None => write!(f, "dag {}: {}", self.dag_id, self.reason),
        }
    }
}

#[derive(Debug)]
pub enum SchedulerError {
    Database(sqlx::Error),
    /// A Dag's data, never the database: the pass logs it and moves on to the next Dag.
    DagData(DagDataError),
    Workload(airflow_executor::TokenError),
    Publish(airflow_executor::PublishError),
    /// A task's executor config could not be decoded while creating its run's task instances.
    ExecutorConfig(String),
    /// `[core] executor` is unusable or names an executor this build cannot run.
    Executor(String),
}

impl std::fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchedulerError::Database(err) => write!(f, "database: {err}"),
            SchedulerError::DagData(err) => write!(f, "{err}"),
            SchedulerError::Workload(err) => write!(f, "workload token: {err}"),
            SchedulerError::Publish(err) => write!(f, "publish: {err}"),
            SchedulerError::ExecutorConfig(message) => write!(f, "executor config: {message}"),
            SchedulerError::Executor(message) => write!(f, "executor: {message}"),
        }
    }
}

impl std::error::Error for SchedulerError {}

impl From<sqlx::Error> for SchedulerError {
    fn from(err: sqlx::Error) -> Self {
        SchedulerError::Database(err)
    }
}

impl From<DagDataError> for SchedulerError {
    fn from(err: DagDataError) -> Self {
        SchedulerError::DagData(err)
    }
}

/// One Dag's unusable data as the error the pass logs and skips.
fn dag_data_error(
    dag_id: &str,
    version: Option<&str>,
    reason: impl Into<String>,
) -> SchedulerError {
    DagDataError {
        dag_id: dag_id.to_string(),
        version: version.map(str::to_string),
        reason: reason.into(),
    }
    .into()
}

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub redis_url: String,
    pub heartbeat_secs: f64,
    pub idle_sleep_secs: f64,
    pub parallel_slots: i64,
    pub max_dagruns_per_loop: i64,
    pub max_dagruns_per_loop_to_schedule: i64,
    pub max_tis_per_query: i64,
    pub orphaned_check_interval_secs: f64,
    pub task_queued_timeout_secs: f64,
    pub stuck_retries: i64,
    /// `[scheduler] num_runs` (`-1` is unlimited).
    pub num_runs: i64,
    /// `[scheduler] only_idle`.
    pub only_idle: bool,
    /// `[core] max_consecutive_failed_dag_runs_per_dag`: the auto-pause limit of a serialized
    /// Dag that does not carry its own value (3.4.1 folds it in at parse time).
    pub max_consecutive_failed_dag_runs: i64,
}

impl SchedulerConfig {
    pub fn from_config() -> Self {
        let number = |section: &str, key: &str, fallback: f64| {
            airflow_config::get(section, key)
                .and_then(|value| value.trim().parse::<f64>().ok())
                .filter(|value| *value > 0.0)
                .unwrap_or(fallback)
        };
        SchedulerConfig {
            num_runs: airflow_config::get("scheduler", "num_runs")
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(-1),
            only_idle: airflow_config::get("scheduler", "only_idle")
                .and_then(|value| airflow_config::parse_bool(&value))
                .unwrap_or(false),
            redis_url: std::env::var("RUST_SCHEDULER_REDIS_URL")
                .unwrap_or_else(|_| "redis://localhost:16379/0".to_string()),
            heartbeat_secs: number("scheduler", "scheduler_heartbeat_sec", 5.0),
            idle_sleep_secs: number("scheduler", "scheduler_idle_sleep_time", 1.0),
            parallel_slots: number("core", "parallelism", 32.0) as i64,
            max_dagruns_per_loop: number("scheduler", "max_dagruns_to_create_per_loop", 10.0)
                as i64,
            max_dagruns_per_loop_to_schedule: number(
                "scheduler",
                "max_dagruns_per_loop_to_schedule",
                20.0,
            ) as i64,
            max_tis_per_query: number("scheduler", "max_tis_per_query", 16.0) as i64,
            orphaned_check_interval_secs: number(
                "scheduler",
                "orphaned_tasks_check_interval",
                300.0,
            ),
            task_queued_timeout_secs: number("scheduler", "task_queued_timeout", 600.0),
            stuck_retries: airflow_config::get("scheduler", "num_stuck_in_queued_retries")
                .and_then(|value| value.trim().parse().ok())
                .unwrap_or(2),
            max_consecutive_failed_dag_runs: airflow_config::get(
                "core",
                "max_consecutive_failed_dag_runs_per_dag",
            )
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(0),
        }
    }
}

/// Scheduler run flags (`cli_config.py`: `-n/--num-runs`, `-i/--only-idle`, `--no-only-idle`).
/// `None` means the flag was not passed, so the config value applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RunOptions {
    pub num_runs: Option<i64>,
    pub only_idle: Option<bool>,
}

/// Parse the run flags: tri-state `only_idle` (last flag wins) and integer `num_runs`. Unknown
/// flags are ignored as before; a missing or non-integer `--num-runs` value is an argparse error.
pub fn parse_run_options<I>(args: I) -> Result<RunOptions, String>
where
    I: IntoIterator<Item = String>,
{
    let args: Vec<String> = args.into_iter().collect();
    let mut options = RunOptions::default();
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        match arg {
            "--only-idle" | "-i" => options.only_idle = Some(true),
            "--no-only-idle" => options.only_idle = Some(false),
            "--num-runs" | "-n" => {
                let value = args
                    .get(index + 1)
                    .ok_or_else(|| format!("argument {arg}: expected one argument"))?;
                options.num_runs = Some(
                    value
                        .parse::<i64>()
                        .map_err(|_| format!("argument {arg}: invalid int value: '{value}'"))?,
                );
                index += 1;
            }
            _ => {
                if let Some(value) = arg
                    .strip_prefix("--num-runs=")
                    .or_else(|| arg.strip_prefix("-n").filter(|value| !value.is_empty()))
                {
                    options.num_runs = Some(value.parse::<i64>().map_err(|_| {
                        format!("argument --num-runs: invalid int value: '{value}'")
                    })?);
                }
            }
        }
        index += 1;
    }
    Ok(options)
}

/// `scheduler_command.py`: an explicit `--only-idle` without a positive run limit.
pub const ONLY_IDLE_ERROR: &str =
    "The --only-idle flag requires --num-runs to be set to a positive number.";

/// `scheduler_command.py`: config-enabled `only_idle` has no effect without a positive run limit.
pub const ONLY_IDLE_WARNING: &str = "`[scheduler] only_idle` is enabled but has no effect because the run limit is not a positive number; set --num-runs or `[scheduler] num_runs` to a positive number.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRun {
    pub num_runs: i64,
    pub only_idle: bool,
    pub warning: Option<&'static str>,
}

/// Apply `--only-idle` / `--no-only-idle` and `--num-runs` over the config values.
pub fn resolve_run_options(
    config: &SchedulerConfig,
    options: RunOptions,
) -> Result<ResolvedRun, String> {
    let num_runs = options.num_runs.unwrap_or(config.num_runs);
    let only_idle = options.only_idle.unwrap_or(config.only_idle);
    if only_idle && num_runs <= 0 {
        if options.only_idle == Some(true) {
            return Err(ONLY_IDLE_ERROR.to_string());
        }
        return Ok(ResolvedRun {
            num_runs,
            only_idle,
            warning: Some(ONLY_IDLE_WARNING),
        });
    }
    Ok(ResolvedRun {
        num_runs,
        only_idle,
        warning: None,
    })
}

/// `(dag_version_id, dag_hash, effective tasks)` of one cached Dag.
type EffectiveEntry = (String, String, Arc<DagTasks>);

pub struct Scheduler {
    pool: &'static PgPool,
    pub job_id: i32,
    config: SchedulerConfig,
    last_adoption: std::sync::Mutex<Option<std::time::Instant>>,
    last_drain: std::sync::Mutex<Option<std::time::Instant>>,
    last_heartbeat_check: std::sync::Mutex<Option<std::time::Instant>>,
    last_orphanage: std::sync::Mutex<Option<std::time::Instant>>,
    last_executor_events: std::sync::Mutex<Option<std::time::Instant>>,
    executor_events_down: std::sync::Mutex<Option<std::time::Instant>>,
    /// Where the Celery result rows live; `Unsupported` for a redis:// or rpc:// backend.
    result_source: crate::executor_events::ResultSource,
    /// `(dag_id, dag_version_id)` of asset timetables already reported as not ported.
    pub(crate) warned_asset_timetables: std::sync::Mutex<HashSet<String>>,
    /// `(dag_id, name, uri)` of unreachable rollup assets already warned about
    /// (`_partition_unreachable_seen`).
    pub(crate) partition_unreachable_seen: std::sync::Mutex<HashSet<(String, String, String)>>,
    /// Parsed Dag facts, bounded and reconciled by `(dag_version_id, dag_hash)` (ADR-033).
    dag_cache: std::sync::Mutex<crate::dag_cache::DagCache>,
    /// Backoff per run whose scheduling errored, so a broken run does not hot-loop.
    run_failures: std::sync::Mutex<HashMap<String, (u32, std::time::Instant)>>,
    /// Effective tasks per Dag, keyed by `dag_version_id` plus `dag_hash`: `write_dag` can rewrite
    /// a version row in place, so the version id alone is not a safe key.
    effective: std::sync::Mutex<HashMap<String, EffectiveEntry>>,
    /// The parsed `[core] executor` list, validated at start.
    executors: Vec<ExecutorName>,
}

/// The latest version of a Dag and its hash. `serialized_dag` keeps one row per Dag version,
/// so a read must order by `dag_version.version_number` (3.4.1 `DagVersion.get_latest_version`)
/// and never filter by `dag_id` alone.
pub(crate) async fn latest_dag_version<'e, E>(
    executor: E,
    dag_id: &str,
) -> Result<Option<(String, String)>, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let row = sqlx::query(
        r#"
        select s.dag_version_id::text as version, s.dag_hash
          from serialized_dag s
          join dag_version v on v.id = s.dag_version_id
         where s.dag_id = $1
         order by v.version_number desc
         limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(executor)
    .await?;
    Ok(row.map(|row| (row.get("version"), row.get("dag_hash"))))
}

/// The stored document of one Dag version, read by `dag_version_id`, decoding the compressed
/// form (`[core] compress_serialized_dags` leaves `data` JSON null). A payload that does not
/// decode is that Dag's problem, not the pass's: [`SchedulerError::DagData`] names it.
pub(crate) async fn dag_document<'e, E>(
    executor: E,
    dag_id: &str,
    version: &str,
) -> Result<Option<Value>, SchedulerError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let row = sqlx::query(
        "select data, data_compressed from serialized_dag where dag_version_id = $1::uuid",
    )
    .bind(version)
    .fetch_optional(executor)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let stored: Option<Value> = row.try_get("data")?;
    let data = match stored.filter(|value| !value.is_null()) {
        Some(data) => data,
        None => {
            let compressed: Option<Vec<u8>> = row.try_get("data_compressed")?;
            let Some(blob) = compressed else {
                return Ok(None);
            };
            match airflow_db::decode_compressed_payload(&blob) {
                Ok(data) => data,
                Err(reason) => return Err(dag_data_error(dag_id, Some(version), reason)),
            }
        }
    };
    check_dag_shape(dag_id, version, &data)?;
    Ok(Some(data))
}

/// The shape every scheduler reader indexes: an object with a `dag` object whose `tasks` is a
/// list of entries carrying a task id. Valid JSON of another shape is unreadable, never an
/// empty Dag (which would look finished and could fail or remove its task instances).
fn check_dag_shape(dag_id: &str, version: &str, data: &Value) -> Result<(), SchedulerError> {
    let Some(dag) = data.get("dag") else {
        return Err(dag_data_error(
            dag_id,
            Some(version),
            "stored data has no 'dag' object",
        ));
    };
    if !dag.is_object() {
        return Err(dag_data_error(
            dag_id,
            Some(version),
            "stored 'dag' is not an object",
        ));
    }
    let Some(tasks) = dag.get("tasks").and_then(Value::as_array) else {
        return Err(dag_data_error(
            dag_id,
            Some(version),
            "stored Dag has no 'tasks' list",
        ));
    };
    if tasks.iter().any(|task| {
        task.get("__var")
            .and_then(|raw| raw.get("task_id"))
            .and_then(Value::as_str)
            .is_none()
    }) {
        return Err(dag_data_error(
            dag_id,
            Some(version),
            "stored Dag has a task without a task_id",
        ));
    }
    Ok(())
}

/// The latest version of several Dags, one row per Dag (`distinct on`).
pub(crate) async fn latest_dag_versions<'e, E>(
    executor: E,
    dag_ids: &[String],
) -> Result<Vec<(String, String, String)>, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let rows = sqlx::query(
        r#"
        select distinct on (s.dag_id) s.dag_id, s.dag_version_id::text as version, s.dag_hash
          from serialized_dag s
          join dag_version v on v.id = s.dag_version_id
         where s.dag_id = any($1)
         order by s.dag_id, v.version_number desc
        "#,
    )
    .bind(dag_ids)
    .fetch_all(executor)
    .await?;
    Ok(rows
        .iter()
        .map(|row| (row.get("dag_id"), row.get("version"), row.get("dag_hash")))
        .collect())
}

/// Cache lookup for the effective tasks of one Dag version (version id and hash must both match).
fn effective_cached<'a>(
    cache: &'a HashMap<String, EffectiveEntry>,
    dag_id: &str,
    version_id: &str,
    dag_hash: &str,
) -> Option<&'a Arc<DagTasks>> {
    cache
        .get(dag_id)
        .filter(|(cached_version, cached_hash, _)| {
            cached_version == version_id && cached_hash == dag_hash
        })
        .map(|(_, _, tasks)| tasks)
}

/// `prepare_db_for_next_try` for an adopted-nowhere attempt: archive it, successor state NULL.
/// Returns the id of the new attempt.
async fn reset_attempt(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    old_id: &str,
) -> Result<String, sqlx::Error> {
    let old_try: i32 =
        sqlx::query_scalar("select try_number from task_instance where id = $1::uuid")
            .bind(old_id)
            .fetch_one(&mut **tx)
            .await?;
    sqlx::query(
        r#"
        update task_instance
           set working_set = null, archived_reason = 'retry',
               state = case when state in ('success', 'failed', 'skipped', 'removed', 'upstream_failed')
                            then state else 'failed' end,
               end_date = coalesce(end_date, now()),
               duration = coalesce(duration, case when start_date is not null
                                 then extract(epoch from (now() - start_date)) end),
               trigger_id = null
         where id = $1::uuid
        "#,
    )
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    let new_id = uuid::Uuid::now_v7().to_string();
    sqlx::query(
        r#"
        insert into task_instance (
            id, task_id, dag_id, run_id, region_index, region_id, state, try_number, max_tries,
            working_set, archived_reason, hostname, unixname, pool, pool_slots, queue,
            priority_weight, operator, custom_operator_name, is_stub, executor, executor_config,
            start_date, end_date, duration, queued_dttm, scheduled_dttm, queued_by_job_id,
            last_heartbeat_at, pid, dag_version_id, context_carrier, task_display_name,
            retry_reason, retry_at, retry_delay_override, external_executor_id, trigger_id,
            trigger_timeout, next_method, next_kwargs, rendered_map_index, updated_at
        )
        select $1::uuid, ti.task_id, ti.dag_id, ti.run_id, ti.region_index, ti.region_id, null,
               $2, ti.max_tries, true, null, null, null, ti.pool, ti.pool_slots, ti.queue,
               ti.priority_weight, ti.operator, ti.custom_operator_name, ti.is_stub, ti.executor,
               ti.executor_config, null, null, null, null, null, null, null, null,
               ti.dag_version_id, ti.context_carrier, ti.task_display_name, null, null, null,
               null, null, null, null, null, ti.rendered_map_index, now()
        from task_instance ti where ti.id = $3::uuid
        "#,
    )
    .bind(&new_id)
    .bind(old_try + 1)
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    Ok(new_id)
}

/// `Log(event=…, task_instance=…, extra=…)`: the coordinates come from the TI row.
async fn insert_event_for(
    pool: &PgPool,
    id: &str,
    event: &str,
    extra: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        insert into log (dttm, event, task_instance_id, task_id, dag_id, run_id, map_index,
                         try_number, logical_date, owner, extra)
        select now(), $2, ti.id, ti.task_id, ti.dag_id, ti.run_id, ti.region_index,
               ti.try_number, dr.logical_date, d.owners, $3
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join dag d on d.dag_id = ti.dag_id
        where ti.id = $1::uuid
        "#,
    )
    .bind(id)
    .bind(event)
    .bind(extra)
    .execute(pool)
    .await?;
    Ok(())
}

pub(crate) fn new_carrier() -> Value {
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    let span_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    json!({ "traceparent": format!("00-{trace_id}-{span_id}-01") })
}

/// The fields of a new queued Dag run, shared by the scheduled and the asset-triggered paths.
pub(crate) struct NewRun<'a> {
    pub(crate) dag_id: &'a str,
    pub(crate) run_id: &'a str,
    pub(crate) logical_date: Option<DateTime<Utc>>,
    pub(crate) data_interval: Option<(DateTime<Utc>, DateTime<Utc>)>,
    pub(crate) run_after: DateTime<Utc>,
    pub(crate) run_type: &'a str,
    pub(crate) triggered_by: &'a str,
    pub(crate) bundle_version: Option<&'a str>,
    pub(crate) dag_version_id: &'a str,
    /// The partition a partitioned run belongs to, and its resolved date.
    pub(crate) partition_key: Option<&'a str>,
    pub(crate) partition_date: Option<DateTime<Utc>>,
}

/// `_create_orm_dagrun` (`serialization/definitions/dag.py:1436-1512`): the queued run pinned to
/// one Dag version, its task instances and its deadline alerts. The caller owns the transaction.
pub(crate) async fn create_queued_run(
    scheduler: &Scheduler,
    tx: &mut Transaction<'_, Postgres>,
    run: &NewRun<'_>,
    data: &Value,
) -> Result<Option<i32>, SchedulerError> {
    let carrier = new_carrier();
    let inserted = sqlx::query(
        r#"
        insert into dag_run (
            dag_id, queued_at, logical_date, state, run_id, run_type, triggered_by, conf,
            data_interval_start, data_interval_end, run_after, created_at, updated_at,
            clear_number, bundle_version, context_carrier, created_dag_version_id,
            creating_job_id, log_template_id, partition_key, partition_date
        )
        values ($1, clock_timestamp(), $2, 'queued', $3, $4, $5, '{}'::jsonb, $6, $7, $8,
                clock_timestamp(), clock_timestamp(), 0, $9, $10, $11::uuid, $12,
                (select coalesce(max(id), 0) from log_template), $13, $14)
        returning id
        "#,
    )
    .bind(run.dag_id)
    .bind(run.logical_date)
    .bind(run.run_id)
    .bind(run.run_type)
    .bind(run.triggered_by)
    .bind(run.data_interval.map(|(start, _)| start))
    .bind(run.data_interval.map(|(_, end)| end))
    .bind(run.run_after)
    .bind(run.bundle_version)
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .bind(run.dag_version_id)
    .bind(scheduler.job_id)
    .bind(run.partition_key)
    .bind(run.partition_date)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(inserted) = inserted else {
        return Ok(None);
    };
    let run_pk: i32 = inserted.try_get("id")?;
    match airflow_dags::dags_write::create_task_instances(
        tx,
        run.dag_id,
        run.run_id,
        run.dag_version_id,
        data,
        run.logical_date,
        &carrier,
    )
    .await
    {
        Ok(()) => {}
        Err(airflow_dags::CreateTaskInstancesError::Database(err)) => return Err(err.into()),
        Err(airflow_dags::CreateTaskInstancesError::ExecutorConfig(err)) => {
            return Err(SchedulerError::ExecutorConfig(format!(
                "dag {}: {err}",
                run.dag_id
            )));
        }
    }
    airflow_dags::deadlines::create_for_run(tx, run.dag_id, run_pk, run.dag_version_id).await?;
    println!("airflow-scheduler: created {} {}", run.dag_id, run.run_id);
    Ok(Some(run_pk))
}

/// `_create_orm_dagrun`: the Dag row's bundle version, unless the Dag disables versioning.
pub(crate) fn resolved_bundle_version(
    serialized: &Value,
    dag_bundle_version: Option<&str>,
) -> Option<String> {
    if serialized
        .get("disable_bundle_versioning")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        None
    } else {
        dag_bundle_version.map(str::to_string)
    }
}

/// `Timetable.generate_run_id`: `scheduled__<run_after>` by default, and
/// `scheduled__<run_after>__<partition_key>__<random>` for `CronPartitionTimetable`
/// (`timetables/trigger.py:588-600`), so two partitions of one instant stay apart.
fn scheduled_run_id(
    timetable: &airflow_timetable::Timetable,
    run_after: DateTime<Utc>,
    partition_key: Option<&str>,
) -> String {
    let mut suffix = airflow_dags::dags_write::python_isoformat(run_after);
    if timetable.partitioned() {
        if let Some(key) = partition_key {
            suffix.push_str("__");
            suffix.push_str(key);
        }
        suffix.push_str("__");
        suffix.push_str(&crate::assets::random_suffix());
    }
    format!("scheduled__{suffix}")
}

/// What an executor event still requires of the attempt under the row lock: a task requeued
/// between the poll and this transaction keeps its row id but gets a new
/// `external_executor_id`, so the old SUCCESS row must not fail the new healthy attempt.
pub(crate) struct FailureGuard<'a> {
    pub external_executor_id: &'a str,
    pub queued_by_job_id: i32,
    /// A queued SUCCESS from before a resumed deferral must not fail the task.
    pub reject_resumed_success: bool,
    /// The reference writes this `Log` row in the same session as the failure.
    pub log_event: Option<(&'a str, &'a str)>,
}

/// `handle_failure` for one attempt this scheduler owns (`SJR:1690-1830`): in one locked
/// transaction, archive the attempt and open the next try (`up_for_retry`, so `retry_delay`
/// applies) or fail it, then queue the dag-processor callback and write the log row.
/// `expected` is the state set the caller read, and `guard` the attempt identity an executor
/// event read before it: a row that changed since is left alone.
pub(crate) async fn handle_attempt_failure(
    pool: &PgPool,
    id: &str,
    expected: &[&str],
    msg: &str,
    heartbeat_timeout: Option<f64>,
    guard: Option<FailureGuard<'_>>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        r#"
        select ti.id::text as id, ti.task_id, ti.dag_id, ti.run_id, ti.try_number, ti.max_tries,
               ti.state as ti_state, ti.working_set,
               ti.external_executor_id, ti.queued_by_job_id, ti.next_method,
               ti.last_heartbeat_at < now() - make_interval(secs => $2) as heartbeat_expired,
               coalesce(
                   ti.dag_version_id,
                   dr.created_dag_version_id,
                   (select id from dag_version where dag_id = ti.dag_id
                     order by version_number desc limit 1)
               )::text as dag_version_id,
               ti.region_index as map_index, ti.region_id::text as region_id, ti.region_index,
               ti.hostname, ti.context_carrier, ti.queue,
               d.relative_fileloc, d.bundle_name,
               dr.logical_date, dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.start_date, dr.end_date, dr.clear_number, dr.run_type, dr.state,
               dr.bundle_version, dr.conf, dr.triggering_user_name, dr.partition_key,
               dr.partition_date, n.content as note
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
          join dag d on d.dag_id = ti.dag_id
          left join dag_run_note n on n.dag_run_id = dr.id
         where ti.id = $1::uuid
         for update of ti
        "#,
    )
    .bind(id)
    .bind(heartbeat_timeout.unwrap_or(0.0))
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(false);
    };
    let state: Option<String> = row.get("ti_state");
    let working_set: bool = row.get("working_set");
    if !working_set
        || !state
            .as_deref()
            .is_some_and(|state| expected.contains(&state))
    {
        return Ok(false);
    }
    // The attempt may have been requeued between the caller's read and this lock: it keeps
    // its row id, but a new external id means this event belongs to the old attempt.
    if let Some(guard) = &guard {
        let external: Option<String> = row.try_get("external_executor_id")?;
        let owner: Option<i32> = row.try_get("queued_by_job_id")?;
        let next_method: Option<String> = row.try_get("next_method")?;
        if external.as_deref() != Some(guard.external_executor_id)
            || owner != Some(guard.queued_by_job_id)
            || (guard.reject_resumed_success
                && state.as_deref() == Some("queued")
                && next_method.is_some())
        {
            return Ok(false);
        }
    }
    // A heartbeat may have landed between the caller's read and this lock: the task is alive.
    if heartbeat_timeout.is_some() && !row.get::<bool, _>("heartbeat_expired") {
        return Ok(false);
    }
    let try_number: i32 = row.get("try_number");
    let max_tries: i32 = row.get("max_tries");
    if try_number <= max_tries {
        let next_id = reset_attempt(&mut tx, id).await?;
        sqlx::query(
            "update task_instance set state = 'up_for_retry', updated_at = now() where id = $1::uuid",
        )
        .bind(&next_id)
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query(
            r#"
            update task_instance
               set state = 'failed', end_date = now(),
                   duration = case when start_date is not null
                                   then extract(epoch from (now() - start_date))
                                   else duration end,
                   next_method = null, next_kwargs = null, trigger_id = null,
                   updated_at = now()
             where id = $1::uuid
            "#,
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
    }
    // `TaskCallbackRequest` (`SJR:4120-4170`): the killed task's callback is queued for the
    // dag-processor while `handle_failure` moves the TI out of its state.
    let callback_type = if try_number <= max_tries {
        "up_for_retry"
    } else {
        "failed"
    };
    let dag_id: String = row.get("dag_id");
    let run_id: String = row.get("run_id");
    let context_from_server = json!({
        "dag_run": run_json(&row, &dag_id, &run_id),
        "max_tries": max_tries,
        "variables": [],
        "connections": [],
        "xcom_keys_to_clear": [],
    });
    let request = json!({
        "filepath": row.get::<Option<String>, _>("relative_fileloc").unwrap_or_default(),
        "bundle_name": row.get::<Option<String>, _>("bundle_name"),
        "bundle_version": row.get::<Option<String>, _>("bundle_version"),
        "version_data": Value::Null,
        "msg": msg,
        "ti": ti_json(&row),
        "task_callback_type": callback_type,
        "context_from_server": context_from_server,
        "type": "TaskCallbackRequest",
    });
    let data = json!({
        "__var": {"req_class": "TaskCallbackRequest", "req_data": request.to_string()},
        "__type": "dict",
    });
    sqlx::query(
        r#"
        insert into callback (id, type, fetch_method, data, bundle_name, priority_weight, created_at)
        values ($1::uuid, 'dag_processor', 'dag_attribute', $2, $3, 1, now())
        "#,
    )
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(sqlx::types::Json(data))
    .bind(row.get::<Option<String>, _>("bundle_name"))
    .execute(&mut *tx)
    .await?;
    // `Log(TaskInstanceState.FAILED.value, ti)` (`models/taskinstance.py:2799`).
    sqlx::query(
        r#"
        insert into log (dttm, event, task_instance_id, task_id, dag_id, run_id, map_index,
                         try_number, logical_date, owner, extra)
        select now(), 'failed', ti.id, ti.task_id, ti.dag_id, ti.run_id, ti.region_index,
               ti.try_number, dr.logical_date, d.owners, null
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join dag d on d.dag_id = ti.dag_id
        where ti.id = $1::uuid
        "#,
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    // The reference writes the caller's event log in the same session as the failure.
    if let Some((event, extra)) = guard.as_ref().and_then(|guard| guard.log_event) {
        sqlx::query(
            r#"
            insert into log (dttm, event, task_instance_id, task_id, dag_id, run_id, map_index,
                             try_number, logical_date, owner, extra)
            select now(), $2, ti.id, ti.task_id, ti.dag_id, ti.run_id, ti.region_index,
                   ti.try_number, dr.logical_date, d.owners, $3
            from task_instance ti
            join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
            join dag d on d.dag_id = ti.dag_id
            where ti.id = $1::uuid
            "#,
        )
        .bind(id)
        .bind(event)
        .bind(extra)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// The executors this build can run. Only Celery has a native executor today; LocalExecutor is
/// named separately because it is the 3.4.1 default and arrives next, so "not available yet" is
/// a truer message than "unknown".
fn validate_executors(executors: &[ExecutorName]) -> Result<(), SchedulerError> {
    const SUPPORTED: &str = "CeleryExecutor";
    for executor in executors {
        if let Some(team) = executor.team_label() {
            return Err(SchedulerError::Executor(format!(
                "executor {} for team '{team}' is not available yet; supported executors: {SUPPORTED} (global only)",
                executor.display_name()
            )));
        }
        match executor.module_path.as_str() {
            CELERY_EXECUTOR_PATH => {}
            LOCAL_EXECUTOR_PATH => {
                return Err(SchedulerError::Executor(format!(
                    "LocalExecutor is not available yet; supported executors: {SUPPORTED}"
                )));
            }
            path => {
                return Err(SchedulerError::Executor(format!(
                    "executor {} ({path}) has no native implementation; supported executors: {SUPPORTED}",
                    executor.display_name()
                )));
            }
        }
    }
    Ok(())
}

/// The global default executor: the first configured one (`ExecutorLoader.get_default_executor_name`).
fn default_executor(executors: &[ExecutorName]) -> &ExecutorName {
    executors
        .iter()
        .find(|executor| executor.team_name.is_none())
        .expect("the parser requires a global executor")
}

impl Scheduler {
    pub async fn start(config: SchedulerConfig) -> Result<Self, SchedulerError> {
        let executors = airflow_config::executor::executor_names()
            .map_err(|err| SchedulerError::Executor(err.to_string()))?;
        validate_executors(&executors)?;
        let default_executor = default_executor(&executors);
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| SchedulerError::Database(sqlx::Error::PoolClosed))?;
        let (result_source, result_line) = crate::executor_events::ResultSource::from_config();
        println!("{result_line}");
        println!(
            "airflow-scheduler: using executor {}",
            default_executor.display_name()
        );
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
        let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
        let executor = default_executor.class_name().to_string();
        // `adopt_or_reset_orphaned_tasks` step 1: only a stale scheduler row is failed; a live one
        // keeps running (this process can coexist with another scheduler).
        let stale_after = airflow_config::get("scheduler", "scheduler_health_check_threshold")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .unwrap_or(30.0);
        sqlx::query(
            "update job set state = 'failed', end_date = now() where job_type = 'SchedulerJob' and state = 'running' and latest_heartbeat < now() - make_interval(secs => $1)",
        )
        .bind(stale_after)
        .execute(pool)
        .await?;
        // `scripts/db-reset.sh` swaps in a template while the daemons reconnect; the copied
        // sequence can sit one behind the rows they wrote. Start from max(id) so no id is reused.
        sqlx::query(
            "select setval('job_id_seq', greatest((select coalesce(max(id), 1) from job), (select last_value from job_id_seq)), true)",
        )
        .execute(pool)
        .await?;
        let job_id: i32 = sqlx::query_scalar(
            r#"
            insert into job (state, job_type, start_date, latest_heartbeat, executor_class, hostname, unixname)
            values ('running', 'SchedulerJob', now(), now(), $1, $2, $3)
            returning id
            "#,
        )
        .bind(executor)
        .bind(hostname)
        .bind(unixname)
        .fetch_one(pool)
        .await?;
        println!("airflow-scheduler: job {job_id} started");
        let scheduler = Scheduler {
            pool,
            job_id,
            config,
            last_adoption: std::sync::Mutex::new(None),
            last_drain: std::sync::Mutex::new(None),
            last_heartbeat_check: std::sync::Mutex::new(None),
            last_orphanage: std::sync::Mutex::new(None),
            last_executor_events: std::sync::Mutex::new(None),
            executor_events_down: std::sync::Mutex::new(None),
            result_source,
            warned_asset_timetables: std::sync::Mutex::new(HashSet::new()),
            partition_unreachable_seen: std::sync::Mutex::new(HashSet::new()),
            dag_cache: std::sync::Mutex::new(crate::dag_cache::DagCache::new(
                crate::dag_cache::DagCache::capacity_from_env(),
            )),
            run_failures: std::sync::Mutex::new(HashMap::new()),
            effective: std::sync::Mutex::new(HashMap::new()),
            executors,
        };
        let _ = scheduler.adopt_or_reset_orphaned_tasks().await?;
        Ok(scheduler)
    }

    /// `Job.complete_execution`: a finite loop leaves a finished job row, not a stale heartbeat.
    pub async fn complete(&self) -> Result<(), SchedulerError> {
        sqlx::query("update job set state = 'success', end_date = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await?;
        Ok(())
    }

    pub async fn heartbeat(&self) -> Result<(), SchedulerError> {
        sqlx::query("update job set latest_heartbeat = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await?;
        Ok(())
    }

    /// One pass: create due runs, start them, schedule ready TIs, queue and publish.
    pub async fn run_once(&self) -> Result<RunActions, SchedulerError> {
        self.heartbeat().await?;
        let mut actions = 0;
        // A Dag with unusable data is logged once and skipped for the rest of the pass.
        let mut skipped: HashSet<String> = HashSet::new();
        let due = self
            .last_adoption
            .lock()
            .map(|last| {
                last.is_none_or(|instant| {
                    instant.elapsed().as_secs_f64() >= self.config.orphaned_check_interval_secs
                })
            })
            .unwrap_or(false);
        if due {
            actions += self.adopt_or_reset_orphaned_tasks().await?;
            if let Ok(mut last) = self.last_adoption.lock() {
                *last = Some(std::time::Instant::now());
            }
        }
        let drain_due = self
            .last_drain
            .lock()
            .map(|last| last.is_none_or(|instant| instant.elapsed().as_secs_f64() >= 5.0))
            .unwrap_or(false);
        if drain_due {
            actions += self.finalize_draining_dags().await?;
            if let Ok(mut last) = self.last_drain.lock() {
                *last = Some(std::time::Instant::now());
            }
        }
        let heartbeat_due = self
            .last_heartbeat_check
            .lock()
            .map(|last| last.is_none_or(|instant| instant.elapsed().as_secs_f64() >= 10.0))
            .unwrap_or(false);
        if heartbeat_due {
            actions += self.purge_tasks_without_heartbeats().await?;
            if let Ok(mut last) = self.last_heartbeat_check.lock() {
                *last = Some(std::time::Instant::now());
            }
        }
        // `_update_asset_orphanage` on the `parsing_cleanup_interval` timer (`SJR:2050-2055`).
        let orphanage_interval = airflow_config::get("scheduler", "parsing_cleanup_interval")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| *value > 0.0)
            .unwrap_or(60.0);
        let orphanage_due = self
            .last_orphanage
            .lock()
            .map(|last| {
                last.is_none_or(|instant| instant.elapsed().as_secs_f64() >= orphanage_interval)
            })
            .unwrap_or(false);
        if orphanage_due {
            match crate::assets::update_asset_orphanage(self.pool).await {
                Ok(changed) => actions += changed,
                Err(err) => eprintln!("airflow-scheduler: asset orphanage: {err}"),
            }
            if let Ok(mut last) = self.last_orphanage.lock() {
                *last = Some(std::time::Instant::now());
            }
        }
        actions += self.create_scheduled_runs(&mut skipped).await?;
        actions += self.check_trigger_timeouts().await?;
        actions += self.check_awaiting_input_timeouts().await?;
        actions += self.process_executor_events().await?;
        actions += self.check_stuck_queued().await?;
        actions += self.start_queued_runs().await?;

        if let Err(err) = self.reconcile_dag_cache().await {
            eprintln!("airflow-scheduler: dag cache reconcile: {err}");
        }
        // A run that finished or was deleted elsewhere never clears its own backoff.
        self.run_failures
            .lock()
            .expect("run failures")
            .retain(|_, (_, until)| {
                *until + std::time::Duration::from_secs(60) > std::time::Instant::now()
            });
        let runs = self.running_runs().await?;
        {
            let mut cache = self
                .effective
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cache.retain(|dag_id, _| runs.iter().any(|(active, _, _, _)| active == dag_id));
        }
        for (dag_id, run_id, needs_verify, latest_version) in &runs {
            if skipped.contains(dag_id) {
                continue;
            }
            match self
                .schedule_run(dag_id, run_id, *needs_verify, latest_version.as_deref())
                .await
            {
                Ok(done) => actions += done,
                Err(SchedulerError::DagData(err)) => {
                    eprintln!("airflow-scheduler: skipping {err}");
                    skipped.insert(dag_id.clone());
                }
                Err(err) => eprintln!("airflow-scheduler: scheduling {dag_id}.{run_id}: {err}"),
            }
        }
        actions += crate::deadlines::process(self.pool).await?;
        actions += crate::deadlines::process_executor_callbacks(self.pool).await?;
        actions += self.mark_backfills_complete().await?;
        let queued_tis = self.queue_scheduled().await?;
        actions += queued_tis;
        Ok(RunActions {
            actions,
            queued_tis,
        })
    }

    /// `_find_and_purge_task_instances_without_heartbeats` (`SJR:3985-4100`): a task of this
    /// scheduler that stopped heartbeating is failed through `handle_failure`, which retries while
    /// `try_number <= max_tries`. Timer 10 s (`SJR:2014-2017`), timeout 300 s
    /// (`[scheduler] task_instance_heartbeat_timeout`).
    async fn purge_tasks_without_heartbeats(&self) -> Result<usize, SchedulerError> {
        let timeout = self.heartbeat_timeout_secs();
        let ids: Vec<String> = sqlx::query_scalar(
            r#"
            select ti.id::text
              from task_instance ti
             where ti.state in ('running', 'restarting')
               and ti.working_set
               and ti.queued_by_job_id = $1
               and ti.last_heartbeat_at < now() - make_interval(secs => $2)
            "#,
        )
        .bind(self.job_id)
        .bind(timeout)
        .fetch_all(self.pool)
        .await?;
        let msg = format!(
            "Task did not emit heartbeat within time limit ({timeout} seconds) and will be \
             terminated. See https://airflow.apache.org/docs/apache-airflow/stable/\
             core-concepts/tasks.html#task-instance-heartbeat-timeout"
        );
        let mut actions = 0;
        for id in &ids {
            if handle_attempt_failure(
                self.pool,
                id,
                &["running", "restarting"],
                &msg,
                Some(timeout),
                None,
            )
            .await?
            {
                actions += 1;
            }
        }
        Ok(actions)
    }

    fn heartbeat_timeout_secs(&self) -> f64 {
        airflow_config::get("scheduler", "task_instance_heartbeat_timeout")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .unwrap_or(300.0)
    }

    /// `process_executor_events` (`SJR:1471-1860`): a terminal Celery row for a live attempt
    /// repairs the TI through `handle_failure`. Polled at most once per second; the two batch
    /// queries and the per-event transaction live in `executor_events`.
    async fn process_executor_events(&self) -> Result<usize, SchedulerError> {
        let due = self
            .last_executor_events
            .lock()
            .map(|last| last.is_none_or(|instant| instant.elapsed().as_secs_f64() >= 1.0))
            .unwrap_or(false);
        if !due {
            return Ok(0);
        }
        if let Ok(mut last) = self.last_executor_events.lock() {
            *last = Some(std::time::Instant::now());
        }
        let Some(result_pool) = self.result_source.pool(self.pool) else {
            return Ok(0);
        };
        if self.result_events_down() {
            return Ok(0);
        }
        let events = match crate::executor_events::poll(self.pool, result_pool).await {
            Ok(events) => {
                if let Ok(mut down) = self.executor_events_down.lock() {
                    *down = None;
                }
                events
            }
            Err(err) => {
                self.mark_result_events_down(&err);
                return Ok(0);
            }
        };
        let executor = default_executor(&self.executors).class_name().to_string();
        let mut actions = 0;
        for event in events {
            match crate::executor_events::apply(self.pool, self.job_id, &executor, &event).await {
                Ok(true) => actions += 1,
                Ok(false) => {}
                // One bad event must not end the pass or block the later ones.
                Err(err) => {
                    eprintln!("airflow-scheduler: executor event {}: {err}", event.label());
                }
            }
        }
        Ok(actions)
    }

    fn result_events_down(&self) -> bool {
        self.executor_events_down
            .lock()
            .map(|down| down.is_some_and(|until| until > std::time::Instant::now()))
            .unwrap_or(false)
    }

    fn mark_result_events_down(&self, err: &sqlx::Error) {
        let now = std::time::Instant::now();
        let Ok(mut down) = self.executor_events_down.lock() else {
            return;
        };
        if down.is_none_or(|until| until <= now) {
            eprintln!(
                "airflow-scheduler: cannot read Celery executor events, skipping them for 60 s: {err}"
            );
        }
        *down = Some(now + std::time::Duration::from_secs(60));
    }

    /// `_finalize_draining_dags` (`SJR:1918-1957`): a draining dag with no unfinished run becomes
    /// paused and logs `drain_completed`. The backfill-initializing guard is out of scope (no
    /// backfills in v1).
    async fn finalize_draining_dags(&self) -> Result<usize, SchedulerError> {
        let rows = sqlx::query(
            r#"
            update dag d
               set is_paused = true, is_draining = false
             where d.is_draining
               and not exists (
                 select 1 from dag_run dr
                  where dr.dag_id = d.dag_id and dr.state in ('queued', 'running')
               )
            returning d.dag_id
            "#,
        )
        .fetch_all(self.pool)
        .await?;
        for row in &rows {
            let dag_id: String = row.get("dag_id");
            sqlx::query(
                "insert into log (dttm, event, dag_id, owner, owner_display_name) values (now(), 'drain_completed', $1, 'scheduler', 'Scheduler')",
            )
            .bind(&dag_id)
            .execute(self.pool)
            .await?;
        }
        Ok(rows.len())
    }

    /// `_create_dagruns_for_dags` (`SJR:2674-2698`): the Dag rows stay locked for the whole pass
    /// and the runs are committed once, like the reference transaction. A savepoint per Dag
    /// keeps one broken Dag from aborting the others.
    async fn create_scheduled_runs(
        &self,
        skipped: &mut HashSet<String>,
    ) -> Result<usize, SchedulerError> {
        let mut tx = self.pool.begin().await?;
        let outcome = self
            .create_scheduled_runs_in(&mut tx, self.config.max_dagruns_per_loop.max(1), skipped)
            .await;
        match outcome {
            Ok(created) => {
                tx.commit().await?;
                Ok(created)
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn create_scheduled_runs_in(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        limit: i64,
        skipped: &mut HashSet<String>,
    ) -> Result<usize, SchedulerError> {
        // The partitioned path runs first, like `_create_dagruns_for_dags`, and the Dags it
        // created a run for are left out of the other two paths this tick.
        let partition_created = self.create_partitioned_asset_runs(tx, skipped).await?;
        let readiness = self.asset_readiness(tx, skipped).await?;
        let triggered_ids: Vec<String> = readiness.triggered.keys().cloned().collect();
        let gated_ids: Vec<String> = readiness.gated_ready.iter().cloned().collect();
        let due = crate::assets::select_due_dags(tx, &triggered_ids, &gated_ids, limit).await?;
        let asset_dags = due
            .iter()
            .filter(|row| readiness.triggered.contains_key(&row.dag_id))
            .count() as i64;
        let mut remaining = limit;
        let per_dag_limit = std::cmp::max(1, remaining / std::cmp::max(1, asset_dags));
        let mut active_runs_by_dag: Option<HashMap<String, i64>> = None;
        let mut created = 0;
        for row in &due {
            if partition_created.contains(&row.dag_id) {
                continue;
            }
            let mut savepoint = tx.begin().await?;
            let outcome = if readiness.triggered.contains_key(&row.dag_id) {
                self.create_asset_triggered_runs(
                    &mut savepoint,
                    row,
                    &readiness,
                    &triggered_ids,
                    per_dag_limit,
                    &mut remaining,
                    &mut active_runs_by_dag,
                )
                .await
            } else {
                self.create_scheduled_run(&mut savepoint, row, &readiness.resolution)
                    .await
            };
            match outcome {
                Ok(count) => {
                    savepoint.commit().await?;
                    created += count;
                }
                Err(SchedulerError::DagData(err)) => {
                    if skipped.insert(err.dag_id.clone()) {
                        eprintln!("airflow-scheduler: skipping {err}");
                    }
                    let _ = savepoint.rollback().await;
                }
                Err(err) => {
                    eprintln!("airflow-scheduler: creating runs for {}: {err}", row.dag_id);
                    let _ = savepoint.rollback().await;
                }
            }
        }
        Ok(created)
    }

    /// `_create_dag_runs` for one locked Dag row (`SJR:2731-2885`): the pending slot becomes a
    /// queued run and the row advances. An asset-gated Dag re-evaluates its condition under the
    /// queued-row locks first and attaches the events the run consumes.
    async fn create_scheduled_run(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &crate::assets::DueDag,
        resolution: &crate::assets::AssetResolution,
    ) -> Result<usize, SchedulerError> {
        let dag_id = row.dag_id.as_str();
        let Some(run_after) = row.next_dagrun_create_after else {
            eprintln!(
                "airflow-scheduler: {dag_id}: next_dagrun_create_after is None; expected datetime"
            );
            return Ok(0);
        };
        if row.timetable_partitioned && row.next_dagrun_partition_key.is_none() {
            eprintln!(
                "airflow-scheduler: {dag_id}: next_dagrun_partition_key is None; expected str"
            );
            return Ok(0);
        }
        if !row.timetable_partitioned && row.next_dagrun.is_none() {
            eprintln!("airflow-scheduler: {dag_id}: next_dagrun is None; expected datetime");
            return Ok(0);
        }
        let interval_start = row.next_dagrun_data_interval_start;
        let interval_end = row.next_dagrun_data_interval_end;
        // `next_run_info_from_dag_model`: a run's logical date is its data interval start;
        // `next_dagrun` is only the fallback when no explicit interval is stored. A partitioned
        // Dag has no logical date when its slot has no interval.
        let logical_date = match (interval_start, interval_end) {
            (Some(start), Some(_)) => Some(start),
            _ => row.next_dagrun,
        };

        let Some((version, hash)) = latest_dag_version(&mut **tx, dag_id).await? else {
            eprintln!("airflow-scheduler: {dag_id}: Dag not found in serialized_dag table");
            return Ok(0);
        };
        // The helper decodes a compressed row; a missing or empty document is skipped.
        let Some(data) = dag_document(&mut **tx, dag_id, &version).await? else {
            println!("airflow-scheduler: skipping {dag_id}: serialized DAG data is missing");
            return Ok(0);
        };
        let serialized = data.get("dag").cloned().unwrap_or(Value::Null);
        if serialized.is_null() {
            println!("airflow-scheduler: skipping {dag_id}: serialized DAG data is missing");
            return Ok(0);
        }
        let Some(facts) = self.dag_facts_for(tx, dag_id, &version, &hash).await? else {
            return Ok(0);
        };
        let timetable = match airflow_timetable::from_serialized(
            serialized.get("timetable").unwrap_or(&Value::Null),
        ) {
            Ok(timetable) => timetable,
            Err(_) => {
                println!("airflow-scheduler: skipping {dag_id}: timetable not ported");
                return Ok(0);
            }
        };
        if !timetable.generates_runs() {
            return Ok(0);
        }
        if let Some(allowed) = serialized
            .get("allowed_run_types")
            .and_then(Value::as_array)
            && !allowed
                .iter()
                .any(|run_type| run_type.as_str() == Some("scheduled"))
        {
            return Ok(0);
        }

        let run_id = scheduled_run_id(
            &timetable,
            run_after,
            row.next_dagrun_partition_key.as_deref(),
        );
        // A run already holding this slot or this run id is advanced past, never retried.
        let existing: Option<(String, Option<DateTime<Utc>>)> = sqlx::query_as(
            "select run_id, run_after from dag_run where dag_id = $1 and (logical_date = $2 or run_id = $3)",
        )
        .bind(dag_id)
        .bind(row.next_dagrun)
        .bind(&run_id)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some((_run_id, previous_run_after)) = existing {
            // `calculate_dagrun_date_fields` still advances past the slot that already exists.
            self.advance_schedule(
                tx,
                dag_id,
                Some(&version),
                &serialized,
                &timetable,
                RunInfo {
                    logical_date,
                    data_interval_start: interval_start.or(logical_date),
                    data_interval_end: interval_end.or(logical_date),
                    run_after: previous_run_after.unwrap_or(run_after),
                    partition_key: row.next_dagrun_partition_key.clone(),
                    partition_date: row.next_dagrun_partition_date,
                },
            )
            .await?;
            return Ok(0);
        }

        let active: i64 = sqlx::query_scalar(
            "select count(*) from dag_run where dag_id = $1 and state in ('queued', 'running') and backfill_id is null",
        )
        .bind(dag_id)
        .fetch_one(&mut **tx)
        .await?;
        if row.max_active_runs.is_some_and(|max| active >= max as i64) {
            return Ok(0);
        }

        // `_collect_gated_asset_events` (`SJR:2887-2903`): the condition was evaluated without
        // locks when the Dag was selected; re-evaluate under the queued-row locks so concurrent
        // schedulers cannot consume the same events twice. A failure keeps the pending slot.
        let gated = if row.timetable_asset_gated {
            let locked = crate::assets::lock_queued_rows(tx, dag_id).await?;
            if locked.is_empty() {
                return Ok(0);
            }
            let consumed = crate::assets::consumed_event_ids(tx, dag_id).await?;
            let statuses = crate::assets::statuses(&locked, &consumed);
            if statuses.is_empty() || !facts.assets.ready(&statuses, resolution) {
                crate::assets::delete_consumed_queue_rows(
                    tx,
                    dag_id,
                    &crate::assets::locked_event_ids(&locked),
                )
                .await?;
                return Ok(0);
            }
            let max_event_id = locked
                .iter()
                .map(|row| row.asset_event_id)
                .max()
                .unwrap_or_default();
            let events =
                crate::assets::select_events(tx, dag_id, max_event_id, facts.catchup, None).await?;
            Some((
                crate::assets::locked_event_ids(&locked),
                events.iter().map(|event| event.id).collect::<Vec<_>>(),
            ))
        } else {
            None
        };

        let bundle_version = resolved_bundle_version(&serialized, row.bundle_version.as_deref());
        let Some(run_pk) = create_queued_run(
            self,
            tx,
            &NewRun {
                dag_id,
                run_id: &run_id,
                logical_date,
                data_interval: interval_start.zip(interval_end),
                run_after,
                run_type: "scheduled",
                triggered_by: "TIMETABLE",
                bundle_version: bundle_version.as_deref(),
                dag_version_id: &version,
                partition_key: row.next_dagrun_partition_key.as_deref(),
                partition_date: row.next_dagrun_partition_date,
            },
            &data,
        )
        .await?
        else {
            // The insert returns a row unless it collided; say it instead of retrying the slot
            // forever in silence.
            eprintln!("airflow-scheduler: {dag_id}: no run was created for {run_id}");
            return Ok(0);
        };
        if let Some((locked_ids, consumed_events)) = gated {
            // The consumed events are written before the cleanup query reads them back.
            if !consumed_events.is_empty() {
                crate::assets::insert_consumed_events(tx, run_pk, &consumed_events).await?;
            }
            crate::assets::delete_consumed_queue_rows(tx, dag_id, &locked_ids).await?;
        }
        println!("airflow-scheduler: created {dag_id} {run_id}");
        self.advance_schedule(
            tx,
            dag_id,
            Some(&version),
            &serialized,
            &timetable,
            RunInfo {
                logical_date,
                data_interval_start: interval_start.or(logical_date),
                data_interval_end: interval_end.or(logical_date),
                run_after,
                partition_key: row.next_dagrun_partition_key.clone(),
                partition_date: row.next_dagrun_partition_date,
            },
        )
        .await?;
        self.set_exceeds_max_active_runs(tx, dag_id, active + 1, row.max_active_runs)
            .await?;
        Ok(1)
    }

    /// `_set_exceeds_max_active_runs` (`SJR:4666-4678`): the Dag row carries the answer into the
    /// next selection so no further run is created while it is at `max_active_runs`.
    async fn set_exceeds_max_active_runs(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        active_non_backfill_runs: i64,
        max_active_runs: Option<i32>,
    ) -> Result<(), SchedulerError> {
        sqlx::query("update dag set exceeds_max_non_backfill = $2 where dag_id = $1")
            .bind(dag_id)
            .bind(active_non_backfill_runs >= i64::from(max_active_runs.unwrap_or(0)))
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// `calculate_dagrun_date_fields`: the next slot, from the run that was just created.
    async fn advance_schedule(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        version: Option<&str>,
        serialized: &Value,
        timetable: &airflow_timetable::Timetable,
        previous: RunInfo,
    ) -> Result<(), SchedulerError> {
        let epoch = |key: &str| {
            serialized
                .get(key)
                .and_then(Value::as_f64)
                .and_then(|value| {
                    use chrono::TimeZone;
                    Utc.timestamp_opt(value as i64, 0).single()
                })
        };
        let restriction = airflow_timetable::TimeRestriction {
            earliest: epoch("start_date"),
            latest: epoch("end_date"),
            catchup: serialized
                .get("catchup")
                .and_then(Value::as_bool)
                .unwrap_or(true),
        };
        // `next_dagrun_info_v2`, like `calculate_dagrun_date_fields`: only CronPartition differs
        // from the classic call, and it is the one that carries the partition key and date.
        let next = match timetable.next_dagrun_info(Some(&previous), Utc::now(), &restriction) {
            Ok(next) => next,
            Err(err) => {
                // An invalid schedule value is one Dag's problem: keep its slot and retry next
                // pass instead of ending every Dag's scheduling.
                let err = dag_data_error(dag_id, version, err.to_string());
                eprintln!("airflow-scheduler: skipping {err}");
                return Ok(());
            }
        };
        match next {
            Some(next) => {
                sqlx::query(
                    r#"
                    update dag
                       set next_dagrun = $2, next_dagrun_data_interval_start = $3,
                           next_dagrun_data_interval_end = $4, next_dagrun_create_after = $5,
                           next_dagrun_partition_key = $6, next_dagrun_partition_date = $7
                     where dag_id = $1
                    "#,
                )
                .bind(dag_id)
                .bind(next.logical_date)
                .bind(next.data_interval_start)
                .bind(next.data_interval_end)
                .bind(next.run_after)
                .bind(next.partition_key)
                .bind(next.partition_date)
                .execute(&mut **tx)
                .await?;
            }
            None => {
                sqlx::query(
                    "update dag set next_dagrun = null, next_dagrun_data_interval_start = null, next_dagrun_data_interval_end = null, next_dagrun_create_after = null, next_dagrun_partition_key = null, next_dagrun_partition_date = null where dag_id = $1",
                )
                .bind(dag_id)
                .execute(&mut **tx)
                .await?;
            }
        }
        Ok(())
    }

    /// `adopt_or_reset_orphaned_tasks` (`SJR:3753-3856`): a TI whose scheduler died is adopted when
    /// it carries a Celery task id, and otherwise becomes a fresh attempt.
    async fn adopt_or_reset_orphaned_tasks(&self) -> Result<usize, SchedulerError> {
        let stale_after = airflow_config::get("scheduler", "scheduler_health_check_threshold")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .unwrap_or(30.0);
        sqlx::query(
            "update job set state = 'failed', end_date = now() where job_type = 'SchedulerJob' and state = 'running' and latest_heartbeat < now() - make_interval(secs => $1)",
        )
        .bind(stale_after)
        .execute(self.pool)
        .await?;

        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            r#"
            select ti.id::text as id, ti.dag_id, ti.run_id,
                   ti.external_executor_id
            from task_instance ti
            join job j on j.id = ti.queued_by_job_id
            join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
            where ti.state in ('queued', 'running', 'restarting')
              and ti.working_set
              and j.state is distinct from 'running'
              and dr.state = 'running'
            for update of ti skip locked
            "#,
        )
        .fetch_all(&mut *tx)
        .await?;

        let mut actions = 0;
        for row in &rows {
            let id: String = row.get("id");
            if row
                .try_get::<Option<String>, _>("external_executor_id")?
                .is_some()
            {
                sqlx::query(
                    "update task_instance set queued_by_job_id = $2, last_heartbeat_at = coalesce(last_heartbeat_at, now()) where id = $1::uuid",
                )
                .bind(&id)
                .bind(self.job_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "update dag_run set conf = '{}'::jsonb where dag_id = $1 and run_id = $2 and conf is null",
                )
                .bind(row.get::<String, _>("dag_id"))
                .bind(row.get::<String, _>("run_id"))
                .execute(&mut *tx)
                .await?;
                println!("airflow-scheduler: adopted {id}");
            } else {
                reset_attempt(&mut tx, &id).await?;
                println!("airflow-scheduler: reset {id}");
            }
            actions += 1;
        }
        tx.commit().await?;
        Ok(actions)
    }

    /// `_handle_tasks_stuck_in_queued` (`SJR:3465-3591`): requeue twice, then fail.
    async fn check_stuck_queued(&self) -> Result<usize, SchedulerError> {
        let rows = sqlx::query(
            r#"
            select ti.id::text as id, ti.dag_id, ti.run_id, ti.task_id
            from task_instance ti
            where ti.state = 'queued' and ti.working_set
              and ti.queued_by_job_id = $1
              and ti.queued_dttm < now() - make_interval(secs => $2)
            "#,
        )
        .bind(self.job_id)
        .bind(self.config.task_queued_timeout_secs)
        .fetch_all(self.pool)
        .await?;
        let mut actions = 0;
        for row in &rows {
            let id: String = row.get("id");
            self.requeue_or_fail_stuck(
                &id,
                &format!(
                    "Task was in queued state for longer than {:?} seconds; task state will be set back to scheduled.",
                    self.config.task_queued_timeout_secs
                ),
                &format!(
                    "Task was requeued more than {} times and will be failed.",
                    self.config.stuck_retries
                ),
            )
            .await?;
            actions += 1;
        }
        Ok(actions)
    }

    /// One queued attempt that will not run: requeue it `stuck_retries` times, then fail it. The
    /// same path serves a task whose workload could not be published.
    async fn requeue_or_fail_stuck(
        &self,
        id: &str,
        reschedule_extra: &str,
        failed_extra: &str,
    ) -> Result<(), SchedulerError> {
        let stuck: i64 = sqlx::query_scalar(
            "select count(*) from log where task_instance_id = $1::uuid and event = 'stuck in queued reschedule'",
        )
        .bind(id)
        .fetch_one(self.pool)
        .await?;
        if stuck < self.config.stuck_retries {
            let updated = sqlx::query(
                "update task_instance set state = 'scheduled', queued_dttm = null, queued_by_job_id = null, scheduled_dttm = now() where id = $1::uuid and state = 'queued' and working_set",
            )
            .bind(id)
            .execute(self.pool)
            .await?
            .rows_affected();
            if updated == 1 {
                insert_event_for(
                    self.pool,
                    id,
                    "stuck in queued reschedule",
                    reschedule_extra,
                )
                .await?;
            }
        } else {
            let updated = sqlx::query(
                r#"
                update task_instance
                   set state = 'failed', end_date = now(),
                       duration = case when start_date is not null
                                       then extract(epoch from (now() - start_date))
                                       else duration end
                 where id = $1::uuid and state = 'queued' and working_set
                "#,
            )
            .bind(id)
            .execute(self.pool)
            .await?
            .rows_affected();
            if updated == 1 {
                insert_event_for(
                    self.pool,
                    id,
                    "stuck in queued tries exceeded",
                    failed_extra,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// `check_trigger_timeouts` (`SJR:3859-3884`): resume the worker with the failure sentinel.
    async fn check_trigger_timeouts(&self) -> Result<usize, SchedulerError> {
        let updated = sqlx::query(
            r#"
            update task_instance
               set state = 'scheduled',
                   next_method = '__fail__',
                   next_kwargs = '{"error": "Trigger timeout"}'::jsonb,
                   scheduled_dttm = now(),
                   trigger_id = null
             where state = 'deferred' and trigger_timeout is not null and trigger_timeout < now()
            "#,
        )
        .execute(self.pool)
        .await?
        .rows_affected();
        Ok(updated as usize)
    }

    /// `check_awaiting_input_timeouts` (`SJR:3900-3990`): resolve a parked HITL task whose deadline
    /// passed -- with the response that landed just in time, the configured defaults, or the
    /// timeout failure event the operator raises on.
    async fn check_awaiting_input_timeouts(&self) -> Result<usize, SchedulerError> {
        let rows = sqlx::query(
            r#"
            select ti.id::text as id, ti.next_kwargs,
                   h.chosen_options, h.params_input, h.params, h.responded_at, h.responded_by,
                   h.defaults
              from task_instance ti
              left join hitl_detail h on h.ti_id = ti.id
             where ti.state = 'awaiting_input' and ti.trigger_timeout < now()
             order by ti.id
             limit 100
               for update of ti skip locked
            "#,
        )
        .fetch_all(self.pool)
        .await?;
        let mut resolved = 0;
        for row in &rows {
            let id: String = row.try_get("id")?;
            let mut next_kwargs: Value = row
                .try_get::<Option<Value>, _>("next_kwargs")?
                .unwrap_or_else(|| json!({}));
            let event = if let Some(responded_at) =
                row.try_get::<Option<DateTime<Utc>>, _>("responded_at")?
            {
                json!({
                    "chosen_options": row
                        .try_get::<Option<Value>, _>("chosen_options")?
                        .unwrap_or_else(|| json!([])),
                    "params_input": row
                        .try_get::<Option<Value>, _>("params_input")?
                        .unwrap_or_else(|| json!({})),
                    "responded_at": hitl_serde_datetime(responded_at),
                    "responded_by_user": row.try_get::<Option<Value>, _>("responded_by")?,
                    "timedout": false,
                })
            } else if let Some(defaults) = row.try_get::<Option<Value>, _>("defaults")? {
                let params_input = default_params_input(row.try_get("params")?);
                let event = json!({
                    "chosen_options": defaults,
                    "params_input": params_input,
                    "responded_at": hitl_serde_datetime(Utc::now()),
                    "responded_by_user": Value::Null,
                    "timedout": true,
                });
                sqlx::query(
                    r#"
                    update hitl_detail
                       set chosen_options = $2, params_input = $3, responded_by = null,
                           responded_at = now()
                     where ti_id = $1::uuid
                    "#,
                )
                .bind(&id)
                .bind(event.get("chosen_options").cloned().unwrap_or(Value::Null))
                .bind(event.get("params_input").cloned().unwrap_or(Value::Null))
                .execute(self.pool)
                .await?;
                event
            } else {
                json!({
                    "error": "The Human-in-the-loop response timeout has passed without a response.",
                    "error_type": "timeout",
                })
            };
            match &mut next_kwargs {
                Value::Object(kwargs) => {
                    kwargs.insert("event".to_string(), event);
                }
                _ => next_kwargs = json!({ "event": event }),
            }
            sqlx::query(
                r#"
                update task_instance
                   set next_kwargs = $2, trigger_id = null, state = 'scheduled',
                       scheduled_dttm = now()
                 where id = $1::uuid
                "#,
            )
            .bind(&id)
            .bind(&next_kwargs)
            .execute(self.pool)
            .await?;
            resolved += 1;
        }
        Ok(resolved)
    }

    /// `_start_queued_dagruns`: running = due, unpaused, under `max_active_runs`.
    /// `_start_queued_dagruns` (`SJR:3179-3273`): the candidate runs are filtered/reordered by
    /// `get_queued_dag_runs_to_set_running` and then started one by one, so the per-backfill
    /// `max_active_runs` and the Dag's own limit are re-checked against the runs already started in
    /// this pass. A paused backfill starts nothing.
    async fn start_queued_runs(&self) -> Result<usize, SchedulerError> {
        let running = sqlx::query(
            r#"
            select dag_id, backfill_id, count(*) as running
              from dag_run where state = 'running'
             group by dag_id, backfill_id
            "#,
        )
        .fetch_all(self.pool)
        .await?;
        let mut active: HashMap<(String, Option<i32>), i64> = HashMap::new();
        for row in &running {
            active.insert(
                (row.get("dag_id"), row.get("backfill_id")),
                row.get("running"),
            );
        }
        let candidates = sqlx::query(
            r#"
            select dr.id, dr.dag_id, dr.backfill_id,
                   coalesce(b.max_active_runs, d.max_active_runs) as max_active_runs
              from dag_run dr
              join dag d on d.dag_id = dr.dag_id
              left join backfill b on b.id = dr.backfill_id
              left join backfill_dag_run bdr on bdr.dag_run_id = dr.id
             where dr.state = 'queued'
               and dr.run_after <= now()
               and not d.is_paused
               and not d.is_stale
               and (dr.backfill_id is null or not coalesce(b.is_paused, false))
               and (select count(*) from dag_run r2
                     where r2.dag_id = dr.dag_id
                       and r2.backfill_id is not distinct from dr.backfill_id
                       and r2.state = 'running')
                   < coalesce(b.max_active_runs, d.max_active_runs, 2147483647)
             order by (dr.backfill_id is not null), bdr.sort_ordinal nulls first,
                      dr.last_scheduling_decision nulls first, dr.run_after
             limit $1
            "#,
        )
        .bind(self.config.max_dagruns_per_loop_to_schedule.max(1))
        .fetch_all(self.pool)
        .await?;
        let mut started = 0;
        for row in &candidates {
            let key = (row.get("dag_id"), row.get::<Option<i32>, _>("backfill_id"));
            let limit: Option<i32> = row.get("max_active_runs");
            let current = active.entry(key).or_insert(0);
            if limit.is_some_and(|limit| *current >= limit as i64) {
                continue;
            }
            let updated = sqlx::query(
                "update dag_run set state = 'running', start_date = now() where id = $1 and state = 'queued'",
            )
            .bind(row.get::<i32, _>("id"))
            .execute(self.pool)
            .await?
            .rows_affected();
            if updated > 0 {
                *current += 1;
                started += 1;
            }
        }
        Ok(started)
    }

    /// `_mark_backfills_complete` (`SJR:2678-2710`): a backfill with an association (or past the
    /// 2-minute initialization window) and no queued/running run is finished.
    async fn mark_backfills_complete(&self) -> Result<usize, SchedulerError> {
        let updated = sqlx::query(
            r#"
            update backfill b
               set completed_at = now(), updated_at = now()
             where b.completed_at is null
               and (exists (select 1 from backfill_dag_run r where r.backfill_id = b.id)
                    or b.created_at < now() - interval '2 minutes')
               and not exists (
                    select 1 from dag_run dr
                     where dr.backfill_id = b.id and dr.state in ('running', 'queued'))
            "#,
        )
        .execute(self.pool)
        .await?
        .rows_affected();
        Ok(updated as usize)
    }

    /// The running runs this pass examines, each with `_verify_integrity_if_dag_changed`'s cheap
    /// decision (`check_version_id_exists_in_dr`): a run with no instance at its Dag's latest
    /// version needs the integrity check. One statement for the whole batch, with no extra
    /// round trip per run; a run pinned to a bundle version never verifies (`SJR:3408`).
    async fn running_runs(
        &self,
    ) -> Result<Vec<(String, String, bool, Option<String>)>, SchedulerError> {
        let rows = sqlx::query(
            r#"
            select dr.dag_id, dr.run_id,
                   latest.id::text as latest_version,
                   (coalesce(dr.bundle_version, '') = '' and not exists (
                       select 1 from task_instance ti
                        where ti.dag_id = dr.dag_id and ti.run_id = dr.run_id
                          and ti.dag_version_id = latest.id)) as needs_verify
              from dag_run dr
              join dag d on d.dag_id = dr.dag_id
              left join lateral (
                  select v.id from dag_version v
                   where v.dag_id = dr.dag_id
                   order by v.version_number desc
                   limit 1) latest on true
             where dr.state = 'running'
               and dr.run_after <= now()
               and not d.is_paused and not d.is_stale
             order by dr.last_scheduling_decision nulls first, dr.run_after
             limit $1
            "#,
        )
        .bind(self.config.max_dagruns_per_loop_to_schedule.max(1))
        .fetch_all(self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|row| {
                (
                    row.get("dag_id"),
                    row.get("run_id"),
                    row.get("needs_verify"),
                    row.get("latest_version"),
                )
            })
            .collect())
    }

    /// The critical section: advisory lock, pool capacity, `scheduled` → `queued`, then publish.
    async fn queue_scheduled(&self) -> Result<usize, SchedulerError> {
        let mut tx = self.pool.begin().await?;
        let locked: bool = sqlx::query_scalar("select pg_try_advisory_xact_lock($1)")
            .bind(SCHEDULER_LOCK)
            .fetch_one(&mut *tx)
            .await?;
        if !locked {
            tx.rollback().await?;
            return Ok(0);
        }

        // `slot_pool FOR UPDATE NOWAIT`: another scheduler refreshing the pools must not block
        // us. `None` means another transaction holds the rows, so this pass does nothing.
        let Some(mut capacity) = pool_capacity(&mut tx).await? else {
            tx.rollback().await?;
            return Ok(0);
        };
        // `core.parallelism` caps every queued+running TI, across pools.
        let total_active: i64 = sqlx::query_scalar(
            "select count(*) from task_instance where state in ('queued', 'running') and working_set",
        )
        .fetch_one(&mut *tx)
        .await?;
        let mut global_free = (self.config.parallel_slots - total_active).max(0);

        // Pools with open slots, as arrays for the candidate join: 3.4.1 leaves a full pool out
        // of the next query, and a task that cannot fit its pool never takes a place in the
        // batch, so it cannot starve the tasks behind it.
        let (pool_names, pool_free): (Vec<String>, Vec<i64>) = capacity
            .iter()
            .filter(|(_, slots)| slots.free > 0)
            .map(|(pool, slots)| (pool.clone(), slots.free))
            .unzip();
        for line in unqueueable_pool_warnings(&mut tx, &capacity).await? {
            eprintln!("airflow-scheduler: {line}");
        }
        let candidates = queue_candidates(
            &mut tx,
            self.config.max_tis_per_query.max(1),
            &pool_names,
            &pool_free,
        )
        .await?;

        let mut frames = Vec::new();
        let mut labels = Vec::new();
        let mut queues = Vec::new();
        let mut ids = Vec::new();
        let mut dag_active: HashMap<String, i64> = HashMap::new();
        let default_queue = airflow_config::get("operators", "default_queue")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "default".to_string());
        for row in &candidates {
            let dag_id: String = row.get("dag_id");
            let active = dag_active
                .entry(dag_id.clone())
                .or_insert(row.get("dag_active"));
            // `dag.max_active_tasks` caps the Dag's queued+running tasks across its runs.
            let dag_cap = row.get::<i32, _>("max_active_tasks") as i64;
            if *active >= dag_cap.min(self.config.parallel_slots) {
                continue;
            }
            // `_try_to_load_executor`: a task or callback naming an executor this scheduler does
            // not run is starved (left scheduled), never failed and never published elsewhere.
            let task_executor: Option<String> = row.try_get("executor")?;
            let executor = match resolve_executor_name(
                task_executor.as_deref(),
                None,
                &self.executors,
            ) {
                Ok(executor) => executor,
                Err(_) => {
                    eprintln!(
                        "airflow-scheduler: Executor, {}, was not found but a Task or Callback was configured to use it",
                        task_executor.as_deref().unwrap_or("None")
                    );
                    continue;
                }
            };
            if executor.module_path != CELERY_EXECUTOR_PATH {
                eprintln!(
                    "airflow-scheduler: executor {} cannot run {}.{} yet; leaving it scheduled",
                    executor.display_name(),
                    dag_id,
                    row.get::<String, _>("task_id")
                );
                continue;
            }
            let pool: String = row.get("pool");
            let need = row.get::<Option<i32>, _>("pool_slots").unwrap_or(1).max(1) as i64;
            // The candidate join already dropped pools that were full or too small for the
            // request; the snapshot can still be exhausted by an earlier task of this batch.
            if pool_verdict(need, capacity.get(&pool)) != PoolVerdict::Fits {
                continue;
            }
            if global_free <= 0 {
                continue;
            }
            capacity.get_mut(&pool).expect("a fitting pool exists").free -= need;
            global_free -= 1;
            *active += 1;

            let external_id = uuid::Uuid::new_v4().to_string();
            let updated = sqlx::query(
                r#"
                update task_instance
                   set state = 'queued', queued_dttm = now(), queued_by_job_id = $2,
                       external_executor_id = $3, hostname = ''
                 where id = $1::uuid and state = 'scheduled' and working_set
                "#,
            )
            .bind(row.get::<String, _>("id"))
            .bind(self.job_id)
            .bind(&external_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if updated == 0 {
                continue;
            }

            let try_number: i32 = row.get("try_number");
            let run_id: String = row.get("run_id");
            let task_id: String = row.get("task_id");
            let carrier: Option<Value> = row.try_get::<Option<Value>, _>("context_carrier")?;
            let carrier = carrier
                .and_then(|value| value.get("__var").cloned())
                .unwrap_or(Value::Null);
            let queue: String = row
                .try_get::<Option<String>, _>("queue")?
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| default_queue.clone());
            // `ExecuteTask.make` (`executors/workloads/task.py:156-170`): the workload carries the
            // run's bundle version, never the Dag row's, and the manifest only for a pinned run
            // whose created version still carries that same bundle version.
            let run_bundle_version: Option<String> = row.try_get("run_bundle_version")?;
            let created_bundle_version: Option<String> = row.try_get("created_bundle_version")?;
            let version_data: Option<sqlx::types::Json<Value>> =
                row.try_get("created_version_data")?;
            let version_data = resolved_version_data(
                run_bundle_version.as_deref(),
                created_bundle_version.as_deref(),
                version_data.map(|data| data.0),
            );
            let ti = TiRef {
                id: row.get("id"),
                task_id: task_id.clone(),
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                try_number: try_number as i64,
                dag_version_id: row.get("dag_version_id"),
                map_index: row.get::<i32, _>("region_index") as i64,
                hostname: Some(String::new()),
                context_carrier: Some(carrier),
                queue: queue.clone(),
                pool_slots: row.get::<Option<i32>, _>("pool_slots").unwrap_or(1) as i64,
                priority_weight: row.get::<Option<i32>, _>("priority_weight").unwrap_or(1) as i64,
            };
            let workload = Workload {
                token: token(&ti, 600).map_err(SchedulerError::Workload)?,
                dag_rel_path: row
                    .try_get::<Option<String>, _>("relative_fileloc")?
                    .unwrap_or_default(),
                bundle_info: BundleInfo {
                    name: row.get("bundle_name"),
                    version: run_bundle_version,
                    version_data,
                },
                log_path: Some(format!(
                    "dag_id={dag_id}/run_id={run_id}/task_id={task_id}/attempt={try_number}.log"
                )),
                ti,
                sentry_integration: "sentry_sdk.integrations.celery.CeleryIntegration".to_string(),
                type_: WorkloadType::ExecuteTask,
            };
            frames.push(frame(&workload, &external_id));
            labels.push(format!("{dag_id}.{task_id} try={try_number}"));
            queues.push(queue);
            ids.push(row.get::<String, _>("id"));
        }
        tx.commit().await?;

        let mut broker_down = false;
        let mut last_heartbeat = std::time::Instant::now();
        for (((value, label), queue), id) in frames.iter().zip(labels).zip(queues).zip(ids) {
            // Once one publish has used up its retries, do not pay the full cost for the rest of
            // the batch: one cheap attempt each, and a success closes the breaker again.
            let retries = if broker_down {
                0
            } else {
                publish_max_retries()
            };
            match publish_with_retries(&self.config.redis_url, &queue, value, retries).await {
                Ok(()) => {
                    broker_down = false;
                    println!("airflow-scheduler: queued {label}");
                }
                Err(err) => {
                    broker_down = true;
                    eprintln!("airflow-scheduler: cannot publish {label}: {err}");
                    // 3.4.1's `_handle_executor_events` logs the mismatch before turning the
                    // executor's FAILED event into `handle_failure`.
                    let executor = default_executor(&self.executors).class_name();
                    insert_event_for(
                        self.pool,
                        &id,
                        "state mismatch",
                        &format!(
                            "Executor {executor} reported that the task instance {label} finished with state failed, but the task instance's state attribute is queued. Learn more: https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html#task-state-changed-externally"
                        ),
                    )
                    .await?;
                    handle_attempt_failure(
                        self.pool,
                        &id,
                        &["queued"],
                        &format!("Task could not be published to the broker ({err})."),
                        None,
                        None,
                    )
                    .await?;
                }
            }
            // The publish attempts can take seconds; keep the scheduler job alive meanwhile, but
            // do not pay an UPDATE on the job row for every task of a batch.
            if last_heartbeat.elapsed().as_secs_f64() >= self.heartbeat_secs() {
                self.heartbeat().await?;
                last_heartbeat = std::time::Instant::now();
            }
        }
        Ok(frames.len())
    }

    pub fn idle_sleep_secs(&self) -> f64 {
        self.config.idle_sleep_secs
    }

    pub fn heartbeat_secs(&self) -> f64 {
        self.config.heartbeat_secs
    }
}

/// One pool under the scheduler critical section: the total slots (`-1`, unlimited, is stored
/// as `i64::MAX`) and the open ones, like `PoolStats` (`models/pool.py:185-260`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PoolCapacity {
    total: i64,
    free: i64,
}

/// What `_select_task_instances_to_queue` does with one TI against its pool
/// (`SJR:855-930`): a missing pool or a full one starves the pool, a request above the total or
/// above the free slots starves the task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PoolVerdict {
    Fits,
    NoSuchPool,
    PoolFull,
    RequestAboveTotal,
    NotEnoughSlots,
}

fn pool_verdict(need: i64, capacity: Option<&PoolCapacity>) -> PoolVerdict {
    let Some(capacity) = capacity else {
        return PoolVerdict::NoSuchPool;
    };
    if capacity.free <= 0 {
        return PoolVerdict::PoolFull;
    }
    if need > capacity.total {
        return PoolVerdict::RequestAboveTotal;
    }
    if need > capacity.free {
        return PoolVerdict::NotEnoughSlots;
    }
    PoolVerdict::Fits
}

/// `Pool.slots_stats(lock_rows=True)` inside the critical section: the pool rows locked
/// `NOWAIT` (`None` when another scheduler holds them, SQLSTATE `55P03`) and open slots =
/// total - running - queued - deferred when the pool includes deferred. Occupancy is
/// `sum(pool_slots)`, never a count of task instances. A TI whose pool has no row is left out,
/// like the ORM loop that skips unknown pools.
async fn pool_capacity(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<Option<HashMap<String, PoolCapacity>>, SchedulerError> {
    let pools =
        match sqlx::query("select pool, slots, include_deferred from slot_pool for update nowait")
            .fetch_all(&mut **tx)
            .await
        {
            Ok(pools) => pools,
            Err(err)
                if err
                    .as_database_error()
                    .and_then(|error| error.code())
                    .as_deref()
                    == Some("55P03") =>
            {
                return Ok(None);
            }
            Err(err) => return Err(err.into()),
        };
    let mut capacity: HashMap<String, PoolCapacity> = pools
        .iter()
        .map(|row| {
            let slots = row.get::<i32, _>("slots") as i64;
            let total = if slots < 0 { i64::MAX } else { slots };
            (row.get("pool"), PoolCapacity { total, free: total })
        })
        .collect();
    let include_deferred: HashMap<String, bool> = pools
        .iter()
        .map(|row| (row.get("pool"), row.get("include_deferred")))
        .collect();
    let used = sqlx::query(
        r#"
        select pool,
               coalesce(sum(pool_slots) filter (where state in ('queued', 'running')), 0) as active,
               coalesce(sum(pool_slots) filter (where state = 'deferred'), 0) as deferred
          from task_instance
         where state in ('queued', 'running', 'deferred') and working_set
         group by pool
        "#,
    )
    .fetch_all(&mut **tx)
    .await?;
    for row in &used {
        let pool: String = row.get("pool");
        let Some(slots) = capacity.get_mut(&pool) else {
            continue;
        };
        let deferred: i64 = row.get("deferred");
        slots.free -= row.get::<i64, _>("active")
            + if include_deferred.get(&pool).copied().unwrap_or(false) {
                deferred
            } else {
                0
            };
    }
    Ok(Some(capacity))
}

/// `_resolve_version_data` (`models/dag_version.py:414-429`): the bundle manifest only for a
/// pinned run whose created Dag version still carries the same bundle version. An unpinned run
/// follows the latest bundle and gets none.
fn resolved_version_data(
    run_bundle_version: Option<&str>,
    created_bundle_version: Option<&str>,
    version_data: Option<Value>,
) -> Option<Value> {
    match (run_bundle_version, created_bundle_version, version_data) {
        (Some(run), Some(created), Some(data)) if run == created => Some(data),
        _ => None,
    }
}

/// One line per pool that can never run its scheduled tasks this pass, instead of 3.4.1's line
/// per task per second (`SJR:855-930`): an unknown pool, or a request above the pool total.
async fn unqueueable_pool_warnings(
    tx: &mut Transaction<'_, Postgres>,
    capacity: &HashMap<String, PoolCapacity>,
) -> Result<Vec<String>, SchedulerError> {
    let rows = sqlx::query(
        r#"
        select ti.pool,
               count(*) as tasks,
               max(greatest(coalesce(ti.pool_slots, 1), 1))::bigint as requested
          from task_instance ti
         where ti.state = 'scheduled' and ti.working_set
         group by ti.pool
        "#,
    )
    .fetch_all(&mut **tx)
    .await?;
    let mut lines = Vec::new();
    for row in &rows {
        let pool: String = row.get("pool");
        let tasks: i64 = row.get("tasks");
        let requested: i64 = row.get("requested");
        match capacity.get(&pool) {
            None => lines.push(format!(
                "{tasks} task(s) using non-existent pool {pool} will not be scheduled"
            )),
            Some(slots) if requested > slots.total => lines.push(format!(
                "{tasks} task(s) in pool {pool} request {requested} slots, more than the pool total {}; they will not be scheduled",
                slots.total
            )),
            Some(_) => {}
        }
    }
    Ok(lines)
}

/// One batch of schedulable TIs in priority order, locked so no other scheduler takes the same
/// row. `pools`/`free` are the pools with open slots: a task whose pool is full, unknown, or
/// cannot fit its request never takes a place. The bundle metadata comes from the run: its
/// `bundle_version` and the `version_data` of the version it was created at
/// (`ExecuteTask.make`, `executors/workloads/task.py:156-170`).
async fn queue_candidates(
    tx: &mut Transaction<'_, Postgres>,
    limit: i64,
    pools: &[String],
    free: &[i64],
) -> Result<Vec<sqlx::postgres::PgRow>, SchedulerError> {
    let rows = sqlx::query(
        r#"
        select ti.id::text as id, ti.dag_id, ti.run_id, ti.task_id, ti.try_number,
               ti.dag_version_id::text as dag_version_id, ti.region_index, ti.queue,
               ti.executor,
               ti.pool, ti.pool_slots, ti.priority_weight, ti.hostname,
               ti.context_carrier, d.relative_fileloc, d.bundle_name,
               d.max_active_tasks,
               dr.context_carrier as run_carrier,
               dr.bundle_version as run_bundle_version,
               dv.version_data as created_version_data,
               dv.bundle_version as created_bundle_version,
               (select count(*) from task_instance t2 where t2.dag_id = ti.dag_id
                  and t2.state in ('queued', 'running') and t2.working_set) as dag_active
        from task_instance ti
        join dag d on d.dag_id = ti.dag_id
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join unnest($2::text[], $3::bigint[]) as p(pool, free) on p.pool = ti.pool
        left join dag_version dv on dv.id = dr.created_dag_version_id
        where ti.state = 'scheduled' and ti.working_set
          and greatest(coalesce(ti.pool_slots, 1), 1) <= p.free
        order by -ti.priority_weight, dr.logical_date, ti.region_index
        limit $1
        "#,
    )
    .bind(limit)
    .bind(pools)
    .bind(free)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows)
}

/// `[celery] operation_timeout` bounds one publish and `task_publish_max_retries` retries it
/// (`celery_executor_utils.py:98,489-492`; `celery_executor.py:159,211-225`), so a broker hiccup
/// does not abort the scheduler loop.
async fn publish_with_retries(
    url: &str,
    queue: &str,
    frame: &Value,
    max_retries: u32,
) -> Result<(), String> {
    let timeout = std::time::Duration::from_secs_f64(
        airflow_config::get("celery", "operation_timeout")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| *value > 0.0)
            .unwrap_or(1.0),
    );
    let mut last = String::new();
    for attempt in 0..=max_retries {
        match tokio::time::timeout(timeout, publish(url, queue, frame)).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(err)) => last = err.to_string(),
            Err(_) => last = format!("publish timed out after {timeout:?}"),
        }
        if attempt < max_retries {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    Err(last)
}

/// `[celery] task_publish_max_retries` (3 by default, `celery_executor.py:159`).
fn publish_max_retries() -> u32 {
    airflow_config::get("celery", "task_publish_max_retries")
        .and_then(|value| value.trim().parse::<u32>().ok())
        .unwrap_or(3)
}

/// One loop pass: total row writes and the task instances queued by the critical section.
/// The loop processes no executor finished events (workers write TI state through the Execution
/// API), so `queued_tis` alone decides whether the pass was idle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunActions {
    pub actions: usize,
    pub queued_tis: usize,
}

/// `_run_scheduler_loop` run-limit accounting: an active pass resets the idle streak.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunCounter {
    pub loops: i64,
    pub idle: i64,
}

impl RunCounter {
    pub fn record(&mut self, idle: bool) {
        self.loops += 1;
        if idle {
            self.idle += 1;
        } else {
            self.idle = 0;
        }
    }

    pub fn should_stop(&self, num_runs: i64, only_idle: bool) -> bool {
        let run_count = if only_idle { self.idle } else { self.loops };
        num_runs > 0 && run_count >= num_runs
    }
}

/// Run passes until the limit is reached. `num_runs <= 0` means unlimited; with `only_idle` only
/// idle passes count toward the limit.
pub async fn run_loop(
    scheduler: &Scheduler,
    num_runs: i64,
    only_idle: bool,
) -> Result<(), SchedulerError> {
    let mut counter = RunCounter::default();
    loop {
        let pass = scheduler.run_once().await?;
        counter.record(pass.queued_tis == 0);
        if counter.should_stop(num_runs, only_idle) {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_secs_f64(
            scheduler.idle_sleep_secs(),
        ))
        .await;
    }
}

/// The SDK serde form of an aware UTC datetime (`serde/serializers/datetime.py:51-60`), so the
/// worker's `deserialize(next_kwargs)` turns `responded_at` back into a `datetime`.
fn hitl_serde_datetime(at: DateTime<Utc>) -> Value {
    let timestamp = at.timestamp() as f64 + f64::from(at.timestamp_subsec_micros()) / 1_000_000.0;
    json!({
        "__classname__": "datetime.datetime",
        "__version__": 2,
        "__data__": {
            "timestamp": timestamp,
            "tz": {
                "__classname__": "builtins.tuple",
                "__version__": 1,
                "__data__": ["UTC", "pendulum.tz.timezone.FixedTimezone", 1, true],
            },
        },
    })
}

/// The timeout sweep turns each stored param into its input value (`SJR:3932-3936`).
fn default_params_input(params: Option<Value>) -> Value {
    let Some(Value::Object(params)) = params else {
        return json!({});
    };
    let mut input = serde_json::Map::new();
    for (key, value) in params {
        let value = match &value {
            Value::Object(map) if map.contains_key("value") => {
                map.get("value").cloned().unwrap_or(Value::Null)
            }
            _ => value,
        };
        input.insert(key, value);
    }
    Value::Object(input)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(num_runs: i64, only_idle: bool) -> SchedulerConfig {
        SchedulerConfig {
            redis_url: String::new(),
            heartbeat_secs: 1.0,
            idle_sleep_secs: 0.1,
            parallel_slots: 1,
            max_dagruns_per_loop: 1,
            max_dagruns_per_loop_to_schedule: 1,
            max_tis_per_query: 1,
            orphaned_check_interval_secs: 300.0,
            task_queued_timeout_secs: 600.0,
            stuck_retries: 2,
            num_runs,
            only_idle,
            max_consecutive_failed_dag_runs: 0,
        }
    }

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[tokio::test]
    async fn a_refused_publish_is_retried_then_errors() {
        let started = std::time::Instant::now();
        let result = publish_with_retries("redis://127.0.0.1:1/0", "default", &json!({}), 3).await;
        assert!(result.is_err());
        // Four attempts (default max retries 3) with a pause between them.
        assert!(started.elapsed() >= std::time::Duration::from_millis(400));
    }

    /// One mapped sibling stops heartbeating: only its attempt is archived and retried. A write
    /// keyed by `(dag_id, run_id, task_id)` would also reset the healthy sibling.
    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    // The test points the process at its scratch database, like the scheduler integration tests.
    #[allow(unsafe_code)]
    async fn a_stale_mapped_attempt_does_not_touch_its_sibling() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect(
            "AIRFLOW_SCHEDULER_DSN (a PostgreSQL server, never the Airflow installation DSN)",
        );
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
        // The scheduler connects through `airflow_db::pool()`, which reads this setting.
        unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
        let mut config = SchedulerConfig::from_config();
        config.redis_url = String::new();
        let scheduler = Scheduler::start(config).await.expect("scheduler start");
        let pool = scheduler.pool;
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name, active, template_params)
            values ('dags-folder', true, '{}') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                             bundle_name, fileloc, timetable_type, partition_mapper_info,
                             max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, has_import_errors, fail_fast,
                             timetable_asset_gated)
            values ('sched_mapped', false, false, false, false, 'dags-folder',
                    '/opt/airflow/dags/sched_mapped.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, false, false,
                    false, false);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
            values (nextval('dag_run_id_seq'), 'sched_mapped', 'existing', 'manual', now(),
                    'running', now());
            insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                                       try_number, max_tries, pool, pool_slots, queue, state,
                                       working_set, last_heartbeat_at)
            values
              ('00000000-0000-4000-8000-000000000021'::uuid, 'mapped', 'sched_mapped',
               'existing', '00000000-0000-4000-8000-000000000020'::uuid, 0, 1, 1,
               'default_pool', 1, 'default', 'running', true, now() - interval '1 hour'),
              ('00000000-0000-4000-8000-000000000022'::uuid, 'mapped', 'sched_mapped',
               'existing', '00000000-0000-4000-8000-000000000020'::uuid, 1, 1, 1,
               'default_pool', 1, 'default', 'running', true, now());
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");
        sqlx::query("update task_instance set queued_by_job_id = $1 where dag_id = 'sched_mapped'")
            .bind(scheduler.job_id)
            .execute(pool)
            .await
            .expect("owner");

        let purged = scheduler
            .purge_tasks_without_heartbeats()
            .await
            .expect("purge");
        assert_eq!(purged, 1, "only the stale sibling is handled");
        let rows: Vec<(i32, Option<String>, Option<bool>, i32)> = sqlx::query_as(
            "select region_index, state, working_set, try_number from task_instance \
             where dag_id = 'sched_mapped' order by region_index, try_number",
        )
        .fetch_all(pool)
        .await
        .expect("read back");
        assert_eq!(
            rows,
            vec![
                (0, Some("failed".to_string()), None, 1),
                (0, Some("up_for_retry".to_string()), Some(true), 2),
                (1, Some("running".to_string()), Some(true), 1),
            ],
            "the stale attempt retried; the healthy map index is untouched"
        );
        let callbacks: i64 =
            sqlx::query_scalar("select count(*) from callback where type = 'dag_processor'")
                .fetch_one(pool)
                .await
                .expect("callbacks");
        assert_eq!(callbacks, 1);
        scheduler.complete().await.expect("job complete");
    }

    #[test]
    fn a_task_never_overfills_its_pool() {
        let pool = |total, free| super::PoolCapacity { total, free };
        assert_eq!(
            super::pool_verdict(2, Some(&pool(3, 2))),
            super::PoolVerdict::Fits
        );
        // More slots than the pool has at all: starved, whatever is free.
        assert_eq!(
            super::pool_verdict(2, Some(&pool(1, 1))),
            super::PoolVerdict::RequestAboveTotal
        );
        // Two slots needed, one free: the pool must not go over its limit.
        assert_eq!(
            super::pool_verdict(2, Some(&pool(3, 1))),
            super::PoolVerdict::NotEnoughSlots
        );
        assert_eq!(
            super::pool_verdict(1, Some(&pool(3, 0))),
            super::PoolVerdict::PoolFull
        );
        assert_eq!(super::pool_verdict(1, None), super::PoolVerdict::NoSuchPool);
        // An unlimited pool (`slots = -1`) fits any finite request.
        assert_eq!(
            super::pool_verdict(4, Some(&pool(i64::MAX, i64::MAX))),
            super::PoolVerdict::Fits
        );
    }

    #[test]
    fn version_data_only_for_a_pinned_run_on_the_same_bundle_version() {
        let data = json!({"files": ["d.py"]});
        assert_eq!(
            super::resolved_version_data(Some("v"), Some("v"), Some(data.clone())),
            Some(data.clone())
        );
        // A code-only re-parse can move the version's bundle on; the run stays pinned.
        assert_eq!(
            super::resolved_version_data(Some("v"), Some("other"), Some(data.clone())),
            None
        );
        // An unpinned run follows the latest bundle and ships no manifest.
        assert_eq!(
            super::resolved_version_data(None, Some("v"), Some(data.clone())),
            None
        );
        assert_eq!(
            super::resolved_version_data(Some("v"), Some("v"), None),
            None
        );
    }

    /// The pool capacity is `sum(pool_slots)`, not a count of task instances, and a candidate
    /// carries the run's bundle version and manifest, never the Dag row's.
    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn pool_capacity_sums_slots_and_candidates_carry_the_run_bundle() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect(
            "AIRFLOW_SCHEDULER_DSN (a PostgreSQL server, never the Airflow installation DSN)",
        );
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
        let pool = scratch.pool();
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}');
            insert into slot_pool (pool, slots, description, include_deferred, team_name)
            values ('default_pool', 8, '', false, null),
                   ('deferred_pool', 4, '', true, null),
                   ('plain_pool', 4, '', false, null),
                   ('tiny_pool', 1, '', false, null);
            insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                             bundle_name, fileloc, timetable_type, partition_mapper_info,
                             max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, has_import_errors, fail_fast,
                             timetable_asset_gated)
            values ('d', false, false, false, false, 'dags-folder', '/dags/d.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, false, false,
                    false, false);
            insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                     version_data, created_at, last_updated)
            values ('00000000-0000-4000-8000-000000000001'::uuid, 1, 'd', 'dags-folder', 'bundle-v',
                    '{"files": ["d.py"]}'::json, now(), now());
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                                 bundle_version, created_dag_version_id)
            values (nextval('dag_run_id_seq'), 'd', 'pinned', 'manual', now(), 'running',
                    '2026-01-01', 'bundle-v', '00000000-0000-4000-8000-000000000001'::uuid),
                   (nextval('dag_run_id_seq'), 'd', 'unpinned', 'manual', now(), 'running',
                    '2026-01-02', null, '00000000-0000-4000-8000-000000000001'::uuid);
            insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                                       try_number, max_tries, pool, pool_slots, queue, state,
                                       working_set, priority_weight)
            values
              ('00000000-0000-4000-8000-000000000011'::uuid, 'two_slots', 'd', 'pinned',
               '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 2,
               'default', 'running', true, 1),
              ('00000000-0000-4000-8000-000000000012'::uuid, 'one_slot', 'd', 'pinned',
               '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1,
               'default', 'queued', true, 1),
              ('00000000-0000-4000-8000-000000000013'::uuid, 'parked', 'd', 'pinned',
               '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'deferred_pool', 3,
               'default', 'deferred', true, 1),
              ('00000000-0000-4000-8000-000000000014'::uuid, 'parked', 'd', 'pinned',
               '00000000-0000-0000-0000-000000000000'::uuid, 1, 1, 0, 'plain_pool', 3,
               'default', 'deferred', true, 1),
              ('00000000-0000-4000-8000-000000000015'::uuid, 'waiting', 'd', 'pinned',
               '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1,
               'default', 'scheduled', true, 1),
              ('00000000-0000-4000-8000-000000000016'::uuid, 'waiting', 'd', 'unpinned',
               '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1,
               'default', 'scheduled', true, 1);
            -- Twenty high-priority tasks that can never fit their pool, one normal task: the
            -- normal one must still be selected, and the two pools reported once.
            insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                                       try_number, max_tries, pool, pool_slots, queue, state,
                                       working_set, priority_weight)
            select gen_random_uuid(), 'over_' || i, 'd', 'pinned',
                   '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'tiny_pool', 2,
                   'default', 'scheduled', true, 100
            from generate_series(1, 20) i;
            insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                                       try_number, max_tries, pool, pool_slots, queue, state,
                                       working_set, priority_weight)
            values
              ('00000000-0000-4000-8000-000000000021'::uuid, 'normal', 'd', 'pinned',
               '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1,
               'default', 'scheduled', true, 1),
              ('00000000-0000-4000-8000-000000000022'::uuid, 'ghost', 'd', 'pinned',
               '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'ghost_pool', 1,
               'default', 'scheduled', true, 1);
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");

        // A hung lock must fail the test, not wait for the suite's timeout.
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            let mut tx = pool.begin().await.expect("transaction");
            let capacity = super::pool_capacity(&mut tx)
                .await
                .expect("capacity")
                .expect("pool rows are free");
            // 8 - (2 + 1): a two-slot instance uses two slots, deferred is not counted here.
            assert_eq!(
                capacity["default_pool"],
                super::PoolCapacity { total: 8, free: 5 }
            );
            // `include_deferred`: 4 - 3.
            assert_eq!(
                capacity["deferred_pool"],
                super::PoolCapacity { total: 4, free: 1 }
            );
            assert_eq!(
                capacity["plain_pool"],
                super::PoolCapacity { total: 4, free: 4 }
            );

            let (pool_names, pool_free): (Vec<String>, Vec<i64>) = capacity
                .iter()
                .filter(|(_, slots)| slots.free > 0)
                .map(|(pool, slots)| (pool.clone(), slots.free))
                .unzip();
            let rows = super::queue_candidates(&mut tx, 10, &pool_names, &pool_free)
                .await
                .expect("candidates");
            let task_ids: Vec<String> = rows.iter().map(|row| row.get("task_id")).collect();
            // The twenty tasks that cannot fit their pool never take a place: the normal one
            // is still in the batch.
            assert!(task_ids.iter().any(|task| task == "normal"), "{task_ids:?}");
            assert!(
                !task_ids.iter().any(|task| task.starts_with("over_")),
                "{task_ids:?}"
            );
            assert!(!task_ids.iter().any(|task| task == "ghost"), "{task_ids:?}");
            let warnings = super::unqueueable_pool_warnings(&mut tx, &capacity)
                .await
                .expect("warnings");
            assert!(
                warnings
                    .iter()
                    .any(|line| line.contains("non-existent pool ghost_pool")),
                "{warnings:?}"
            );
            assert!(
                warnings
                    .iter()
                    .any(|line| line.contains("pool tiny_pool") && line.contains("total 1")),
                "{warnings:?}"
            );
            for row in &rows {
                let run: String = row.get("run_id");
                let run_bundle: Option<String> = row.try_get("run_bundle_version").unwrap();
                let created_bundle: Option<String> = row.try_get("created_bundle_version").unwrap();
                let version_data: Option<sqlx::types::Json<Value>> =
                    row.try_get("created_version_data").unwrap();
                let resolved = super::resolved_version_data(
                    run_bundle.as_deref(),
                    created_bundle.as_deref(),
                    version_data.map(|data| data.0),
                );
                match run.as_str() {
                    "pinned" => {
                        assert_eq!(run_bundle.as_deref(), Some("bundle-v"));
                        assert_eq!(resolved, Some(json!({"files": ["d.py"]})));
                    }
                    "unpinned" => {
                        assert_eq!(run_bundle, None, "the Dag row's version is not used");
                        assert_eq!(resolved, None);
                    }
                    other => panic!("unexpected run {other}"),
                }
            }
            tx.rollback().await.expect("rollback");
        })
        .await
        .expect("the database test timed out");
    }

    #[test]
    fn scheduler_flags_are_tri_state_and_last_wins() {
        let parsed =
            parse_run_options(strings(&["-n", "-1", "--only-idle", "--no-only-idle"])).unwrap();
        assert_eq!(
            parsed,
            RunOptions {
                num_runs: Some(-1),
                only_idle: Some(false),
            }
        );
        let parsed = parse_run_options(strings(&["--num-runs=3", "-i"])).unwrap();
        assert_eq!(
            parsed,
            RunOptions {
                num_runs: Some(3),
                only_idle: Some(true),
            }
        );
        let parsed = parse_run_options(strings(&["-n7", "--only-idle", "-i"])).unwrap();
        assert_eq!(
            parsed,
            RunOptions {
                num_runs: Some(7),
                only_idle: Some(true),
            }
        );
        assert!(parse_run_options(strings(&["--num-runs"])).is_err());
        assert!(parse_run_options(strings(&["--num-runs=x"])).is_err());
        assert_eq!(
            parse_run_options(std::iter::empty::<String>()).unwrap(),
            RunOptions::default()
        );
    }

    #[test]
    fn only_idle_resolution_matches_cli_precedence() {
        let default = RunOptions::default();
        let explicit_idle = RunOptions {
            only_idle: Some(true),
            ..default
        };
        let explicit_no_idle = RunOptions {
            only_idle: Some(false),
            ..default
        };

        let err = resolve_run_options(&config(-1, false), explicit_idle).unwrap_err();
        assert_eq!(err, ONLY_IDLE_ERROR);
        assert!(resolve_run_options(&config(0, false), explicit_idle).is_err());
        assert!(
            resolve_run_options(
                &config(-1, false),
                RunOptions {
                    num_runs: Some(0),
                    ..explicit_idle
                }
            )
            .is_err()
        );

        let resolved = resolve_run_options(&config(-1, true), default).unwrap();
        assert!(resolved.only_idle);
        assert_eq!(resolved.warning, Some(ONLY_IDLE_WARNING));
        assert_eq!(resolved.num_runs, -1);
        let resolved = resolve_run_options(
            &config(-1, true),
            RunOptions {
                num_runs: Some(0),
                only_idle: None,
            },
        )
        .unwrap();
        assert_eq!(resolved.warning, Some(ONLY_IDLE_WARNING));

        let resolved = resolve_run_options(&config(-1, true), explicit_no_idle).unwrap();
        assert!(!resolved.only_idle);
        assert_eq!(resolved.warning, None);
        let resolved = resolve_run_options(
            &config(-1, true),
            RunOptions {
                num_runs: Some(2),
                only_idle: None,
            },
        )
        .unwrap();
        assert!(resolved.only_idle);
        assert_eq!(resolved.warning, None);
    }

    #[test]
    fn run_counter_counts_idle_loops_and_resets_on_activity() {
        let mut counter = RunCounter::default();
        counter.record(true);
        counter.record(true);
        assert!(counter.should_stop(2, true));
        assert!(!counter.should_stop(3, true));
        counter.record(false);
        assert_eq!(counter.idle, 0);
        assert_eq!(counter.loops, 3);
        assert!(!counter.should_stop(3, true));
        assert!(counter.should_stop(3, false));
        assert!(!counter.should_stop(0, false));
        assert!(!counter.should_stop(-1, true));
    }

    #[test]
    fn edges_are_reversed_from_downstream_lists() {
        let data = serde_json::json!({
            "dag": {
                "dag_id": "d",
                "tasks": [
                    {"__var": {"task_id": "a", "downstream_task_ids": ["b"]}},
                    {"__var": {"task_id": "b", "downstream_task_ids": ["c"]}},
                    {"__var": {"task_id": "c"}}
                ]
            }
        });
        let tasks = DagTasks::from_data(&data);
        let facts = crate::state::DagFacts::from_tasks(&tasks, data.get("dag").unwrap());
        assert_eq!(facts.order, ["a", "b", "c"]);
        assert_eq!(facts.upstream.get("b").unwrap(), &["a"]);
        assert!(!facts.upstream.contains_key("a"));
    }

    #[test]
    fn effective_cache_misses_when_a_version_is_rewritten_in_place() {
        let data = serde_json::json!({"dag": {"dag_id": "d", "tasks": []}});
        let tasks = Arc::new(DagTasks::from_data(&data));
        let mut cache = HashMap::new();
        cache.insert(
            "d".to_string(),
            ("v1".to_string(), "hash-a".to_string(), Arc::clone(&tasks)),
        );
        assert!(effective_cached(&cache, "d", "v1", "hash-a").is_some());
        assert!(
            effective_cached(&cache, "d", "v1", "hash-b").is_none(),
            "a rewritten version row must not reuse the old effective tasks"
        );
    }

    /// A database without `celery_taskmeta` (Celery creates it lazily) must not end the pass:
    /// the poll error is logged once and cooled down.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn a_missing_result_table_does_not_end_the_pass() {
        use std::collections::HashSet;
        use std::sync::Mutex;

        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&dsn).await;
        let pool: &'static PgPool = Box::leak(Box::new(scratch.pool().clone()));
        // One live attempt: the poll only reads the result table when there is one.
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                             partition_mapper_info, max_active_tasks,
                             max_consecutive_failed_dag_runs, has_task_concurrency_limits)
            values ('down_dag', false, false, 'dags-folder', '/opt/airflow/dags/down.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
            values (nextval('dag_run_id_seq'), 'down_dag', 'down_run', 'manual', now(), 'running',
                    '2026-11-19T00:00:00Z', '{}'::jsonb);
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, state, working_set, queued_by_job_id,
                                       external_executor_id)
            values ('00000000-0000-4000-8000-0000000000aa'::uuid, 't', 'down_dag', 'down_run',
                    1, 0, 'default_pool', 1, 'default', 'queued', true, 0, 'celery-down');
            "#,
        )
        .execute(pool)
        .await
        .expect("live attempt");
        let scheduler = Scheduler {
            pool,
            job_id: 0,
            config: SchedulerConfig::from_config(),
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            result_source: crate::executor_events::ResultSource::Metadata,
            warned_asset_timetables: Mutex::new(HashSet::new()),
            partition_unreachable_seen: Mutex::new(HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(HashMap::new()),
            effective: Mutex::new(HashMap::new()),
            executors: airflow_config::executor::parse_executor_names("CeleryExecutor", false)
                .expect("valid executor config"),
        };
        assert_eq!(
            scheduler
                .process_executor_events()
                .await
                .expect("the pass goes on"),
            0
        );
        assert!(scheduler.result_events_down(), "the failure is cooled down");
    }

    fn executors(configured: &str, multi_team: bool) -> Vec<ExecutorName> {
        airflow_config::executor::parse_executor_names(configured, multi_team)
            .expect("valid executor config")
    }

    #[test]
    fn only_celery_passes_validation_and_the_others_are_named() {
        validate_executors(&executors("CeleryExecutor", false)).expect("Celery is supported");

        let err = validate_executors(&executors("LocalExecutor", false)).unwrap_err();
        let message = err.to_string();
        assert!(message.contains("LocalExecutor"), "{message}");
        assert!(message.contains("not available yet"), "{message}");
        assert!(message.contains("CeleryExecutor"), "{message}");

        let err = validate_executors(&executors("KubernetesExecutor", false)).unwrap_err();
        let message = err.to_string();
        assert!(message.contains("KubernetesExecutor"), "{message}");
        assert!(message.contains("no native implementation"), "{message}");
        assert!(message.contains("CeleryExecutor"), "{message}");

        let err = validate_executors(&executors("CeleryExecutor;team1=CeleryExecutor", true))
            .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("team1"), "{message}");
        assert!(message.contains("global only"), "{message}");
    }

    #[test]
    fn the_default_executor_is_the_first_global_one() {
        let names = executors("LocalExecutor;team1=CeleryExecutor", true);
        assert_eq!(default_executor(&names).module_path, LOCAL_EXECUTOR_PATH);
        let names = executors("MyAlias:CeleryExecutor", false);
        assert_eq!(default_executor(&names).display_name(), "MyAlias");
    }
}
