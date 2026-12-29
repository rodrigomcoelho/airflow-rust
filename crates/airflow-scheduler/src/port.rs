//! The scheduler's manual-run loop.
//!
//! Sources: `jobs/scheduler_job_runner.py:3163-3262` (`_start_queued_dagruns`),
//! `:765-806` in `models/dagrun.py` (running runs to examine), `:1279-1478`
//! (`DagRun.update_state`), `:1720-1837` (`_get_ready_tis`), `:2659-2760` (`schedule_tis`),
//! `:690-1233` (critical section: pool, advisory lock, queue) and
//! `jobs/job.py:283-302,411-424` (job row and heartbeat).
//!
//! What still differs from 3.4.1 is listed in `docs/FUNCTIONAL_GAPS_SCHEDULER.md`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Acquire, PgPool, Postgres, Row, Transaction};

use airflow_config::executor::{CELERY_EXECUTOR_PATH, ExecutorName, LOCAL_EXECUTOR_PATH};
use airflow_dags::timetable_child;
use airflow_executor::Publisher;
use airflow_timetable::{RunInfo, TimetableError};

#[path = "schedule.rs"]
mod schedule;

#[path = "dag_changed.rs"]
mod dag_changed;

#[path = "queueing.rs"]
mod queueing;

/// `DBLocks.SCHEDULER_CRITICAL_SECTION` (`utils/db.py`).
const SCHEDULER_LOCK: i64 = 2;
/// One scheduler at a time starts queued runs ("startrun").
const START_RUNS_LOCK: i64 = 0x7374_6172_7472_756e;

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

/// The workload `log_path` (`executors/workloads/task.py:111-119`): `[logging] log_filename_template`
/// rendered for this try with the same renderer the API log reader uses. A template that cannot be
/// rendered falls back to the built-in path with a visible warning.
pub(crate) fn workload_log_path(row: &sqlx::postgres::PgRow) -> Result<String, sqlx::Error> {
    let dag_id: String = row.get("dag_id");
    let run_id: String = row.get("run_id");
    let task_id: String = row.get("task_id");
    let try_number: i32 = row.get("try_number");
    // `task_instance.region_index` is `map_index`; -1 when the task is not mapped.
    let map_index: i32 = row.get("region_index");
    let built_in =
        || format!("dag_id={dag_id}/run_id={run_id}/task_id={task_id}/attempt={try_number}.log");
    let template = row
        .try_get::<Option<String>, _>("log_template")?
        .or_else(|| airflow_config::get("logging", "log_filename_template"))
        .unwrap_or_default()
        .replace("%%", "%");
    if template.trim().is_empty() {
        return Ok(built_in());
    }
    let ti = json!({
        "dag_id": &dag_id,
        "run_id": &run_id,
        "task_id": &task_id,
        "try_number": try_number,
        "map_index": map_index,
        "region_index": map_index,
        "hostname": row.try_get::<Option<String>, _>("hostname")?,
        "queue": row.try_get::<Option<String>, _>("queue")?,
        "pool": row.try_get::<String, _>("pool")?,
        "pool_slots": row.try_get::<Option<i32>, _>("pool_slots")?,
        "priority_weight": row.try_get::<Option<i32>, _>("priority_weight")?,
        "dag_version_id": row.try_get::<Option<String>, _>("dag_version_id")?,
    });
    // `prepare_task_log_contexts` (`task_log_address.py:257-262`): a run without a logical date
    // renders its `run_after` as `ts`, and a null interval bound renders empty.
    let timestamp = |column: &str| -> Result<String, sqlx::Error> {
        let value = row.try_get::<Option<DateTime<Utc>>, _>(column)?;
        Ok(value
            .map(airflow_dags::dags_write::python_isoformat)
            .unwrap_or_default())
    };
    let logical_date = match row.try_get::<Option<DateTime<Utc>>, _>("logical_date")? {
        Some(value) => airflow_dags::dags_write::python_isoformat(value),
        None => timestamp("run_after")?,
    };
    let context = airflow_dags::log_template::Context {
        ti: &ti,
        dag_id: &dag_id,
        task_id: &task_id,
        run_id: &run_id,
        try_number,
        map_index,
        logical_date,
        data_interval_start: timestamp("data_interval_start")?,
        data_interval_end: timestamp("data_interval_end")?,
        // shortcut: loop-region position is not resolved here; upgrade with the shared
        // task-coordinate address when the scheduler has the region rows.
        log_position: "",
    };
    Ok(
        match airflow_dags::log_template::render(&template, &context) {
            Ok(path) if !path.is_empty() => path,
            Ok(_) => built_in(),
            Err(err) => {
                warn_unrenderable_template(&template, &err);
                built_in()
            }
        },
    )
}

/// One warning per distinct template, not one per task.
fn warn_unrenderable_template(template: &str, err: &str) {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let mut warned = WARNED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if warned.insert(template.to_string()) {
        eprintln!(
            "airflow-scheduler: cannot render [logging] log_filename_template {template:?}: \
             {err}; using the built-in task log path"
        );
    }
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
    /// A configuration value the scheduler cannot run with.
    Config(String),
}

impl std::fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchedulerError::Database(err) => write!(f, "database: {err}"),
            SchedulerError::DagData(err) => write!(f, "{err}"),
            SchedulerError::Workload(err) => write!(f, "workload token: {err}"),
            SchedulerError::Publish(err) => write!(f, "publish: {err}"),
            SchedulerError::ExecutorConfig(message) => write!(f, "executor config: {message}"),
            SchedulerError::Config(message) => write!(f, "{message}"),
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
    pub redis_url: Option<String>,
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
    pub fn from_config() -> Result<Self, String> {
        let number = |section: &str, key: &str, fallback: f64| {
            airflow_config::get(section, key)
                .and_then(|value| value.trim().parse::<f64>().ok())
                .filter(|value| *value > 0.0)
                .unwrap_or(fallback)
        };
        // Limits where 0 is meaningful: `[scheduler] max_tis_per_query = 0` means the free
        // slots (`SJR:1347-1352`), and `core.parallelism` is validated at start. A value that
        // is set but not an integer is refused: silently using the default hides it.
        let count = |section: &str, key: &str, fallback: i64| -> Result<i64, String> {
            match airflow_config::get(section, key) {
                None => Ok(fallback),
                Some(value) => value
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| format!("[{section}] {key} is not an integer: {value:?}")),
            }
        };
        Ok(SchedulerConfig {
            num_runs: airflow_config::get("scheduler", "num_runs")
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(-1),
            only_idle: airflow_config::get("scheduler", "only_idle")
                .and_then(|value| airflow_config::parse_bool(&value))
                .unwrap_or(false),
            redis_url: if airflow_config::executor::executor_names()
                .map(|names| {
                    names.iter().any(|name| {
                        name.module_path == airflow_config::executor::CELERY_EXECUTOR_PATH
                    })
                })
                .unwrap_or(false)
            {
                Some(airflow_config::celery_broker_url(
                    "RUST_SCHEDULER_REDIS_URL",
                    "redis://localhost:16379/0",
                )?)
            } else {
                None
            },
            heartbeat_secs: number("scheduler", "scheduler_heartbeat_sec", 5.0),
            idle_sleep_secs: number("scheduler", "scheduler_idle_sleep_time", 1.0),
            parallel_slots: count("core", "parallelism", 32)?,
            max_dagruns_per_loop: number("scheduler", "max_dagruns_to_create_per_loop", 10.0)
                as i64,
            max_dagruns_per_loop_to_schedule: number(
                "scheduler",
                "max_dagruns_per_loop_to_schedule",
                20.0,
            ) as i64,
            max_tis_per_query: count("scheduler", "max_tis_per_query", 16)?,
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
        })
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
    /// This scheduler's attempts that were with Celery at the end of the previous pass.
    live_attempts: std::sync::Mutex<HashSet<String>>,
    /// Due Dags whose timetable is not ported, left out of the selection until the given instant.
    not_ported: std::sync::Mutex<HashMap<String, std::time::Instant>>,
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
    run_failures: std::sync::Mutex<HashMap<String, (u32, std::time::Instant, bool)>>,
    /// The parsed `[core] executor` list, validated at start.
    executors: Vec<ExecutorName>,
    /// LocalExecutor supervisor process, when configured.
    local_executor: Option<crate::local_executor::LocalExecutorSupervisor>,
    /// The executor callbacks this scheduler runs.
    pub(crate) callbacks: crate::deadlines::RunningCallbacks,
    /// Pool warnings already printed, so a pool that can never run is reported when its line
    /// changes instead of once per pass.
    pub(crate) warned_pool_lines: std::sync::Mutex<HashSet<String>>,
    /// When the pool warning summary last ran: it reads every scheduled row.
    last_pool_warning: std::sync::Mutex<Option<std::time::Instant>>,
}

/// `BaseExecutor.__init__` (`base_executor.py:346-347`): a scheduler with no slot must refuse to
/// start instead of running and queueing nothing for ever.
fn validate_parallelism(parallel_slots: i64) -> Result<(), SchedulerError> {
    if parallel_slots <= 0 {
        return Err(SchedulerError::Config(
            "parallelism is set to 0 or lower".to_string(),
        ));
    }
    Ok(())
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
               trigger_id = null, updated_at = now()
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
    executor: impl sqlx::PgExecutor<'_>,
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
    .execute(executor)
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
        // 3.4.1 logs the run and moves on: the Dag is skipped for the rest of the pass only.
        Err(airflow_dags::CreateTaskInstancesError::Hook(message)) => {
            return Err(SchedulerError::DagData(DagDataError {
                dag_id: run.dag_id.to_string(),
                version: Some(run.dag_version_id.to_string()),
                reason: message,
            }));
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

/// Where the slot after a created run comes from: a built-in timetable computes it here, the
/// timetable child has already answered it for a plugin one.
enum SlotSource {
    Builtin(Box<airflow_timetable::Timetable>),
    Plugin(Option<RunInfo>),
}

/// The run id of the pending slot (none when a run already holds it), the run to create for it
/// (`next_run_info_from_dag_model`) and the slot after it, from the plugin timetable.
async fn plugin_slot(
    timetable: &Value,
    serialized: &Value,
    row: &crate::assets::DueDag,
    existing_run_after: Option<DateTime<Utc>>,
) -> Result<(Option<String>, RunInfo, Option<RunInfo>), String> {
    let command = timetable_child::command().ok_or("timetable not ported")?;
    let restriction = airflow_timetable::dag_time_restriction(serialized)?;
    let request = json!({
        "mode": "scheduled_run",
        "timetable": timetable,
        "slot": {
            "next_dagrun": row.next_dagrun,
            "data_interval_start": row.next_dagrun_data_interval_start,
            "data_interval_end": row.next_dagrun_data_interval_end,
            "create_after": row.next_dagrun_create_after,
            "partition_key": row.next_dagrun_partition_key,
            "partition_date": row.next_dagrun_partition_date,
        },
        "existing_run_after": existing_run_after,
        "restriction": {
            "earliest": restriction.earliest,
            "latest": restriction.latest,
            "catchup": restriction.catchup,
        },
    });
    let answer = timetable_child::serve(&command, &request).await?;
    let run_id = answer["run_id"].as_str().map(str::to_owned);
    let run = child_run_info(&answer["run"])?.ok_or("timetable child returned no run")?;
    Ok((run_id, run, child_run_info(&answer["next"])?))
}

fn child_run_info(value: &Value) -> Result<Option<RunInfo>, String> {
    if value.is_null() {
        return Ok(None);
    }
    let date = |key: &str| {
        value[key]
            .as_str()
            .map(|text| airflow_timetable::parse_datetime(text, key))
            .transpose()
    };
    Ok(Some(RunInfo {
        logical_date: date("logical_date")?,
        data_interval_start: date("data_interval_start")?,
        data_interval_end: date("data_interval_end")?,
        run_after: date("run_after")?.ok_or("timetable child returned no run_after")?,
        partition_key: value["partition_key"].as_str().map(str::to_owned),
        partition_date: date("partition_date")?,
    }))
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

/// The attempt and everything its callback request carries, locked for the caller's write.
async fn lock_attempt(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: &str,
    heartbeat_timeout: Option<f64>,
) -> Result<Option<sqlx::postgres::PgRow>, sqlx::Error> {
    sqlx::query(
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
               d.relative_fileloc, d.bundle_name, d.fail_fast, dr.created_dag_version_id,
               dr.logical_date, dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.start_date, dr.end_date, dr.clear_number, dr.run_type, dr.state,
               dr.bundle_version, dr.created_dag_version_id::text as created_version, dr.conf, dr.triggering_user_name, dr.partition_key,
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
    .fetch_optional(&mut **tx)
    .await
}

/// Queues the dag-processor `TaskCallbackRequest` of a row read by [`lock_attempt`].
async fn queue_task_callback(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &sqlx::postgres::PgRow,
    msg: &str,
    callback_type: Option<&str>,
) -> Result<(), sqlx::Error> {
    let dag_id: String = row.get("dag_id");
    let run_id: String = row.get("run_id");
    let context_from_server = json!({
        "dag_run": run_json(row, &dag_id, &run_id),
        "max_tries": row.get::<i32, _>("max_tries"),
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
        "ti": ti_json(row),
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
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `task.has_on_failure_callback` in the Dag of the run (`get_dag_for_run`). A Dag that cannot be
/// read is logged and has no callback, as in the reference.
async fn has_failure_callback(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &sqlx::postgres::PgRow,
) -> Result<bool, sqlx::Error> {
    let dag_id: String = row.get("dag_id");
    let created: Option<String> = row.get("created_version");
    let version = match created.filter(|_| row.get::<Option<String>, _>("bundle_version").is_some())
    {
        Some(version) => Some(version),
        None => latest_dag_version(&mut **tx, &dag_id)
            .await?
            .map(|(version, _)| version),
    };
    let Some(version) = version else {
        return Ok(false);
    };
    let document = match dag_document(&mut **tx, &dag_id, &version).await {
        Ok(document) => document,
        Err(SchedulerError::Database(error)) => return Err(error),
        Err(error) => {
            eprintln!("airflow-scheduler: failure callback not run: {error}");
            return Ok(false);
        }
    };
    let task_id: String = row.get("task_id");
    let task = document.as_ref().and_then(|document| {
        document["dag"]["tasks"]
            .as_array()?
            .iter()
            .find(|task| task["__var"]["task_id"] == task_id.as_str())
    });
    // A mapped operator keeps the flag in its `partial_kwargs`.
    Ok(task.is_some_and(|task| {
        let var = &task["__var"];
        var["has_on_failure_callback"] == true
            || var["partial_kwargs"]["has_on_failure_callback"] == true
    }))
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
    // A `fail_fast` failure also writes the run's other tasks: lock the DagRun row first, the
    // order the Execution API and clear use. A Dag without `fail_fast` locks nothing.
    sqlx::query(
        r#"
        select dr.id from dag_run dr
         where exists (
             select 1 from task_instance ti
              join dag d on d.dag_id = ti.dag_id
              where ti.id = $1::uuid and ti.dag_id = dr.dag_id and ti.run_id = dr.run_id
                and d.fail_fast)
         for update of dr
        "#,
    )
    .bind(id)
    .fetch_all(&mut *tx)
    .await?;
    let row = lock_attempt(&mut tx, id, heartbeat_timeout).await?;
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
        if row.get::<bool, _>("fail_fast") {
            airflow_execution::port::stop_remaining_tasks(&mut tx, &row).await?;
        }
    }
    // `TaskCallbackRequest` (`SJR:4120-4170`): the killed task's callback is queued for the
    // dag-processor while `handle_failure` moves the TI out of its state.
    let callback_type = if try_number <= max_tries {
        "up_for_retry"
    } else {
        "failed"
    };
    queue_task_callback(&mut tx, &row, msg, Some(callback_type)).await?;
    // Only the purge passes a timeout; its own event comes first (`SJR:4103-4113`).
    if heartbeat_timeout.is_some() {
        insert_event_for(&mut *tx, id, "heartbeat timeout", msg).await?;
    }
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
    const SUPPORTED: &str = "CeleryExecutor, LocalExecutor";
    let has_local = executors
        .iter()
        .any(|executor| executor.module_path == LOCAL_EXECUTOR_PATH);
    if has_local && executors.len() > 1 {
        return Err(SchedulerError::Config(
            "mixed executors are not supported yet; configure either LocalExecutor or CeleryExecutor".into(),
        ));
    }
    for executor in executors {
        if let Some(team) = executor.team_label() {
            return Err(SchedulerError::Config(format!(
                "executor {} for team '{team}' is not available yet; supported executors: {SUPPORTED} (global only)",
                executor.display_name()
            )));
        }
        match executor.module_path.as_str() {
            CELERY_EXECUTOR_PATH | LOCAL_EXECUTOR_PATH => {}
            path => {
                return Err(SchedulerError::Config(format!(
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
    #[cfg(test)]
    pub(crate) fn for_test(pool: &'static PgPool) -> Self {
        Self {
            pool,
            job_id: 0,
            config: SchedulerConfig {
                redis_url: None,
                heartbeat_secs: 5.0,
                idle_sleep_secs: 1.0,
                parallel_slots: 32,
                max_dagruns_per_loop: 10,
                max_dagruns_per_loop_to_schedule: 20,
                max_tis_per_query: 16,
                orphaned_check_interval_secs: 300.0,
                task_queued_timeout_secs: 600.0,
                stuck_retries: 3,
                num_runs: -1,
                only_idle: false,
                max_consecutive_failed_dag_runs: 0,
            },
            last_adoption: std::sync::Mutex::new(None),
            last_drain: std::sync::Mutex::new(None),
            last_heartbeat_check: std::sync::Mutex::new(None),
            last_orphanage: std::sync::Mutex::new(None),
            last_executor_events: std::sync::Mutex::new(None),
            executor_events_down: std::sync::Mutex::new(None),
            live_attempts: Default::default(),
            not_ported: Default::default(),
            result_source: crate::executor_events::ResultSource::Unsupported,
            warned_asset_timetables: std::sync::Mutex::new(HashSet::new()),
            partition_unreachable_seen: std::sync::Mutex::new(HashSet::new()),
            dag_cache: std::sync::Mutex::new(crate::dag_cache::DagCache::new(16)),
            run_failures: std::sync::Mutex::new(HashMap::new()),
            local_executor: None,
            callbacks: Default::default(),
            executors: Vec::new(),
            warned_pool_lines: std::sync::Mutex::new(HashSet::new()),
            last_pool_warning: std::sync::Mutex::new(None),
        }
    }

    pub async fn start(config: SchedulerConfig) -> Result<Self, SchedulerError> {
        validate_parallelism(config.parallel_slots)?;
        let executors = airflow_config::executor::executor_names()
            .map_err(|err| SchedulerError::Config(err.to_string()))?;
        validate_executors(&executors)?;
        let default_executor = default_executor(&executors);
        let local_executor = if default_executor.module_path == LOCAL_EXECUTOR_PATH {
            Some(crate::local_executor::LocalExecutorSupervisor::start(
                config.parallel_slots,
            )?)
        } else {
            None
        };
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| SchedulerError::Database(sqlx::Error::PoolClosed))?;
        let (mut result_source, result_line) = crate::executor_events::ResultSource::from_config();
        if local_executor.is_some() {
            result_source = crate::executor_events::ResultSource::Unsupported;
        }
        println!("{result_line}");
        println!(
            "airflow-scheduler: using executor {}",
            default_executor.display_name()
        );
        let hostname = airflow_config::hostname::get_hostname().map_err(SchedulerError::Config)?;
        let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
        let executor = default_executor.class_name().to_string();
        // `adopt_or_reset_orphaned_tasks` step 1: only a stale scheduler row is failed; a live one
        // keeps running (this process can coexist with another scheduler).
        let stale_after = airflow_config::get("scheduler", "scheduler_health_check_threshold")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .unwrap_or(30.0);
        sqlx::query(
            "update job set state = 'failed' where job_type = 'SchedulerJob' and state = 'running' and latest_heartbeat < now() - make_interval(secs => $1)",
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
            live_attempts: Default::default(),
            not_ported: Default::default(),
            result_source,
            warned_asset_timetables: std::sync::Mutex::new(HashSet::new()),
            partition_unreachable_seen: std::sync::Mutex::new(HashSet::new()),
            dag_cache: std::sync::Mutex::new(crate::dag_cache::DagCache::new(
                crate::dag_cache::DagCache::configured_capacity()?,
            )),
            run_failures: std::sync::Mutex::new(HashMap::new()),
            executors,
            local_executor,
            callbacks: Default::default(),
            warned_pool_lines: std::sync::Mutex::new(HashSet::new()),
            last_pool_warning: std::sync::Mutex::new(None),
        };
        let _ = scheduler.adopt_or_reset_orphaned_tasks().await?;
        Ok(scheduler)
    }

    /// `Job.complete_execution`: a finite or signalled loop leaves a finished job row, not a stale heartbeat.
    pub async fn complete(&self) -> Result<(), SchedulerError> {
        if let Some(executor) = &self.local_executor {
            executor.end(self.pool, self.job_id).await;
        }
        // As `LocalExecutor.end`: the running callbacks finish. A second signal drops this
        // future, and the set with them.
        let mut callbacks = std::mem::take(
            &mut *self
                .callbacks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        while callbacks.join_next().await.is_some() {}
        self.finish_job().await
    }

    /// A second stop signal: `LocalExecutor.terminate`, without waiting for the tasks.
    pub async fn terminate(&self) -> Result<(), SchedulerError> {
        if let Some(executor) = &self.local_executor {
            executor.kill();
        }
        self.finish_job().await
    }

    /// `parallelism` minus the slots tasks and callbacks already hold.
    async fn enqueue_executor_callbacks(&self) -> Result<usize, SchedulerError> {
        let mut conn = self.pool.acquire().await?;
        let occupied = queueing::occupied_slots(&mut conn, self.job_id).await?;
        drop(conn);
        let free_slots =
            self.config.parallel_slots - occupied - crate::deadlines::running(&self.callbacks);
        Ok(
            crate::deadlines::process_executor_callbacks(self.pool, &self.callbacks, free_slots)
                .await?,
        )
    }

    async fn finish_job(&self) -> Result<(), SchedulerError> {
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
        // `perform_heartbeat`: a failed heartbeat is logged and the loop goes on.
        if let Err(err) = self.heartbeat().await {
            eprintln!("airflow-scheduler: heartbeat failed: {err}");
        }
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
            actions += with_db_retries(async || self.adopt_or_reset_orphaned_tasks().await).await?;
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
        actions += with_db_retries(async || self.create_scheduled_runs(&mut skipped).await).await?;
        actions += with_db_retries(async || self.check_trigger_timeouts().await).await?;
        actions += with_db_retries(async || self.check_awaiting_input_timeouts().await).await?;
        let (finished_events, handed_back) = if let Some(executor) = &self.local_executor {
            executor.ensure_running()?;
            let results = executor.sync(self.pool, self.job_id).await?;
            if executor.is_fatal() {
                return Err(SchedulerError::Config(
                    "local executor supervisor is not available".into(),
                ));
            }
            results
        } else {
            let events = self.process_executor_events().await?;
            actions += events;
            (events, 0)
        };
        actions += self.check_stuck_queued().await?;
        actions += self.start_queued_runs().await?;

        if let Err(err) = self.reconcile_dag_cache().await {
            eprintln!("airflow-scheduler: dag cache reconcile: {err}");
        }
        // A run that finished or was deleted elsewhere never clears its own backoff.
        self.run_failures
            .lock()
            .expect("run failures")
            .retain(|_, (_, until, _)| {
                *until + std::time::Duration::from_secs(60) > std::time::Instant::now()
            });
        let runs = self.running_runs().await?;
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
        actions += self.enqueue_executor_callbacks().await?;
        actions += self.mark_backfills_complete().await?;
        let (queued_tis, unsent) = self.queue_scheduled().await?;
        actions += queued_tis;
        // Looked at after queueing, so a task queued by this pass is seen when it leaves.
        let finished_events = if self.local_executor.is_none() {
            // Not a sum: a task repaired from its executor event has also left the live set.
            finished_events.max(self.finished_since_last_pass().await)
        } else {
            finished_events
        };
        Ok(RunActions {
            actions,
            queued_tis,
            finished_events,
            handed_back: handed_back + unsent,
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

    /// The reference's executor event count includes successes: a Celery task ends whenever its
    /// attempt leaves the executor's states.
    async fn finished_since_last_pass(&self) -> usize {
        let live = crate::executor_events::live_attempts(self.pool, self.job_id).await;
        let mut last = self
            .live_attempts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        count_finished(&mut last, live)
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
        // One statement, so a Dag is never paused without its `drain_completed` row.
        let drained = sqlx::query(
            r#"
            with drained as (
                update dag d
                   set is_paused = true, is_draining = false
                 where d.is_draining
                   and not exists (
                     select 1 from dag_run dr
                      where dr.dag_id = d.dag_id and dr.state in ('queued', 'running')
                   )
                returning d.dag_id
            )
            insert into log (dttm, event, dag_id, owner, owner_display_name)
            select now(), 'drain_completed', dag_id, 'scheduler', 'Scheduler' from drained
            "#,
        )
        .execute(self.pool)
        .await?
        .rows_affected();
        Ok(drained as usize)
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
        // 3.4.1 runs every timetable, so it advances these Dags. Here they stay due and, being
        // the oldest, would fill the batch on every pass.
        // shortcut: retried after 60 s; over 60 x the batch size of them can still starve others.
        let excluded: Vec<String> = self
            .not_ported
            .lock()
            .map(|mut dags| {
                dags.retain(|_, until| *until > std::time::Instant::now());
                dags.keys().cloned().collect()
            })
            .unwrap_or_default();
        let due = crate::assets::select_due_dags(tx, &triggered_ids, &gated_ids, &excluded, limit)
            .await?;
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
        let timetable_value = serialized.get("timetable").unwrap_or(&Value::Null);
        // A plugin timetable is user code: the timetable child answers for it.
        let builtin = match airflow_timetable::from_serialized(timetable_value) {
            Ok(timetable) => Some(timetable),
            Err(TimetableError::Unsupported(_)) if timetable_child::command().is_some() => None,
            Err(_) => {
                println!("airflow-scheduler: skipping {dag_id}: timetable not ported");
                self.back_off(dag_id);
                return Ok(0);
            }
        };
        if builtin.as_ref().is_some_and(|t| !t.generates_runs()) {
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

        // A built-in timetable creates the run from the Dag row; a plugin one answers it.
        let mut created = RunInfo {
            logical_date,
            data_interval_start: interval_start,
            data_interval_end: interval_end,
            run_after,
            partition_key: row.next_dagrun_partition_key.clone(),
            partition_date: row.next_dagrun_partition_date,
        };
        let (timetable, run_id) = match builtin {
            Some(timetable) => {
                let run_id = scheduled_run_id(
                    &timetable,
                    run_after,
                    row.next_dagrun_partition_key.as_deref(),
                );
                (SlotSource::Builtin(Box::new(timetable)), run_id)
            }
            None => {
                let existing_run_after: Option<DateTime<Utc>> = sqlx::query_scalar(
                    "select run_after from dag_run where dag_id = $1 and logical_date = $2",
                )
                .bind(dag_id)
                .bind(row.next_dagrun)
                .fetch_optional(&mut **tx)
                .await?;
                match plugin_slot(timetable_value, &serialized, row, existing_run_after).await {
                    Ok((run_id, run, next)) => {
                        created = run;
                        (SlotSource::Plugin(next), run_id.unwrap_or_default())
                    }
                    Err(err) => {
                        eprintln!("airflow-scheduler: skipping {dag_id}: {err}");
                        self.back_off(dag_id);
                        return Ok(0);
                    }
                }
            }
        };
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
                logical_date: created.logical_date,
                data_interval: created.data_interval_start.zip(created.data_interval_end),
                run_after: created.run_after,
                run_type: "scheduled",
                triggered_by: "TIMETABLE",
                bundle_version: bundle_version.as_deref(),
                dag_version_id: &version,
                partition_key: created.partition_key.as_deref(),
                partition_date: created.partition_date,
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

    /// Leave the Dag out of the next selections for a while: it stays due.
    fn back_off(&self, dag_id: &str) {
        if let Ok(mut dags) = self.not_ported.lock() {
            let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
            dags.insert(dag_id.to_string(), until);
        }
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
        timetable: &SlotSource,
        previous: RunInfo,
    ) -> Result<(), SchedulerError> {
        let next = match timetable {
            SlotSource::Plugin(next) => next.clone(),
            SlotSource::Builtin(timetable) => {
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
                match timetable.next_dagrun_info(Some(&previous), Utc::now(), &restriction) {
                    Ok(next) => next,
                    Err(err) => {
                        // An invalid schedule value is one Dag's problem: keep its slot and retry next
                        // pass instead of ending every Dag's scheduling.
                        let err = dag_data_error(dag_id, version, err.to_string());
                        eprintln!("airflow-scheduler: skipping {err}");
                        return Ok(());
                    }
                }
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
            "update job set state = 'failed' where job_type = 'SchedulerJob' and state = 'running' and latest_heartbeat < now() - make_interval(secs => $1)",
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
            // Only Celery can adopt: `LocalExecutor` keeps `try_adopt_task_instances`, which
            // hands every attempt back to be reset.
            let can_adopt = self.local_executor.is_none()
                && row
                    .try_get::<Option<String>, _>("external_executor_id")?
                    .is_some();
            if can_adopt {
                sqlx::query(
                    "update task_instance set queued_by_job_id = $2, last_heartbeat_at = coalesce(last_heartbeat_at, now()), updated_at = now() where id = $1::uuid",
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
            select ti.id::text as id, ti.external_executor_id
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
            if let Some(external_id) = row.get::<Option<String>, _>("external_executor_id") {
                self.revoke_task(&external_id).await;
            }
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

    /// `executor.revoke_task` (`SJR:3505`), before the attempt is requeued or failed. As in the
    /// reference a broker error is logged and the handling goes on.
    async fn revoke_task(&self, external_id: &str) {
        if let Some(executor) = &self.local_executor {
            executor.revoke(external_id);
        } else if let Some(url) = self.config.redis_url.as_deref()
            && let Err(err) = airflow_executor::revoke(url, external_id).await
        {
            eprintln!("airflow-scheduler: cannot revoke {external_id}: {err}");
        }
    }

    /// One queued attempt that will not run: requeue it `stuck_retries` times, then fail it and
    /// queue its `on_failure_callback` (`SJR:3525-3603`).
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
            // The log row is the retry counter: it commits with the requeue or not at all.
            let mut tx = self.pool.begin().await?;
            let updated = sqlx::query(
                "update task_instance set state = 'scheduled', queued_dttm = null, queued_by_job_id = null, scheduled_dttm = now(), updated_at = now() where id = $1::uuid and state = 'queued' and working_set",
            )
            .bind(id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if updated == 1 {
                insert_event_for(&mut *tx, id, "stuck in queued reschedule", reschedule_extra)
                    .await?;
            }
            tx.commit().await?;
        } else {
            let mut tx = self.pool.begin().await?;
            let attempt = lock_attempt(&mut tx, id, None).await?;
            let updated = sqlx::query(
                r#"
                update task_instance
                   set state = 'failed', end_date = now(),
                       duration = case when start_date is not null
                                       then extract(epoch from (now() - start_date))
                                       else duration end,
                       updated_at = now()
                 where id = $1::uuid and state = 'queued' and working_set
                "#,
            )
            .bind(id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if updated == 1
                && let Some(row) = attempt
                && has_failure_callback(&mut tx, &row).await?
            {
                queue_task_callback(&mut tx, &row, failed_extra, None).await?;
            }
            if updated == 1 {
                insert_event_for(&mut *tx, id, "stuck in queued tries exceeded", failed_extra)
                    .await?;
            }
            tx.commit().await?;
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
                   trigger_id = null, updated_at = now()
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
        // One transaction, like the reference: the task rows stay locked until they are resumed.
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            r#"
            select ti.id::text as id, ti.next_kwargs
              from task_instance ti
             where ti.state = 'awaiting_input' and ti.trigger_timeout < now()
             order by ti.id
             limit 100
               for update of ti skip locked
            "#,
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut resolved = 0;
        for row in &rows {
            let id: String = row.try_get("id")?;
            let mut next_kwargs: Value = row
                .try_get::<Option<Value>, _>("next_kwargs")?
                .unwrap_or_else(|| json!({}));
            // Locked too, after the task like the API: an answer still being written is waited
            // for and then read, not overwritten with the defaults.
            let detail = sqlx::query(
                "select chosen_options, params_input, params, responded_at, responded_by, defaults \
                   from hitl_detail where ti_id = $1::uuid for update",
            )
            .bind(&id)
            .fetch_optional(&mut *tx)
            .await?;
            let responded_at = match &detail {
                Some(row) => row.try_get::<Option<DateTime<Utc>>, _>("responded_at")?,
                None => None,
            };
            let defaults = match &detail {
                Some(row) => row.try_get::<Option<Value>, _>("defaults")?,
                None => None,
            };
            let event = if let (Some(row), Some(responded_at)) = (&detail, responded_at) {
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
            } else if let (Some(row), Some(defaults)) = (&detail, defaults) {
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
                .execute(&mut *tx)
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
                       scheduled_dttm = now(), updated_at = now()
                 where id = $1::uuid
                "#,
            )
            .bind(&id)
            .bind(&next_kwargs)
            .execute(&mut *tx)
            .await?;
            resolved += 1;
        }
        tx.commit().await?;
        Ok(resolved)
    }

    /// `_start_queued_dagruns`: running = due, unpaused, under `max_active_runs`.
    /// `_start_queued_dagruns` (`SJR:3179-3273`): the candidate runs are filtered/reordered by
    /// `get_queued_dag_runs_to_set_running` and then started one by one, so the per-backfill
    /// `max_active_runs` and the Dag's own limit are re-checked against the runs already started in
    /// this pass. A paused backfill starts nothing.
    async fn start_queued_runs(&self) -> Result<usize, SchedulerError> {
        // The limits are counted and then applied, so one scheduler at a time does it; the others
        // skip to their next pass. The lock is released with `section`, on every return path. All of
        // it runs on that one connection, so a pool of one is enough, and the starts of a pass
        // commit together, as the reference's do.
        let mut section = self.pool.begin().await?;
        let locked: bool = sqlx::query_scalar("select pg_try_advisory_xact_lock($1)")
            .bind(START_RUNS_LOCK)
            .fetch_one(&mut *section)
            .await?;
        if !locked {
            return Ok(0);
        }
        let running = sqlx::query(
            r#"
            select dag_id, backfill_id, count(*) as running
              from dag_run where state = 'running'
             group by dag_id, backfill_id
            "#,
        )
        .fetch_all(&mut *section)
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
        .fetch_all(&mut *section)
        .await?;
        let mut started: Vec<i32> = Vec::new();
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
            .execute(&mut *section)
            .await?
            .rows_affected();
            if updated > 0 {
                *current += 1;
                started.push(row.get("id"));
            }
        }
        section.commit().await?;
        // After the commit: a slow listener must not hold START_RUNS_LOCK.
        for id in &started {
            airflow_db::listeners::scheduler_dag_run(*id, "running", "started").await;
        }
        Ok(started.len())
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

    pub fn idle_sleep_secs(&self) -> f64 {
        self.config.idle_sleep_secs
    }

    pub fn heartbeat_secs(&self) -> f64 {
        self.config.heartbeat_secs
    }
}

/// Each attempt is counted once, when it drops out of the live set. The count only decides whether
/// to sleep, so a failed read is logged and keeps the previous set for the next pass.
fn count_finished(last: &mut HashSet<String>, live: Result<HashSet<String>, sqlx::Error>) -> usize {
    match live {
        Ok(live) => {
            let finished = last.difference(&live).count();
            *last = live;
            finished
        }
        Err(err) => {
            eprintln!("airflow-scheduler: cannot read the tasks in flight: {err}");
            0
        }
    }
}

/// `[celery] operation_timeout` bounds one publish and `task_publish_max_retries` retries it
/// (`celery_executor_utils.py:98,489-492`; `celery_executor.py:159,211-225`), so a broker hiccup
/// does not abort the scheduler loop.
async fn publish_with_retries(
    publisher: &mut Publisher<'_>,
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
        match tokio::time::timeout(timeout, publisher.publish(queue, frame)).await {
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

/// One loop pass: total row writes, the task instances queued by the critical section, the
/// executor events processed, and the queued ones the executor gave back to `scheduled`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunActions {
    pub actions: usize,
    pub queued_tis: usize,
    pub finished_events: usize,
    pub handed_back: usize,
}

impl RunActions {
    /// `_run_scheduler_loop`: nothing queued and no executor event.
    fn idle(&self) -> bool {
        self.queued_tis == 0 && self.finished_events == 0
    }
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

/// `run_with_db_retries` (`utils/retries.py`), for the steps 3.4.1 wraps in it: a database error
/// is tried again, `[database] max_db_retries` attempts in all, before it ends the scheduler.
/// The step must be safe to run again.
async fn with_db_retries<T>(
    mut step: impl AsyncFnMut() -> Result<T, SchedulerError>,
) -> Result<T, SchedulerError> {
    let attempts = airflow_config::get("database", "max_db_retries")
        .and_then(|value| value.trim().parse::<u32>().ok())
        .unwrap_or(3);
    let mut attempt = 1;
    loop {
        match step().await {
            Err(SchedulerError::Database(err)) if attempt < attempts => {
                eprintln!("airflow-scheduler: database: {err}; retrying ({attempt}/{attempts})");
                tokio::time::sleep(std::time::Duration::from_millis(500) * attempt).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

/// Run passes until the limit is reached. `num_runs <= 0` means unlimited; with `only_idle` only
/// idle passes count toward the limit.
/// `stop` resolves on a stop signal: the pass in hand is finished first, so a queued batch is not
/// left unpublished, and a second signal drops it.
pub async fn run_loop(
    scheduler: &Scheduler,
    num_runs: i64,
    only_idle: bool,
    stop: impl AsyncFnMut(),
) -> Result<(), SchedulerError> {
    let idle_sleep = std::time::Duration::from_secs_f64(scheduler.idle_sleep_secs());
    drive(
        num_runs,
        only_idle,
        idle_sleep,
        || scheduler.run_once(),
        stop,
    )
    .await
}

/// As 3.4.1, sleep only after an idle pass. A pass with handed-back tasks sleeps too: the next
/// one would queue them again at once, and spin for as long as the executor refuses them.
async fn drive(
    num_runs: i64,
    only_idle: bool,
    idle_sleep: std::time::Duration,
    mut pass: impl AsyncFnMut() -> Result<RunActions, SchedulerError>,
    mut stop: impl AsyncFnMut(),
) -> Result<(), SchedulerError> {
    let mut counter = RunCounter::default();
    loop {
        let mut running = std::pin::pin!(pass());
        let done = tokio::select! {
            done = &mut running => done?,
            () = stop() => {
                tokio::select! {
                    done = &mut running => { done?; }
                    () = stop() => {}
                }
                return Ok(());
            }
        };
        counter.record(done.idle());
        if counter.should_stop(num_runs, only_idle) {
            return Ok(());
        }
        let sleep = done.idle() || done.handed_back > 0;
        // Also between busy passes: a signal that arrived meanwhile must not start another one.
        tokio::select! {
            biased;
            () = stop() => return Ok(()),
            () = async {
                if sleep {
                    tokio::time::sleep(idle_sleep).await;
                }
            } => {}
        }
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
    use airflow_dags::task_settings::DagTasks;

    fn config(num_runs: i64, only_idle: bool) -> SchedulerConfig {
        SchedulerConfig {
            redis_url: None,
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
        let mut publisher = Publisher::new("redis://127.0.0.1:1/0");
        let result = publish_with_retries(&mut publisher, "default", &json!({}), 3).await;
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
        let mut config = SchedulerConfig::from_config().expect("config");
        config.redis_url = None;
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

    /// `try_adopt_task_instances`: Celery keeps its attempt, `LocalExecutor` hands it back.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    #[allow(unsafe_code)]
    async fn only_celery_adopts_an_orphaned_attempt() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
        unsafe {
            std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
            std::env::set_var("AIRFLOW__CORE__EXECUTOR", "CeleryExecutor");
        }
        let mut config = SchedulerConfig::from_config().expect("config");
        config.redis_url = None;
        let mut scheduler = Scheduler::start(config).await.expect("scheduler start");
        let pool = scheduler.pool;
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                             partition_mapper_info, max_active_tasks,
                             max_consecutive_failed_dag_runs, has_task_concurrency_limits)
            values ('orphan', false, false, 'dags-folder', '/opt/airflow/dags/orphan.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
            values (nextval('dag_run_id_seq'), 'orphan', 'r', 'manual', now(), 'running', now());
            insert into job (id, job_type, state, latest_heartbeat)
            values (1000000, 'SchedulerJob', 'failed', now());
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, state, working_set, queued_by_job_id,
                                       external_executor_id)
            values ('00000000-0000-4000-8000-0000000000bb'::uuid, 't', 'orphan', 'r', 1, 0,
                    'default_pool', 1, 'default', 'queued', true, 1000000, 'ext');
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");
        let owner = "select queued_by_job_id, state from task_instance where working_set";

        scheduler
            .adopt_or_reset_orphaned_tasks()
            .await
            .expect("adopt");
        let row: (Option<i32>, Option<String>) =
            sqlx::query_as(owner).fetch_one(pool).await.expect("row");
        assert_eq!(row, (Some(scheduler.job_id), Some("queued".to_string())));

        scheduler.local_executor = Some(crate::local_executor::LocalExecutorSupervisor::idle());
        sqlx::query("update task_instance set queued_by_job_id = 1000000")
            .execute(pool)
            .await
            .expect("orphan again");
        scheduler
            .adopt_or_reset_orphaned_tasks()
            .await
            .expect("reset");
        let row: (Option<i32>, Option<String>) =
            sqlx::query_as(owner).fetch_one(pool).await.expect("row");
        assert_eq!(row.1, None, "reset to a fresh attempt");
    }

    #[test]
    fn a_scheduler_with_no_parallelism_refuses_to_start() {
        assert!(super::validate_parallelism(1).is_ok());
        for slots in [0, -1] {
            let err = super::validate_parallelism(slots).unwrap_err();
            assert_eq!(err.to_string(), "parallelism is set to 0 or lower");
        }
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
    fn a_failed_in_flight_read_keeps_the_previous_set() {
        let mut last = HashSet::from(["a".to_string()]);
        assert_eq!(count_finished(&mut last, Err(sqlx::Error::PoolTimedOut)), 0);
        assert_eq!(count_finished(&mut last, Ok(HashSet::new())), 1);
        assert_eq!(count_finished(&mut last, Ok(HashSet::new())), 0);
    }

    #[tokio::test]
    async fn only_a_pass_without_progress_sleeps() {
        let pass = |queued_tis, finished_events, handed_back| RunActions {
            actions: 1,
            queued_tis,
            finished_events,
            handed_back,
        };
        for (result, sleeps) in [
            (pass(1, 0, 0), false),
            (pass(0, 1, 0), false),
            // Only other row writes: a full pool or a `max_active_*` limit.
            (pass(0, 0, 0), true),
            (pass(1, 0, 1), true),
        ] {
            let hour = std::time::Duration::from_secs(3600);
            let run = drive(
                2,
                false,
                hour,
                async || Ok(result),
                async || std::future::pending().await,
            );
            let slept = tokio::time::timeout(std::time::Duration::from_millis(100), run)
                .await
                .is_err();
            assert_eq!(slept, sleeps, "{result:?}");
        }
    }

    #[tokio::test]
    async fn a_stop_signal_finishes_the_pass_in_hand_and_a_second_one_drops_it() {
        for (signals, finished) in [(1, 1), (2, 0)] {
            let (send, mut receive) = tokio::sync::mpsc::unbounded_channel::<()>();
            let (mut started, mut done) = (0, 0);
            drive(
                0,
                false,
                std::time::Duration::ZERO,
                async || {
                    started += 1;
                    for _ in 0..signals {
                        send.send(()).expect("signal");
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    done += 1;
                    Ok(RunActions {
                        actions: 1,
                        queued_tis: 1,
                        finished_events: 0,
                        handed_back: 0,
                    })
                },
                async || {
                    receive.recv().await;
                },
            )
            .await
            .expect("stopped");
            assert_eq!((started, done), (1, finished), "{signals} signals");
        }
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

    #[tokio::test]
    async fn a_database_error_is_retried_and_other_errors_are_not() {
        let mut calls = 0;
        let done = with_db_retries(async || {
            calls += 1;
            if calls < 3 {
                return Err(SchedulerError::Database(sqlx::Error::PoolTimedOut));
            }
            Ok(calls)
        })
        .await;
        assert_eq!(done.expect("third attempt"), 3);

        let mut calls = 0;
        let failed: Result<(), _> = with_db_retries(async || {
            calls += 1;
            Err(SchedulerError::Config("no".into()))
        })
        .await;
        assert!(failed.is_err());
        assert_eq!(calls, 1);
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
            config: SchedulerConfig::from_config().expect("config"),
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            live_attempts: Default::default(),
            not_ported: Default::default(),
            result_source: crate::executor_events::ResultSource::Metadata,
            warned_asset_timetables: Mutex::new(HashSet::new()),
            partition_unreachable_seen: Mutex::new(HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(HashMap::new()),
            executors: airflow_config::executor::parse_executor_names("CeleryExecutor", false)
                .expect("valid executor config"),
            local_executor: None,
            callbacks: Default::default(),
            warned_pool_lines: Mutex::new(HashSet::new()),
            last_pool_warning: Mutex::new(None),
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

        validate_executors(&executors("LocalExecutor", false))
            .expect("LocalExecutor is now supported");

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

    async fn scheduler_on(dsn: &str) -> Scheduler {
        // The scheduler connects through `airflow_db::pool()`, which reads this setting.
        #[allow(unsafe_code)]
        unsafe {
            std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", dsn)
        };
        let mut config = SchedulerConfig::from_config().expect("config");
        config.redis_url = None;
        Scheduler::start(config).await.expect("scheduler start")
    }

    /// Two schedulers pass over the same queued runs at once: `max_active_runs` holds.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn two_schedulers_do_not_exceed_max_active_runs() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
        let one = scheduler_on(&scratch.dsn()).await;
        let two = scheduler_on(&scratch.dsn()).await;
        let pool = one.pool;
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                             partition_mapper_info, max_active_tasks, max_active_runs,
                             max_consecutive_failed_dag_runs, has_task_concurrency_limits)
            values ('capped', false, false, 'dags-folder', '/opt/airflow/dags/capped.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 1, 0, false);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
            select nextval('dag_run_id_seq'), 'capped', 'r' || n, 'manual',
                   now() - make_interval(mins => 10 - n), 'queued',
                   now() - make_interval(mins => 10 - n)
              from generate_series(1, 3) n;
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");

        // Holds the first candidate so both passes are inside the section together.
        let mut hold = pool.begin().await.expect("begin");
        sqlx::query("select 1 from dag_run where run_id = 'r1' for update")
            .execute(&mut *hold)
            .await
            .expect("hold");
        let (first, second, ()) =
            tokio::join!(one.start_queued_runs(), two.start_queued_runs(), async {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                hold.commit().await.expect("release");
            });
        assert_eq!(first.expect("first") + second.expect("second"), 1);
        let running: i64 =
            sqlx::query_scalar("select count(*) from dag_run where state = 'running'")
                .fetch_one(pool)
                .await
                .expect("running");
        assert_eq!(running, 1);

        // A pool of one connection is enough for a pass.
        sqlx::query("update dag set max_active_runs = 2")
            .execute(pool)
            .await
            .expect("room");
        let mut narrow = scheduler_on(&scratch.dsn()).await;
        narrow.pool = Box::leak(Box::new(
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(std::time::Duration::from_secs(5))
                .connect(&scratch.dsn())
                .await
                .expect("pool"),
        ));
        assert_eq!(narrow.start_queued_runs().await.expect("pool of one"), 1);
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn a_failure_the_scheduler_finds_stops_a_fail_fast_run() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
        let pool = scheduler_on(&scratch.dsn()).await.pool;
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_draining, is_stale, bundle_name, fileloc,
                             timetable_type, partition_mapper_info, max_active_tasks,
                             max_consecutive_failed_dag_runs, has_task_concurrency_limits,
                             fail_fast)
            values ('ff', false, false, false, 'dags-folder', '/opt/airflow/dags/ff.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false, true);
            insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
            values ('00000000-0000-4000-8000-0000000000f1'::uuid, 1, 'ff', 'dags-folder', now(), now());
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            values (gen_random_uuid(), 'ff',
                    '{"dag": {"tasks": [{"__var": {"task_id": "a"}, "__type": "operator"}, {"__var": {"task_id": "b"}, "__type": "operator"}]}}',
                    now(), now(), 'h', '00000000-0000-4000-8000-0000000000f1'::uuid);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
            values (nextval('dag_run_id_seq'), 'ff', 'r', 'manual', now(), 'running', now());
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, state, working_set)
            values ('00000000-0000-4000-8000-0000000000fa'::uuid, 'a', 'ff', 'r', 1, 0,
                    'default_pool', 1, 'default', 'running', true),
                   ('00000000-0000-4000-8000-0000000000fb'::uuid, 'b', 'ff', 'r', 0, 0,
                    'default_pool', 1, 'default', 'scheduled', true);
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");
        assert!(
            handle_attempt_failure(
                pool,
                "00000000-0000-4000-8000-0000000000fa",
                &["running"],
                "lost",
                None,
                None,
            )
            .await
            .expect("failure")
        );
        let states: Vec<(String, String)> = sqlx::query_as(
            "select task_id, state from task_instance where working_set order by task_id",
        )
        .fetch_all(pool)
        .await
        .expect("states");
        assert_eq!(
            states,
            [
                ("a".to_string(), "failed".to_string()),
                ("b".to_string(), "skipped".to_string())
            ]
        );
    }

    /// The log row is the record of what was done (and the stuck counter): a state change does not
    /// survive without it.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn a_state_change_and_its_log_row_are_written_together() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
        let mut scheduler = scheduler_on(&scratch.dsn()).await;
        let pool = scheduler.pool;
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_draining, is_stale, bundle_name, fileloc,
                             timetable_type, partition_mapper_info, max_active_tasks,
                             max_consecutive_failed_dag_runs, has_task_concurrency_limits)
            values ('stuck', false, false, false, 'dags-folder', '/opt/airflow/dags/stuck.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false),
                   ('drained', false, true, false, 'dags-folder', '/opt/airflow/dags/drained.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
            values (nextval('dag_run_id_seq'), 'stuck', 'r', 'manual', now(), 'running', now());
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, state, working_set)
            values ('00000000-0000-4000-8000-0000000000cc'::uuid, 't', 'stuck', 'r', 1, 0,
                    'default_pool', 1, 'default', 'queued', true);
            create function refuse_log() returns trigger language plpgsql
                as 'begin raise exception ''log refused''; end';
            create trigger refuse_log before insert on log
                for each row execute function refuse_log();
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");
        let id = "00000000-0000-4000-8000-0000000000cc";
        let state = "select state from task_instance where working_set";

        // Every case runs; what went wrong is reported together.
        let mut wrong = Vec::new();
        for retries in [2, 0] {
            scheduler.config.stuck_retries = retries;
            scheduler
                .requeue_or_fail_stuck(id, "requeued", "failed")
                .await
                .expect_err("the log row is refused");
            let now: String = sqlx::query_scalar(state)
                .fetch_one(pool)
                .await
                .expect("state");
            if now != "queued" {
                wrong.push(format!("stuck_retries {retries}: the task is {now}"));
                sqlx::query("update task_instance set state = 'queued' where working_set")
                    .execute(pool)
                    .await
                    .expect("reset");
            }
        }

        scheduler
            .finalize_draining_dags()
            .await
            .expect_err("the log row is refused");
        let draining: bool =
            sqlx::query_scalar("select is_draining from dag where dag_id = 'drained'")
                .fetch_one(pool)
                .await
                .expect("dag");
        if !draining {
            wrong.push("the drain was finalized without its log row".to_string());
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
