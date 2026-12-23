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

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use airflow_dags::task_settings::{self, DagTasks};
use airflow_executor::{BundleInfo, TiRef, Workload, WorkloadType, frame, publish, token};
use airflow_timetable::RunInfo;

/// `DBLocks.SCHEDULER_CRITICAL_SECTION` (`utils/db.py`).
const SCHEDULER_LOCK: i64 = 2;

/// The public map index/region of a TI row (`task_instance.region_index`; the sentinel region is
/// "no region"). Shared by the Dag and task callback contexts.
fn ti_json(row: &sqlx::postgres::PgRow) -> Value {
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
fn run_json(row: &sqlx::postgres::PgRow, dag_id: &str, run_id: &str) -> Value {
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

/// TI states that still owe work.
const UNFINISHED: [&str; 8] = [
    "scheduled",
    "queued",
    "running",
    "restarting",
    "up_for_retry",
    "up_for_reschedule",
    "deferred",
    "awaiting_input",
];

#[derive(Debug)]
pub enum SchedulerError {
    Database(sqlx::Error),
    Workload(airflow_executor::TokenError),
    Publish(airflow_executor::PublishError),
    MissingDag(String),
}

impl std::fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchedulerError::Database(err) => write!(f, "database: {err}"),
            SchedulerError::Workload(err) => write!(f, "workload token: {err}"),
            SchedulerError::Publish(err) => write!(f, "publish: {err}"),
            SchedulerError::MissingDag(dag_id) => write!(f, "no serialized DAG for {dag_id}"),
        }
    }
}

impl std::error::Error for SchedulerError {}

impl From<sqlx::Error> for SchedulerError {
    fn from(err: sqlx::Error) -> Self {
        SchedulerError::Database(err)
    }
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

/// `(relative_fileloc, bundle_name, has_success_callback, has_failure_callback)`.
type DagCallbackRow = (Option<String>, Option<String>, Option<bool>, Option<bool>);

/// `(dag_version_id, dag_hash, effective tasks)` of one cached Dag.
type EffectiveEntry = (String, String, Arc<DagTasks>);

pub struct Scheduler {
    pool: &'static PgPool,
    pub job_id: i32,
    config: SchedulerConfig,
    last_adoption: std::sync::Mutex<Option<std::time::Instant>>,
    last_drain: std::sync::Mutex<Option<std::time::Instant>>,
    last_heartbeat_check: std::sync::Mutex<Option<std::time::Instant>>,
    /// Effective tasks per Dag, keyed by `dag_version_id` plus `dag_hash`: `write_dag` can rewrite
    /// a version row in place, so the version id alone is not a safe key.
    effective: std::sync::Mutex<HashMap<String, EffectiveEntry>>,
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

/// `dag.task_dict` order and edges from the serialized Dag (`tasks[*].__var`).
struct DagFacts {
    order: Vec<String>,
    upstream: HashMap<String, Vec<String>>,
}

/// `prepare_db_for_next_try` for an adopted-nowhere attempt: archive it, successor state NULL.
async fn reset_attempt(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    old_id: &str,
) -> Result<(), sqlx::Error> {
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
    .bind(uuid::Uuid::now_v7().to_string())
    .bind(old_try + 1)
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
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

fn new_carrier() -> Value {
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    let span_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    json!({ "traceparent": format!("00-{trace_id}-{span_id}-01") })
}

/// `Timetable.generate_run_id`: `scheduled__<run_after>` for every non-partitioned timetable (the
/// random suffix belongs to `CronPartitionTimetable`, which is not ported).
fn scheduled_run_id(_timetable: &airflow_timetable::Timetable, run_after: DateTime<Utc>) -> String {
    format!(
        "scheduled__{}",
        airflow_dags::dags_write::python_isoformat(run_after)
    )
}

fn facts(tasks: &DagTasks) -> DagFacts {
    let mut order = Vec::with_capacity(tasks.tasks().len());
    let mut upstream: HashMap<String, Vec<String>> = HashMap::new();
    for (task_id, task) in tasks.tasks() {
        order.push(task_id.clone());
        for child in task
            .get("downstream_task_ids")
            .and_then(Value::as_array)
            .map(|ids| ids.iter().filter_map(Value::as_str))
            .into_iter()
            .flatten()
        {
            upstream
                .entry(child.to_string())
                .or_default()
                .push(task_id.clone());
        }
    }
    DagFacts { order, upstream }
}

struct PreviousRunStates {
    logical_date: DateTime<Utc>,
    /// `(task_id -> successful | failed)` aggregated across the task's live instances in the
    /// previous run, like `PrevDagrunDep._count_unsuccessful_tis`.
    task_states: HashMap<String, String>,
}

/// The previous run selected by `PrevDagrunDep` (`models/dagrun.py:1180-1225`) and the states
/// `PreviousRun` needs.
async fn previous_run_states(
    pool: &PgPool,
    dag_id: &str,
    run_pk: i32,
    logical_date: DateTime<Utc>,
    backfill_id: Option<i32>,
    catchup: bool,
) -> Result<Option<PreviousRunStates>, sqlx::Error> {
    if let Some(backfill_id) = backfill_id {
        let sort_ordinal: Option<i32> = sqlx::query_scalar(
            "select sort_ordinal from backfill_dag_run where backfill_id = $1 and dag_run_id = $2",
        )
        .bind(backfill_id)
        .bind(run_pk)
        .fetch_optional(pool)
        .await?;
        if sort_ordinal == Some(1) {
            return Ok(None);
        }
    }
    let sql = if catchup {
        "select run_id, logical_date from dag_run
          where dag_id = $1 and logical_date < $2 and run_type <> 'manual'
          order by logical_date desc limit 1"
    } else {
        "select run_id, logical_date from dag_run
          where dag_id = $1 and logical_date < $2
          order by logical_date desc limit 1"
    };
    let previous = sqlx::query(sql)
        .bind(dag_id)
        .bind(logical_date)
        .fetch_optional(pool)
        .await?;
    let Some(previous) = previous else {
        return Ok(None);
    };
    let previous_logical: DateTime<Utc> = previous.try_get("logical_date")?;
    let previous_run_id: String = previous.try_get("run_id")?;
    let previous_tis = sqlx::query(
        "select task_id, state from task_instance
          where dag_id = $1 and run_id = $2 and working_set",
    )
    .bind(dag_id)
    .bind(&previous_run_id)
    .fetch_all(pool)
    .await?;
    let mut task_states: HashMap<String, String> = HashMap::new();
    for row in &previous_tis {
        let task_id: String = row.try_get("task_id")?;
        let state: Option<String> = row.try_get("state")?;
        let successful = matches!(state.as_deref(), Some("success" | "skipped"));
        match task_states.get_mut(&task_id) {
            Some(entry) if !successful => *entry = "failed".to_string(),
            Some(_) => {}
            None => {
                task_states.insert(
                    task_id,
                    if successful { "success" } else { "failed" }.to_string(),
                );
            }
        }
    }
    Ok(Some(PreviousRunStates {
        logical_date: previous_logical,
        task_states,
    }))
}

impl Scheduler {
    pub async fn start(config: SchedulerConfig) -> Result<Self, SchedulerError> {
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| SchedulerError::Database(sqlx::Error::PoolClosed))?;
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
        let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
        let executor = airflow_config::get("core", "executor")
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "CeleryExecutor".to_string());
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
            effective: std::sync::Mutex::new(HashMap::new()),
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
        actions += self.create_scheduled_runs().await?;
        actions += self.check_trigger_timeouts().await?;
        actions += self.check_awaiting_input_timeouts().await?;
        actions += self.check_stuck_queued().await?;
        actions += self.start_queued_runs().await?;

        let runs = self.running_runs().await?;
        {
            let mut cache = self
                .effective
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cache.retain(|dag_id, _| runs.iter().any(|(active, _)| active == dag_id));
        }
        for (dag_id, run_id) in &runs {
            actions += self.update_run_state(dag_id, run_id).await?;
            actions += self.schedule_ready(dag_id, run_id).await?;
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
        let timeout = airflow_config::get("scheduler", "task_instance_heartbeat_timeout")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .unwrap_or(300.0);
        let rows = sqlx::query(
            r#"
            select ti.id::text as id, ti.task_id, ti.dag_id, ti.run_id, ti.try_number, ti.max_tries,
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
        let mut actions = 0;
        for row in &rows {
            let id: String = row.get("id");
            let try_number: i32 = row.get("try_number");
            let max_tries: i32 = row.get("max_tries");
            let mut tx = self.pool.begin().await?;
            if try_number <= max_tries {
                reset_attempt(&mut tx, &id).await?;
                sqlx::query(
                    "update task_instance set state = 'up_for_retry' where dag_id = $1 and run_id = $2 and task_id = $3 and working_set",
                )
                .bind(row.get::<String, _>("dag_id"))
                .bind(row.get::<String, _>("run_id"))
                .bind(row.get::<String, _>("task_id"))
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
                           next_method = null, next_kwargs = null, trigger_id = null
                     where id = $1::uuid
                    "#,
                )
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            }
            // `TaskCallbackRequest` (`SJR:4120-4170`): the killed task's callback is queued for the
            // dag-processor while `handle_failure` moves the TI out of `running`.
            let callback_type = if try_number <= max_tries {
                "up_for_retry"
            } else {
                "failed"
            };
            let dag_id: String = row.get("dag_id");
            let run_id: String = row.get("run_id");
            let context_from_server = json!({
                "dag_run": run_json(row, &dag_id, &run_id),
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
                "msg": format!(
                    "Task did not emit heartbeat within time limit ({timeout} seconds) and will be \
                     terminated. See https://airflow.apache.org/docs/apache-airflow/stable/\
                     core-concepts/tasks.html#task-instance-heartbeat-timeout"
                ),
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
            .bind(&id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            actions += 1;
        }
        Ok(actions)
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

    /// `_create_dagruns_for_dags` + `_create_dag_runs`: the pending slot the dag-processor left on
    /// the `dag` row becomes a queued run, then the row advances with the timetable.
    async fn create_scheduled_runs(&self) -> Result<usize, SchedulerError> {
        let rows = sqlx::query(
            r#"
            select dag_id, next_dagrun, next_dagrun_data_interval_start,
                   next_dagrun_data_interval_end, next_dagrun_create_after, max_active_runs
            from dag
            where next_dagrun_create_after is not null
              and next_dagrun_create_after <= now()
              and not is_paused and not is_draining and not is_stale
              and not has_import_errors and not exceeds_max_non_backfill
              and not timetable_asset_gated
            order by next_dagrun_create_after
            limit $1
            "#,
        )
        .bind(self.config.max_dagruns_per_loop.max(1))
        .fetch_all(self.pool)
        .await?;

        let mut created = 0;
        for row in &rows {
            let dag_id: String = row.get("dag_id");
            let run_after: Option<DateTime<Utc>> = row.get("next_dagrun_create_after");
            let logical_date: Option<DateTime<Utc>> = row.get("next_dagrun");
            let Some(run_after) = run_after else { continue };
            let Some(logical_date) = logical_date else {
                continue;
            };
            let interval_start: Option<DateTime<Utc>> = row.get("next_dagrun_data_interval_start");
            let interval_end: Option<DateTime<Utc>> = row.get("next_dagrun_data_interval_end");

            let data = sqlx::query_scalar::<_, Value>(
                r#"
                select s.data
                  from serialized_dag s
                  join dag_version v on v.id = s.dag_version_id
                 where s.dag_id = $1
                 order by v.version_number desc
                 limit 1
                "#,
            )
            .bind(&dag_id)
            .fetch_optional(self.pool)
            .await?;
            // A compressed row stays JSON null here: treat it as missing, never as an empty Dag.
            let Some(data) = data.filter(|value| {
                !value.is_null() && !value.get("dag").unwrap_or(&Value::Null).is_null()
            }) else {
                println!("airflow-scheduler: skipping {dag_id}: serialized DAG data is missing");
                continue;
            };
            let serialized = data.get("dag").cloned().unwrap_or(Value::Null);
            let timetable = match airflow_timetable::from_serialized(&serialized["timetable"]) {
                Ok(timetable) => timetable,
                Err(_) => {
                    println!("airflow-scheduler: skipping {dag_id}: timetable not ported");
                    continue;
                }
            };
            if !timetable.generates_runs() {
                continue;
            }
            if let Some(allowed) = serialized
                .get("allowed_run_types")
                .and_then(Value::as_array)
                && !allowed
                    .iter()
                    .any(|run_type| run_type.as_str() == Some("scheduled"))
            {
                continue;
            }

            let existing: Option<String> = sqlx::query_scalar(
                "select run_id from dag_run where dag_id = $1 and logical_date = $2",
            )
            .bind(&dag_id)
            .bind(logical_date)
            .fetch_optional(self.pool)
            .await?;
            if let Some(run_id) = existing {
                // `calculate_dagrun_date_fields` still advances past the slot that already exists.
                let previous: Option<DateTime<Utc>> = sqlx::query_scalar(
                    "select run_after from dag_run where dag_id = $1 and run_id = $2",
                )
                .bind(&dag_id)
                .bind(&run_id)
                .fetch_one(self.pool)
                .await?;
                self.advance_schedule(
                    &dag_id,
                    &serialized,
                    &timetable,
                    RunInfo {
                        logical_date: Some(logical_date),
                        data_interval_start: Some(interval_start.unwrap_or(logical_date)),
                        data_interval_end: Some(interval_end.unwrap_or(logical_date)),
                        run_after: previous.unwrap_or(run_after),
                        partition_key: None,
                        partition_date: None,
                    },
                )
                .await?;
                continue;
            }

            let active: i64 = sqlx::query_scalar(
                "select count(*) from dag_run where dag_id = $1 and state in ('queued', 'running') and backfill_id is null",
            )
            .bind(&dag_id)
            .fetch_one(self.pool)
            .await?;
            let max_active: Option<i32> = row.get("max_active_runs");
            if max_active.is_some_and(|max| active >= max as i64) {
                continue;
            }

            let run_id = scheduled_run_id(&timetable, run_after);
            let carrier = new_carrier();
            let mut tx = self.pool.begin().await?;
            let inserted = sqlx::query(
                r#"
                insert into dag_run (
                    dag_id, queued_at, logical_date, state, run_id, run_type, triggered_by, conf,
                    data_interval_start, data_interval_end, run_after, created_at, updated_at,
                    clear_number, bundle_version, context_carrier, created_dag_version_id,
                    creating_job_id, log_template_id
                )
                select $1, now(), $2, 'queued', $3, 'scheduled', 'TIMETABLE', '{}'::jsonb,
                       $4, $5, $6, now(), now(), 0, $7, $8, v.id, $9,
                       (select coalesce(max(id), 0) from log_template)
                from dag_version v
                where v.dag_id = $1
                order by v.version_number desc
                limit 1
                returning id, created_dag_version_id::text
                "#,
            )
            .bind(&dag_id)
            .bind(logical_date)
            .bind(&run_id)
            .bind(interval_start)
            .bind(interval_end)
            .bind(run_after)
            .bind(
                serialized
                    .get("bundle_version")
                    .cloned()
                    .unwrap_or(Value::Null)
                    .as_str()
                    .map(str::to_string),
            )
            .bind(json!({ "__var": carrier, "__type": "dict" }))
            .bind(self.job_id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(inserted) = inserted else {
                tx.rollback().await?;
                continue;
            };
            let version_id: Option<String> = inserted.try_get("created_dag_version_id")?;
            if let Some(version_id) = version_id {
                match airflow_dags::dags_write::create_task_instances(
                    &mut tx,
                    &dag_id,
                    &run_id,
                    &version_id,
                    &data,
                    Some(logical_date),
                    &carrier,
                )
                .await
                {
                    Ok(()) => {}
                    Err(airflow_dags::CreateTaskInstancesError::Database(err)) => {
                        return Err(err.into());
                    }
                    Err(airflow_dags::CreateTaskInstancesError::ExecutorConfig(err)) => {
                        eprintln!("airflow-scheduler: error: dag {dag_id}: {err}");
                        tx.rollback().await?;
                        continue;
                    }
                }
                let run_pk: i32 = inserted.try_get("id")?;
                airflow_dags::deadlines::create_for_run(&mut tx, &dag_id, run_pk, &version_id)
                    .await?;
            }
            tx.commit().await?;
            println!("airflow-scheduler: created {dag_id} {run_id}");
            created += 1;
            self.advance_schedule(
                &dag_id,
                &serialized,
                &timetable,
                RunInfo {
                    logical_date: Some(logical_date),
                    data_interval_start: Some(interval_start.unwrap_or(logical_date)),
                    data_interval_end: Some(interval_end.unwrap_or(logical_date)),
                    run_after,
                    partition_key: None,
                    partition_date: None,
                },
            )
            .await?;
        }
        Ok(created)
    }

    /// `calculate_dagrun_date_fields`: the next slot, from the run that was just created.
    async fn advance_schedule(
        &self,
        dag_id: &str,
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
        let next = timetable
            .next_run_info(Some(&previous), Utc::now(), &restriction)
            .unwrap_or(None);
        match next {
            Some(next) => {
                sqlx::query(
                    r#"
                    update dag
                       set next_dagrun = $2, next_dagrun_data_interval_start = $3,
                           next_dagrun_data_interval_end = $4, next_dagrun_create_after = $5
                     where dag_id = $1
                    "#,
                )
                .bind(dag_id)
                .bind(next.logical_date)
                .bind(next.data_interval_start)
                .bind(next.data_interval_end)
                .bind(next.run_after)
                .execute(self.pool)
                .await?;
            }
            None => {
                sqlx::query(
                    "update dag set next_dagrun = null, next_dagrun_data_interval_start = null, next_dagrun_data_interval_end = null, next_dagrun_create_after = null where dag_id = $1",
                )
                .bind(dag_id)
                .execute(self.pool)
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
            sqlx::query(
                "update task_instance set state = 'scheduled', queued_dttm = null, queued_by_job_id = null, scheduled_dttm = now() where id = $1::uuid and state = 'queued' and working_set",
            )
            .bind(id)
            .execute(self.pool)
            .await?;
            insert_event_for(
                self.pool,
                id,
                "stuck in queued reschedule",
                reschedule_extra,
            )
            .await?;
        } else {
            sqlx::query(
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
            .await?;
            insert_event_for(
                self.pool,
                id,
                "stuck in queued tries exceeded",
                failed_extra,
            )
            .await?;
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

    async fn running_runs(&self) -> Result<Vec<(String, String)>, SchedulerError> {
        let rows = sqlx::query(
            r#"
            select dag_id, run_id from dag_run
            where state = 'running'
            order by last_scheduling_decision nulls first, run_after
            limit 20
            "#,
        )
        .fetch_all(self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|row| (row.get("dag_id"), row.get("run_id")))
            .collect())
    }

    /// `DagRun.update_state`: only when no live TI is unfinished.
    async fn update_run_state(&self, dag_id: &str, run_id: &str) -> Result<usize, SchedulerError> {
        let states: Vec<Option<String>> = sqlx::query_scalar(
            "select state from task_instance where dag_id = $1 and run_id = $2 and working_set",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(self.pool)
        .await?;
        if states.is_empty() {
            return Ok(0);
        }
        let unfinished = states.iter().any(|state| match state {
            None => true,
            Some(state) => UNFINISHED.contains(&state.as_str()),
        });
        if unfinished {
            return Ok(0);
        }
        let failed = states
            .iter()
            .any(|state| matches!(state.as_deref(), Some("failed") | Some("upstream_failed")));
        let state = if failed { "failed" } else { "success" };
        let updated = sqlx::query(
            "update dag_run set state = $3, end_date = now() where dag_id = $1 and run_id = $2 and state = 'running'",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(state)
        .execute(self.pool)
        .await?
        .rows_affected();
        if updated > 0 {
            // `DagRun.update_state` produces the success/failure callback on the same transition
            // (`models/dagrun.py:1358-1405`); the dag-processor claims the row (ADR-089). A failure
            // here is logged, not fatal (`SJR:1911-1915`).
            if let Err(err) = self.produce_dag_callback(dag_id, run_id, failed).await {
                println!("airflow-scheduler: callback for {dag_id}.{run_id}: {err}");
            }
        }
        Ok(updated as usize)
    }

    /// `DagRun.produce_dag_callback` (`models/dagrun.py:1607-1650`) for the success/failure paths:
    /// the `DagCallbackRequest` with the Execution API `DagRun`/`TaskInstance` context, stored as
    /// the `ExtendedJSON` envelope the dag-processor reads.
    async fn produce_dag_callback(
        &self,
        dag_id: &str,
        run_id: &str,
        failed: bool,
    ) -> Result<usize, SchedulerError> {
        let dag: Option<DagCallbackRow> = sqlx::query_as(
            r#"
                select d.relative_fileloc, d.bundle_name,
                       (s.data->'dag'->>'has_on_success_callback')::boolean,
                       (s.data->'dag'->>'has_on_failure_callback')::boolean
                  from dag d join serialized_dag s on s.dag_id = d.dag_id
                 where d.dag_id = $1
                "#,
        )
        .bind(dag_id)
        .fetch_optional(self.pool)
        .await?;
        let Some((filepath, bundle_name, has_success, has_failure)) = dag else {
            return Ok(0);
        };
        let wanted = if failed {
            has_failure.unwrap_or(false)
        } else {
            has_success.unwrap_or(false)
        };
        if !wanted {
            return Ok(0);
        }
        let run = sqlx::query(
            r#"
            select dr.logical_date, dr.data_interval_start, dr.data_interval_end, dr.run_after,
                   dr.start_date, dr.end_date, dr.clear_number, dr.run_type, dr.state,
                   dr.bundle_version, dr.conf, dr.triggering_user_name, dr.partition_key,
                   dr.partition_date, n.content as note
              from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
             where dr.dag_id = $1 and dr.run_id = $2
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(self.pool)
        .await?;
        let Some(run) = run else { return Ok(0) };
        let ti = sqlx::query(
            r#"
            select ti.id::text as id, ti.task_id, ti.dag_id, ti.run_id, ti.try_number,
                   coalesce(
                       ti.dag_version_id,
                       dr.created_dag_version_id,
                       (select id from dag_version where dag_id = ti.dag_id
                         order by version_number desc limit 1)
                   )::text as dag_version_id,
                   ti.region_index as map_index, ti.region_id::text as region_id,
                   ti.region_index, ti.hostname, ti.context_carrier, ti.queue
              from task_instance ti
              join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
             where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set and ti.state = $3
             order by ti.end_date desc nulls last, ti.id desc
             limit 1
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(if failed { "failed" } else { "success" })
        .fetch_optional(self.pool)
        .await?;
        let last_ti = match &ti {
            None => Value::Null,
            Some(ti) => ti_json(ti),
        };
        let dag_run = run_json(&run, dag_id, run_id);
        let request = json!({
            "filepath": filepath.unwrap_or_default(),
            "bundle_name": bundle_name.clone(),
            "bundle_version": run.get::<Option<String>, _>("bundle_version"),
            "version_data": Value::Null,
            "msg": if failed { "task_failure" } else { "success" },
            "dag_id": dag_id,
            "run_id": run_id,
            "context_from_server": {"dag_run": dag_run, "last_ti": last_ti},
            "is_failure_callback": failed,
            "type": "DagCallbackRequest",
        });
        let data = json!({
            "__var": {"req_class": "DagCallbackRequest", "req_data": request.to_string()},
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
        .bind(bundle_name)
        .execute(self.pool)
        .await?;
        Ok(1)
    }

    /// `_get_ready_tis`: the readiness crate decides, and the trigger-rule write lands here.
    async fn schedule_ready(&self, dag_id: &str, run_id: &str) -> Result<usize, SchedulerError> {
        let version: Option<(String, String)> = sqlx::query_as(
            r#"
            select coalesce(s.dag_version_id::text, ''), coalesce(s.dag_hash, '')
              from serialized_dag s
              join dag_version v on v.id = s.dag_version_id
             where s.dag_id = $1
             order by v.version_number desc
             limit 1
            "#,
        )
        .bind(dag_id)
        .fetch_optional(self.pool)
        .await?;
        let Some((version_id, dag_hash)) = version else {
            return Ok(0);
        };
        let cached = {
            let cache = self
                .effective
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            effective_cached(&cache, dag_id, &version_id, &dag_hash).map(Arc::clone)
        };
        let tasks = match cached {
            Some(tasks) => tasks,
            None => {
                let data: Option<Value> = sqlx::query_scalar(
                    r#"
                    select s.data
                      from serialized_dag s
                      join dag_version v on v.id = s.dag_version_id
                     where s.dag_id = $1 and s.dag_version_id::text = $2 and s.dag_hash = $3
                     order by v.version_number desc
                     limit 1
                    "#,
                )
                .bind(dag_id)
                .bind(&version_id)
                .bind(&dag_hash)
                .fetch_optional(self.pool)
                .await?;
                // A compressed row reads as JSON null here: missing, never an empty Dag.
                let Some(data) = data.filter(|value| !value.is_null()) else {
                    return Ok(0);
                };
                let built = Arc::new(DagTasks::from_data(&data));
                let mut cache = self
                    .effective
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                cache.insert(
                    dag_id.to_string(),
                    (version_id, dag_hash, Arc::clone(&built)),
                );
                built
            }
        };
        let facts = facts(&tasks);
        let rows = sqlx::query(
            r#"
            select ti.task_id, ti.state, ti.retry_at, ti.end_date, ti.try_number,
                   ti.retry_delay_override,
                   (select p.end_date
                      from task_instance p
                     where p.dag_id = ti.dag_id and p.run_id = ti.run_id
                       and p.task_id = ti.task_id and p.region_id = ti.region_id
                       and p.region_index = ti.region_index
                       and p.try_number = ti.try_number - 1
                     order by p.working_set nulls last
                     limit 1) as previous_end_date
              from task_instance ti
             where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(self.pool)
        .await?;
        struct TaskRow {
            state: Option<String>,
            retry_at: Option<DateTime<Utc>>,
            end_date: Option<DateTime<Utc>>,
            try_number: i32,
            retry_delay_override: Option<f64>,
            previous_end_date: Option<DateTime<Utc>>,
        }
        let mut task_rows: HashMap<String, TaskRow> = HashMap::new();
        for row in &rows {
            let task_id: String = row.get("task_id");
            task_rows.insert(
                task_id,
                TaskRow {
                    state: row.get("state"),
                    retry_at: row.get("retry_at"),
                    end_date: row.get("end_date"),
                    try_number: row.get("try_number"),
                    retry_delay_override: row.get("retry_delay_override"),
                    previous_end_date: row.get("previous_end_date"),
                },
            );
        }
        let states: HashMap<String, Option<String>> = task_rows
            .iter()
            .map(|(id, row)| (id.clone(), row.state.clone()))
            .collect();

        // `ReadyToRescheduleDep`: the latest reschedule date gates an `up_for_reschedule` attempt.
        let reschedule_rows = sqlx::query(
            r#"
            select ti.task_id, max(tr.reschedule_date) as at
              from task_instance ti
              join task_reschedule tr on tr.ti_id = ti.id
             where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set
               and ti.state = 'up_for_reschedule'
             group by ti.task_id
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(self.pool)
        .await?;
        let reschedule_at: HashMap<String, Option<DateTime<Utc>>> = reschedule_rows
            .iter()
            .map(|row| (row.get("task_id"), row.get("at")))
            .collect();

        let run_row = sqlx::query(
            "select id, logical_date, backfill_id from dag_run where dag_id = $1 and run_id = $2",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(self.pool)
        .await?;
        let Some(run_row) = run_row else {
            return Ok(0);
        };
        let run_pk: i32 = run_row.try_get("id")?;
        let logical_date: Option<DateTime<Utc>> = run_row.try_get("logical_date")?;
        let backfill_id: Option<i32> = run_row.try_get("backfill_id")?;
        let previous = match logical_date {
            Some(logical_date) if tasks.has_depends_on_past() => {
                previous_run_states(
                    self.pool,
                    dag_id,
                    run_pk,
                    logical_date,
                    backfill_id,
                    tasks.catchup(),
                )
                .await?
            }
            _ => None,
        };
        let max_task_retry_delay = airflow_config::get("core", "max_task_retry_delay")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .unwrap_or(task_settings::DEFAULT_MAX_TASK_RETRY_DELAY);
        // `_get_ready_tis` stores a worker-reported retry's deadline on first sight; without it the
        // dependency would stay undecidable forever (`dagrun.py:1809-1814`).
        for (task_id, row) in &mut task_rows {
            if row.state.as_deref() != Some("up_for_retry") || row.retry_at.is_some() {
                continue;
            }
            let Some(task) = tasks.effective(task_id) else {
                continue;
            };
            let deadline = task_settings::retry_deadline(
                dag_id,
                task_id,
                logical_date,
                row.try_number - 1,
                row.previous_end_date.or(row.end_date),
                task_settings::task_retry_delay(task),
                task_settings::task_retry_backoff(task),
                task_settings::task_max_retry_delay(task),
                row.retry_delay_override,
                max_task_retry_delay,
            );
            sqlx::query("update task_instance set retry_at = $4 where dag_id = $1 and run_id = $2 and task_id = $3 and working_set")
                .bind(dag_id)
                .bind(run_id)
                .bind(task_id)
                .bind(deadline)
                .execute(self.pool)
                .await?;
            row.retry_at = Some(deadline);
        }
        let now = Utc::now();
        let mut actions = 0;
        for task_id in &facts.order {
            let state = states.get(task_id).cloned().flatten();
            if !airflow_readiness::is_scheduleable(state.as_deref()) {
                continue;
            }
            let task = tasks.effective(task_id);
            let trigger_rule = task
                .map(|task| {
                    task_settings::task_string(
                        task,
                        "trigger_rule",
                        task_settings::DEFAULT_TRIGGER_RULE,
                    )
                })
                .unwrap_or_else(|| task_settings::DEFAULT_TRIGGER_RULE.to_string());
            let rule = airflow_readiness::parse_rule(&trigger_rule)
                .unwrap_or(airflow_readiness::TriggerRule::AllSuccess);
            let depends_on_past =
                task.is_some_and(|task| task_settings::task_bool(task, "depends_on_past", false));
            let wait_for_downstream = task
                .is_some_and(|task| task_settings::task_bool(task, "wait_for_downstream", false));
            let previous_run = if depends_on_past {
                previous.as_ref().and_then(|previous| {
                    let task_start = tasks.date_range(task_id).and_then(|range| range.0);
                    if tasks.catchup()
                        && task_start.is_some_and(|start| previous.logical_date < start)
                    {
                        return None;
                    }
                    let task_state = previous.task_states.get(task_id).map(String::as_str);
                    let downstream_state = if wait_for_downstream
                        && task
                            .and_then(|task| task.get("downstream_task_ids"))
                            .and_then(Value::as_array)
                            .is_some_and(|ids| {
                                ids.iter().filter_map(Value::as_str).any(|id| {
                                    previous
                                        .task_states
                                        .get(id)
                                        .is_some_and(|state| state != "success")
                                })
                            }) {
                        Some("failed")
                    } else {
                        None
                    };
                    Some(airflow_readiness::PreviousRun {
                        task_state,
                        downstream_state,
                    })
                })
            } else {
                None
            };
            let ti = airflow_readiness::TiState {
                retry_at: task_rows.get(task_id).and_then(|row| row.retry_at),
                reschedule_at: reschedule_at.get(task_id).copied().flatten(),
                depends_on_past,
                wait_for_downstream,
                previous_run: previous_run.as_ref(),
                ..airflow_readiness::TiState::new(state.as_deref(), rule, now)
            };
            let upstream: Vec<(String, Option<&str>)> = facts
                .upstream
                .get(task_id)
                .map(|ups| {
                    ups.iter()
                        .map(|up| {
                            (
                                up.clone(),
                                states.get(up).and_then(|state| state.as_deref()),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            match airflow_readiness::is_ready(&ti, &upstream) {
                airflow_readiness::Ready::Ready => {
                    actions += self
                        .set_ti_state(dag_id, run_id, task_id, "scheduled")
                        .await?;
                }
                airflow_readiness::Ready::UpstreamFailed => {
                    actions += self
                        .set_ti_state(dag_id, run_id, task_id, "upstream_failed")
                        .await?;
                }
                airflow_readiness::Ready::Skipped => {
                    actions += self
                        .set_ti_state(dag_id, run_id, task_id, "skipped")
                        .await?;
                }
                airflow_readiness::Ready::Waiting(_) | airflow_readiness::Ready::Undecidable(_) => {
                }
            }
        }
        if actions > 0 {
            sqlx::query(
                "update dag_run set last_scheduling_decision = now(), scheduled_by_job_id = $3 where dag_id = $1 and run_id = $2",
            )
            .bind(dag_id)
            .bind(run_id)
            .bind(self.job_id)
            .execute(self.pool)
            .await?;
        }
        Ok(actions)
    }

    async fn set_ti_state(
        &self,
        dag_id: &str,
        run_id: &str,
        task_id: &str,
        state: &str,
    ) -> Result<usize, SchedulerError> {
        let sql = if state == "scheduled" {
            r#"
            update task_instance
               set state = 'scheduled', scheduled_dttm = now(),
                   try_number = greatest(try_number, 1),
                   retry_at = null, retry_delay_override = null, retry_reason = null
             where dag_id = $1 and run_id = $2 and task_id = $3 and working_set
            "#
        } else {
            "update task_instance set state = $4 where dag_id = $1 and run_id = $2 and task_id = $3 and working_set"
        };
        let mut query = sqlx::query(sql).bind(dag_id).bind(run_id).bind(task_id);
        if state != "scheduled" {
            query = query.bind(state);
        }
        Ok(query.execute(self.pool).await?.rows_affected() as usize)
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

        // `slot_pool FOR UPDATE NOWAIT`: another scheduler refreshing the pools must not block us.
        let pools = match sqlx::query(
            "select pool, slots, include_deferred from slot_pool for update nowait",
        )
        .fetch_all(&mut *tx)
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
                tx.rollback().await?;
                return Ok(0);
            }
            Err(err) => return Err(err.into()),
        };
        let mut capacity: HashMap<String, i64> = pools
            .iter()
            .map(|row| (row.get("pool"), row.get::<i32, _>("slots") as i64))
            .collect();
        let mut include_deferred: HashMap<String, bool> = pools
            .iter()
            .map(|row| (row.get("pool"), row.get("include_deferred")))
            .collect();
        let used = sqlx::query(
            r#"
            select pool,
                   count(*) filter (where state in ('queued', 'running')) as queued,
                   count(*) filter (where state = 'deferred') as deferred
            from task_instance
            where state in ('queued', 'running', 'deferred') and working_set
            group by pool
            "#,
        )
        .fetch_all(&mut *tx)
        .await?;
        for row in &used {
            let pool: String = row.get("pool");
            let queued: i64 = row.get("queued");
            let deferred: i64 = row.get("deferred");
            let used = queued
                + if include_deferred.remove(&pool).unwrap_or(false) {
                    deferred
                } else {
                    0
                };
            let slots = capacity.get(&pool).copied().unwrap_or(0);
            capacity.insert(pool, if slots < 0 { i64::MAX } else { slots - used });
        }
        // `core.parallelism` caps every queued+running TI, across pools.
        let total_active: i64 = sqlx::query_scalar(
            "select count(*) from task_instance where state in ('queued', 'running') and working_set",
        )
        .fetch_one(&mut *tx)
        .await?;
        let mut global_free = (self.config.parallel_slots - total_active).max(0);

        let candidates = sqlx::query(
            r#"
            select ti.id::text as id, ti.dag_id, ti.run_id, ti.task_id, ti.try_number,
                   ti.dag_version_id::text as dag_version_id, ti.region_index, ti.queue,
                   ti.pool, ti.pool_slots, ti.priority_weight, ti.hostname,
                   ti.context_carrier, d.relative_fileloc, d.bundle_name, d.bundle_version,
                   d.max_active_tasks,
                   dr.context_carrier as run_carrier,
                   (select count(*) from task_instance t2 where t2.dag_id = ti.dag_id
                      and t2.state in ('queued', 'running') and t2.working_set) as dag_active
            from task_instance ti
            join dag d on d.dag_id = ti.dag_id
            join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
            where ti.state = 'scheduled' and ti.working_set
            order by -ti.priority_weight, dr.logical_date, ti.region_index
            limit $1
            "#,
        )
        .bind(self.config.max_tis_per_query.max(1))
        .fetch_all(&mut *tx)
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
            let pool: String = row.get("pool");
            let need = row.get::<Option<i32>, _>("pool_slots").unwrap_or(1).max(1) as i64;
            let free = capacity.entry(pool.clone()).or_insert(0);
            if *free <= 0 || global_free <= 0 {
                continue;
            }
            *free -= need;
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
                    version: row.try_get("bundle_version")?,
                    version_data: None,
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
                    // 3.4.1 turns the executor's FAILED event into a retry or a failure; reuse
                    // the stuck-in-queued path instead of dropping the TI.
                    self.requeue_or_fail_stuck(
                        &id,
                        &format!(
                            "Task could not be published to the broker ({err}); task state will be set back to scheduled."
                        ),
                        &format!(
                            "Task could not be published to the broker after retries ({err}) and will be failed."
                        ),
                    )
                    .await?;
                }
            }
            // The publish attempts can take seconds; keep the scheduler job alive meanwhile.
            self.heartbeat().await?;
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
        let facts = facts(&tasks);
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
}
