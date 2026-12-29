//! The scheduler critical section: which SCHEDULED task instances become QUEUED
//! (`_critical_section_enqueue_task_instances`, `SJR:1319-1372`) and the publish of their
//! workloads.
//!
//! One pass runs under the scheduler advisory lock and the pool row locks, reads the current
//! concurrency once, and repeats the ranked candidate query with growing starvation filters
//! (`_select_task_instances_to_queue`, `SJR:750-1035`) until it selects something or the query
//! comes back short.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Postgres, Row, Transaction};

use airflow_config::executor::{CELERY_EXECUTOR_PATH, LOCAL_EXECUTOR_PATH, resolve_executor_name};
use airflow_executor::{BundleInfo, Publisher, TiRef, Workload, WorkloadType, frame, token};

use super::{
    SCHEDULER_LOCK, Scheduler, SchedulerError, insert_event_for, publish_max_retries,
    publish_with_retries,
};
use crate::state::DagFacts;

/// `EXECUTION_STATES` plus `DEFERRED` and `AWAITING_INPUT`
/// (`ti_deps/dependencies_states.py:22-46`): the states counted for the task concurrency limits.
const ACTIVE_STATES: &str = "('running', 'queued', 'deferred', 'awaiting_input')";

/// One pool under the critical section: the total slots (`-1`, unlimited, is stored as
/// `i64::MAX`) and the open ones, like `PoolStats` (`models/pool.py:185-260`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PoolCapacity {
    total: i64,
    free: i64,
}

/// What `_select_task_instances_to_queue` does with one instance against its pool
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

/// The sum of the open slots (`_acquire_pool_capacity`, `SJR:700-745`). An unlimited pool
/// (`slots = -1`, `float("inf")` there) with room makes it effectively infinite, so `max_tis`
/// stays what it was and the integer sum never overflows.
fn total_free_slots(pools: &HashMap<String, PoolCapacity>) -> i64 {
    let mut sum = 0i64;
    for slots in pools.values() {
        if slots.total == i64::MAX {
            if slots.free > 0 {
                return i64::MAX;
            }
        } else {
            sum = sum.saturating_add(slots.free.max(0));
        }
    }
    sum
}

/// The instances 3.4.1 keeps out of the next query after examining them: `starved_pools`,
/// `starved_dags`, `starved_tasks` and `starved_tasks_task_dagrun_concurrency`.
#[derive(Debug, Default)]
struct Starved {
    pools: HashSet<String>,
    dags: HashSet<String>,
    tasks: HashSet<(String, String)>,
    task_runs: HashSet<(String, String, String)>,
}

impl Starved {
    fn counts(&self) -> [usize; 4] {
        [
            self.pools.len(),
            self.dags.len(),
            self.tasks.len(),
            self.task_runs.len(),
        ]
    }

    /// `found_new_filters`: the loop only repeats when one of the sets grew.
    fn grew(&self, before: [usize; 4]) -> bool {
        self.counts()
            .iter()
            .zip(before)
            .any(|(now, then)| *now > then)
    }
}

/// `ConcurrencyMap` (`SJR:230-300`): active instances by run, by task and by task in a run.
#[derive(Debug, Default)]
struct ConcurrencyMap {
    /// Only queued+running: deferred and awaiting_input are parked and hold no worker slot.
    run_active: HashMap<(String, String), i64>,
    /// Every active state, for `max_active_tis_per_dag`.
    task_active: HashMap<(String, String), i64>,
    /// Every active state, for `max_active_tis_per_dagrun`.
    task_run_active: HashMap<(String, String, String), i64>,
}

impl ConcurrencyMap {
    async fn load(tx: &mut Transaction<'_, Postgres>) -> Result<Self, SchedulerError> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            select dag_id, task_id, run_id, state, count(*) as instances
              from task_instance
             where state in {ACTIVE_STATES} and working_set
             group by dag_id, task_id, run_id, state
            "#
        )))
        .fetch_all(&mut **tx)
        .await?;
        let mut map = Self::default();
        for row in &rows {
            let dag_id: String = row.get("dag_id");
            let task_id: String = row.get("task_id");
            let run_id: String = row.get("run_id");
            let state: String = row.get("state");
            let instances: i64 = row.get("instances");
            *map.task_active
                .entry((dag_id.clone(), task_id.clone()))
                .or_default() += instances;
            *map.task_run_active
                .entry((dag_id.clone(), run_id.clone(), task_id))
                .or_default() += instances;
            if state != "deferred" && state != "awaiting_input" {
                *map.run_active.entry((dag_id, run_id)).or_default() += instances;
            }
        }
        Ok(map)
    }

    fn accept(&mut self, candidate: &Candidate) {
        *self
            .run_active
            .entry((candidate.dag_id.clone(), candidate.run_id.clone()))
            .or_default() += 1;
        *self
            .task_active
            .entry((candidate.dag_id.clone(), candidate.task_id.clone()))
            .or_default() += 1;
        *self
            .task_run_active
            .entry((
                candidate.dag_id.clone(),
                candidate.run_id.clone(),
                candidate.task_id.clone(),
            ))
            .or_default() += 1;
    }
}

/// The Dag version a run resolves to, with the hash of its serialized document
/// (`_version_from_dag_run`, `models/dagbag.py:186-207`); the hash keys the facts cache.
#[derive(Debug, Clone)]
struct RunVersion {
    id: Option<String>,
    hash: Option<String>,
}

/// What this pass knows about one run version.
enum RunFacts {
    Loaded(Arc<DagFacts>),
    /// No serialized Dag for the run: 3.4.1 fails its scheduled instances (`SJR:660-675`).
    Missing,
    /// An exception while reading: starve the Dag and try again next pass.
    Unreadable,
}

/// One locked candidate row (`_build_schedulable_tis_query` plus the run bundle metadata).
#[derive(Debug)]
struct Candidate {
    id: String,
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    dag_version_id: String,
    region_index: i32,
    queue: Option<String>,
    /// The task's `executor` setting: `None` is the executor default.
    executor: Option<String>,
    pool: String,
    pool_slots: i64,
    priority_weight: i64,
    context_carrier: Option<Value>,
    /// Re-read after the lock: a row can leave `scheduled` before we lock it.
    state: Option<String>,
    relative_fileloc: Option<String>,
    bundle_name: String,
    max_active_tasks: i64,
    has_task_concurrency_limits: bool,
    run_bundle_version: Option<String>,
    created_version_data: Option<Value>,
    created_bundle_version: Option<String>,
    run_version: RunVersion,
    /// Rendered from the run's pinned `log_template` by `port::workload_log_path`.
    log_path: String,
}

impl Candidate {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.get("id"),
            dag_id: row.get("dag_id"),
            run_id: row.get("run_id"),
            task_id: row.get("task_id"),
            try_number: row.get("try_number"),
            dag_version_id: row.get("dag_version_id"),
            region_index: row.get("region_index"),
            queue: row.get("queue"),
            executor: row.get("executor"),
            pool: row.get("pool"),
            pool_slots: row.get::<Option<i32>, _>("pool_slots").unwrap_or(1).max(1) as i64,
            priority_weight: row.get::<Option<i32>, _>("priority_weight").unwrap_or(1) as i64,
            context_carrier: row.get("context_carrier"),
            state: row.get("state"),
            relative_fileloc: row.get("relative_fileloc"),
            bundle_name: row
                .try_get::<Option<String>, _>("bundle_name")?
                .unwrap_or_default(),
            max_active_tasks: row.get::<i32, _>("max_active_tasks") as i64,
            has_task_concurrency_limits: row.get("has_task_concurrency_limits"),
            run_bundle_version: row.get("run_bundle_version"),
            created_version_data: row
                .try_get::<Option<sqlx::types::Json<Value>>, _>("created_version_data")?
                .map(|data| data.0),
            created_bundle_version: row.get("created_bundle_version"),
            run_version: RunVersion {
                id: row.get("run_version_id"),
                hash: row.get("run_version_hash"),
            },
            log_path: crate::port::workload_log_path(row)?,
        })
    }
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

/// `Pool.slots_stats(lock_rows=True)` inside the critical section: the pool rows locked
/// `NOWAIT` (`None` when another transaction holds them, SQLSTATE `55P03`) and open slots =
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

/// Slots this scheduler's executor occupies: queued+running instances it queued
/// (`executor.slots_occupied`, `base_executor.py:812-815`; `core.parallelism` is per scheduler,
/// `SJR:388,1340-1352`). After a restart the instances of the old job count for it until the
/// orphan adoption hands them over, like 3.4.1's executor that starts empty.
pub(crate) async fn occupied_slots(
    conn: &mut PgConnection,
    job_id: i32,
) -> Result<i64, SchedulerError> {
    let occupied: i64 = sqlx::query_scalar(
        "select count(*) from task_instance \
         where state in ('queued', 'running') and working_set and queued_by_job_id = $1",
    )
    .bind(job_id)
    .fetch_one(conn)
    .await?;
    Ok(occupied)
}

/// One line per pool that can never run its scheduled tasks this pass, instead of 3.4.1's line
/// per task per second (`SJR:855-930`): an unknown pool, or a request above the pool total.
/// Only the instances that can never run are counted.
async fn unqueueable_pool_warnings(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<Vec<String>, SchedulerError> {
    let rows = sqlx::query(
        r#"
        select ti.pool,
               min(p.slots) as total,
               count(*) as scheduled,
               count(*) filter (where greatest(coalesce(ti.pool_slots, 1), 1) > p.slots)
                   as above_total
          from task_instance ti
          left join slot_pool p on p.pool = ti.pool
         where ti.state = 'scheduled' and ti.working_set
         group by ti.pool
        "#,
    )
    .fetch_all(&mut **tx)
    .await?;
    let mut lines = Vec::new();
    for row in &rows {
        let pool: String = row.get("pool");
        let scheduled: i64 = row.get("scheduled");
        let above_total: i64 = row.get("above_total");
        let total: Option<i32> = row.get("total");
        match total {
            None => lines.push(format!(
                "{scheduled} task(s) using non-existent pool {pool} will not be scheduled"
            )),
            Some(total) if above_total > 0 => {
                lines.push(format!(
                    "{above_total} task(s) in pool {pool} request more slots than the pool total {total}; they will not be scheduled"
                ));
            }
            Some(_) => {}
        }
    }
    Ok(lines)
}

/// The ranked batch of schedulable instances (`_build_schedulable_tis_query`, `SJR:1040-1155`)
/// for one starvation-filtered pass: running runs of unpaused Dags with a bundle, under their
/// per-run `max_active_tasks`, in the pools that still have slots, in priority order, locked
/// `SKIP LOCKED` so two schedulers never take the same row.
///
/// The rank is the 3.4.1 window: `row_number` per (dag_id, run_id) over the priority order,
/// kept while it is at most `max_active_tasks`. Only the surviving top batch joins the wide
/// columns (the run, its bundle and version), which keeps the pass under the scale budget.
/// `id` is the stable last key: 3.4.1 leaves ties undefined, the A/B only compares defined ones.
async fn queue_candidates(
    tx: &mut Transaction<'_, Postgres>,
    limit: i64,
    free: &[(String, i64)],
    starved: &Starved,
) -> Result<Vec<Candidate>, SchedulerError> {
    let pools: Vec<String> = starved.pools.iter().cloned().collect();
    let dag_ids: Vec<String> = starved.dags.iter().cloned().collect();
    let task_dags: Vec<String> = starved.tasks.iter().map(|(dag, _)| dag.clone()).collect();
    let task_ids: Vec<String> = starved.tasks.iter().map(|(_, task)| task.clone()).collect();
    let run_dags: Vec<String> = starved
        .task_runs
        .iter()
        .map(|(dag, _, _)| dag.clone())
        .collect();
    let run_runs: Vec<String> = starved
        .task_runs
        .iter()
        .map(|(_, run, _)| run.clone())
        .collect();
    let run_tasks: Vec<String> = starved
        .task_runs
        .iter()
        .map(|(_, _, task)| task.clone())
        .collect();
    let pool_names: Vec<String> = free.iter().map(|(pool, _)| pool.clone()).collect();
    let pool_free: Vec<i64> = free.iter().map(|(_, slots)| *slots).collect();
    let rows = sqlx::query(
        r#"
        with ranked as (
            select ti.id,
                   row_number() over (
                       partition by ti.dag_id, ti.run_id
                       order by -ti.priority_weight, dr.logical_date, ti.region_index, ti.id
                   ) as row_num,
                   d.max_active_tasks as run_max_active_tasks
              from task_instance ti
              join dag d on d.dag_id = ti.dag_id
              join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
              join unnest($3::text[], $4::bigint[]) as p(pool, free) on p.pool = ti.pool
              left join (
                    select dag_id, run_id, count(*) as instances
                      from task_instance
                     where state in ('queued', 'running') and working_set
                     group by dag_id, run_id
              ) run_active on run_active.dag_id = ti.dag_id and run_active.run_id = ti.run_id
             where ti.state = 'scheduled' and ti.working_set
               and dr.state = 'running'
               and not d.is_paused
               and d.bundle_name is not null
               and coalesce(run_active.instances, 0) < d.max_active_tasks
               and greatest(coalesce(ti.pool_slots, 1), 1) <= p.free
               and ti.pool <> all($2::text[])
               and ti.dag_id <> all($5::text[])
               and (ti.dag_id, ti.task_id) not in
                   (select * from unnest($6::text[], $7::text[]))
               and (ti.dag_id, ti.run_id, ti.task_id) not in
                   (select * from unnest($8::text[], $9::text[], $10::text[]))
        ), top as (
            select r.id
              from ranked r
              join task_instance t on t.id = r.id
              join dag_run dr2 on dr2.dag_id = t.dag_id and dr2.run_id = t.run_id
             where r.row_num <= r.run_max_active_tasks
             order by -t.priority_weight, dr2.logical_date, t.region_index, t.id
             limit $1
        )
        select ti.id::text as id, ti.dag_id, ti.run_id, ti.task_id, ti.try_number,
               ti.dag_version_id::text as dag_version_id, ti.region_index, ti.queue,
               ti.executor,
               ti.pool, ti.pool_slots, ti.priority_weight, ti.hostname,
               ti.context_carrier, ti.state,
               dr.logical_date, dr.data_interval_start, dr.data_interval_end,
               dr.run_after,
               d.relative_fileloc, d.bundle_name, d.max_active_tasks,
               d.has_task_concurrency_limits,
               lt.filename as log_template,
               dr.bundle_version as run_bundle_version,
               dv.version_data as created_version_data,
               dv.bundle_version as created_bundle_version,
               run_version.id::text as run_version_id,
               run_version.dag_hash as run_version_hash
          from top
          join task_instance ti on ti.id = top.id
          join dag d on d.dag_id = ti.dag_id
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
          left join dag_version dv on dv.id = dr.created_dag_version_id
          left join log_template lt on lt.id = dr.log_template_id
          left join lateral (
              select v.id, s.dag_hash
                from dag_version v
                join serialized_dag s on s.dag_version_id = v.id
               where v.dag_id = ti.dag_id
                 and (dr.created_dag_version_id is null
                      or coalesce(dr.bundle_version, '') = ''
                      or v.id = dr.created_dag_version_id)
               order by v.version_number desc
               limit 1
          ) run_version on true
         order by -ti.priority_weight, dr.logical_date, ti.region_index, ti.id
         for no key update of ti skip locked
        "#,
    )
    .bind(limit)
    .bind(&pools)
    .bind(&pool_names)
    .bind(&pool_free)
    .bind(&dag_ids)
    .bind(&task_dags)
    .bind(&task_ids)
    .bind(&run_dags)
    .bind(&run_runs)
    .bind(&run_tasks)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(Candidate::from_row)
        .collect::<Result<Vec<_>, sqlx::Error>>()
        .map_err(Into::into)
}

/// `_mark_task_instances_queued` (`SJR:1160-1250`): one update for the whole batch, with the
/// pre-assigned external executor ids read back through `RETURNING`. Only rows that are still
/// `scheduled` change, so a row that moved meanwhile is not queued.
async fn mark_queued(
    tx: &mut Transaction<'_, Postgres>,
    selected: &[Candidate],
    job_id: i32,
) -> Result<HashMap<String, String>, SchedulerError> {
    if selected.is_empty() {
        return Ok(HashMap::new());
    }
    let ids: Vec<uuid::Uuid> = selected.iter().filter_map(|c| c.id.parse().ok()).collect();
    let rows = sqlx::query(
        r#"
        update task_instance
           set state = 'queued', queued_dttm = now(), queued_by_job_id = $2,
               external_executor_id = gen_random_uuid()::text, hostname = '', updated_at = now()
         where id = any($1::uuid[]) and state = 'scheduled' and working_set
        returning id::text as id, external_executor_id
        "#,
    )
    .bind(&ids)
    .bind(job_id)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows
        .iter()
        .map(|row| (row.get("id"), row.get("external_executor_id")))
        .collect())
}

impl Scheduler {
    /// `_critical_section_enqueue_task_instances` (`SJR:1319-1372`): advisory lock, pool
    /// capacity, selection, one batch update to `queued`, then publish after the commit.
    /// Returns how many were queued, and how many of those went back to `scheduled` unsent.
    pub(super) async fn queue_scheduled(&self) -> Result<(usize, usize), SchedulerError> {
        let mut tx = self.pool.begin().await?;
        let locked: bool = sqlx::query_scalar("select pg_try_advisory_xact_lock($1)")
            .bind(SCHEDULER_LOCK)
            .fetch_one(&mut *tx)
            .await?;
        if !locked {
            tx.rollback().await?;
            return Ok((0, 0));
        }
        let Some(selected) = self.select_queued(&mut tx).await? else {
            tx.rollback().await?;
            return Ok((0, 0));
        };
        let external_ids = mark_queued(&mut tx, &selected, self.job_id).await?;
        tx.commit().await?;
        let mut unsent = 0;
        if self.local_executor.is_some() {
            unsent = self.send_queued_local(&selected, &external_ids).await?;
        } else {
            self.publish_queued(&selected, &external_ids).await?;
        }
        Ok((external_ids.len(), unsent))
    }

    /// The selection half of the critical section (`_select_task_instances_to_queue`): pool
    /// capacity, the concurrency map and the starvation loop. `None` when another transaction
    /// holds the pool rows.
    async fn select_queued(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<Option<Vec<Candidate>>, SchedulerError> {
        let Some(mut pools) = pool_capacity(tx).await? else {
            return Ok(None);
        };
        let occupied = occupied_slots(tx, self.job_id).await?;
        let free_slots =
            self.config.parallel_slots - occupied - crate::deadlines::running(&self.callbacks);
        let max_tis = if self.config.max_tis_per_query == 0 {
            free_slots
        } else {
            self.config.max_tis_per_query.min(free_slots)
        };
        if max_tis <= 0 {
            return Ok(Some(Vec::new()));
        }
        // If the pools are full there is no point doing anything.
        let pool_slots_free = total_free_slots(&pools);
        if pool_slots_free == 0 {
            return Ok(Some(Vec::new()));
        }
        let max_tis = max_tis.min(pool_slots_free);

        let mut concurrency = ConcurrencyMap::load(tx).await?;
        let mut starved = Starved::default();
        let mut selected: Vec<Candidate> = Vec::new();
        let mut facts: HashMap<(String, Option<String>), RunFacts> = HashMap::new();
        let mut failed_dags: HashSet<String> = HashSet::new();
        loop {
            let before = starved.counts();
            let free: Vec<(String, i64)> = pools
                .iter()
                .filter(|(_, slots)| slots.free > 0)
                .map(|(pool, slots)| (pool.clone(), slots.free))
                .collect();
            let candidates = queue_candidates(tx, max_tis, &free, &starved).await?;
            let examined = candidates.len();
            for candidate in candidates {
                // The locking read returns the latest row: it may have left `scheduled`.
                if candidate.state.as_deref() != Some("scheduled") {
                    continue;
                }
                let need = candidate.pool_slots;
                match pool_verdict(need, pools.get(&candidate.pool)) {
                    PoolVerdict::Fits => {}
                    PoolVerdict::NoSuchPool => {
                        starved.pools.insert(candidate.pool.clone());
                        continue;
                    }
                    PoolVerdict::PoolFull => {
                        starved.pools.insert(candidate.pool.clone());
                        continue;
                    }
                    PoolVerdict::RequestAboveTotal => {
                        let total = pools
                            .get(&candidate.pool)
                            .map(|slots| slots.total)
                            .unwrap_or(0);
                        println!(
                            "airflow-scheduler: not executing {}.{}: requested pool slots ({need}) are greater than total pool slots: {total} for pool: {}.",
                            candidate.dag_id, candidate.task_id, candidate.pool
                        );
                        starved
                            .tasks
                            .insert((candidate.dag_id.clone(), candidate.task_id.clone()));
                        continue;
                    }
                    PoolVerdict::NotEnoughSlots => {
                        starved
                            .tasks
                            .insert((candidate.dag_id.clone(), candidate.task_id.clone()));
                        continue;
                    }
                }
                let run_key = (candidate.dag_id.clone(), candidate.run_id.clone());
                if concurrency.run_active.get(&run_key).copied().unwrap_or(0)
                    >= candidate.max_active_tasks
                {
                    starved.dags.insert(candidate.dag_id.clone());
                    continue;
                }
                if candidate.has_task_concurrency_limits
                    && !self
                        .task_concurrency_allows(
                            tx,
                            &candidate,
                            &mut concurrency,
                            &mut starved,
                            &mut facts,
                            &mut failed_dags,
                        )
                        .await?
                {
                    continue;
                }
                // `_try_to_load_executor` (`SJR:4608-4664`): a task or callback naming an
                // executor this scheduler does not run is starved (left scheduled), never
                // failed and never published to another executor's queue.
                let executor = match resolve_executor_name(
                    candidate.executor.as_deref(),
                    None,
                    &self.executors,
                ) {
                    Ok(executor) => executor,
                    Err(_) => {
                        println!(
                            "airflow-scheduler: Executor, {}, was not found but a Task or Callback was configured to use it",
                            candidate.executor.as_deref().unwrap_or("None")
                        );
                        starved
                            .tasks
                            .insert((candidate.dag_id.clone(), candidate.task_id.clone()));
                        continue;
                    }
                };
                let runnable = if self.local_executor.is_some() {
                    executor.module_path == LOCAL_EXECUTOR_PATH
                } else {
                    executor.module_path == CELERY_EXECUTOR_PATH
                };
                if !runnable {
                    println!(
                        "airflow-scheduler: executor {} cannot run {}.{} yet; leaving it scheduled",
                        executor.display_name(),
                        candidate.dag_id,
                        candidate.task_id
                    );
                    starved
                        .tasks
                        .insert((candidate.dag_id.clone(), candidate.task_id.clone()));
                    continue;
                }
                if let Some(slots) = pools.get_mut(&candidate.pool) {
                    slots.free -= need;
                }
                concurrency.accept(&candidate);
                selected.push(candidate);
            }
            let done = !selected.is_empty() || examined < max_tis as usize;
            if done || !starved.grew(before) {
                break;
            }
        }

        // The summary reads every scheduled row, so it runs at most once a minute, and a
        // line is printed only when the set changes, never once per pass.
        let due = self
            .last_pool_warning
            .lock()
            .map(|last| last.is_none_or(|at| at.elapsed().as_secs() >= 60))
            .unwrap_or(true);
        if due {
            let lines = unqueueable_pool_warnings(tx).await?;
            let mut warned = self
                .warned_pool_lines
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for line in &lines {
                if !warned.contains(line) {
                    eprintln!("airflow-scheduler: {line}");
                }
            }
            *warned = lines.into_iter().collect();
            if let Ok(mut last) = self.last_pool_warning.lock() {
                *last = Some(std::time::Instant::now());
            }
        }
        Ok(Some(selected))
    }

    /// `_task_concurrency_allows_execution` (`SJR:605-690`): the task-level limits of the Dag
    /// version the run resolved to. The facts are cached by version and hash across passes; a
    /// Dag that cannot be read starves only itself, and a run with no serialized Dag fails its
    /// scheduled instances once (3.4.1 does the same; waiting for ever would hang silently).
    async fn task_concurrency_allows(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        candidate: &Candidate,
        concurrency: &mut ConcurrencyMap,
        starved: &mut Starved,
        facts: &mut HashMap<(String, Option<String>), RunFacts>,
        failed_dags: &mut HashSet<String>,
    ) -> Result<bool, SchedulerError> {
        let key = (candidate.dag_id.clone(), candidate.run_version.id.clone());
        if !facts.contains_key(&key) {
            let resolved = match (
                candidate.run_version.id.as_deref(),
                candidate.run_version.hash.as_deref(),
            ) {
                (Some(version), Some(hash)) => {
                    match self
                        .dag_facts_for(tx, &candidate.dag_id, version, hash)
                        .await
                    {
                        Ok(Some(dag)) => RunFacts::Loaded(dag),
                        Ok(None) => RunFacts::Missing,
                        Err(SchedulerError::DagData(err)) => {
                            println!("airflow-scheduler: skipping {err}");
                            RunFacts::Unreadable
                        }
                        Err(err) => return Err(err),
                    }
                }
                _ => RunFacts::Missing,
            };
            facts.insert(key.clone(), resolved);
        }
        match facts.get(&key) {
            Some(RunFacts::Loaded(dag)) => {
                // 3.4.1 allows a task the serialized Dag does not know (`has_task` check).
                let Some(task) = dag.tasks.get(&candidate.task_id) else {
                    return Ok(true);
                };
                if let Some(limit) = task.max_active_tis_per_dag {
                    let active = concurrency
                        .task_active
                        .get(&(candidate.dag_id.clone(), candidate.task_id.clone()))
                        .copied()
                        .unwrap_or(0);
                    if active >= limit {
                        starved
                            .tasks
                            .insert((candidate.dag_id.clone(), candidate.task_id.clone()));
                        return Ok(false);
                    }
                }
                if let Some(limit) = task.max_active_tis_per_dagrun {
                    let active = concurrency
                        .task_run_active
                        .get(&(
                            candidate.dag_id.clone(),
                            candidate.run_id.clone(),
                            candidate.task_id.clone(),
                        ))
                        .copied()
                        .unwrap_or(0);
                    if active >= limit {
                        starved.task_runs.insert((
                            candidate.dag_id.clone(),
                            candidate.run_id.clone(),
                            candidate.task_id.clone(),
                        ));
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Some(RunFacts::Unreadable) => {
                starved.dags.insert(candidate.dag_id.clone());
                Ok(false)
            }
            Some(RunFacts::Missing) => {
                if failed_dags.insert(candidate.dag_id.clone()) {
                    sqlx::query(
                        "update task_instance set state = 'failed', updated_at = now() \
                         where dag_id = $1 and state = 'scheduled' and working_set",
                    )
                    .bind(&candidate.dag_id)
                    .execute(&mut **tx)
                    .await?;
                    println!(
                        "airflow-scheduler: no serialized Dag for {}; failing its scheduled task instances",
                        candidate.dag_id
                    );
                }
                starved.dags.insert(candidate.dag_id.clone());
                Ok(false)
            }
            None => unreachable!("the facts were just resolved"),
        }
    }

    /// `_executor_to_workloads` + `_enqueue_task_instances_with_queued_state` for the single
    /// Celery executor: build the frames of the queued batch and publish them.
    async fn publish_queued(
        &self,
        selected: &[Candidate],
        external_ids: &HashMap<String, String>,
    ) -> Result<(), SchedulerError> {
        let default_queue = airflow_config::get("operators", "default_queue")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "default".to_string());
        let mut frames = Vec::new();
        let mut labels = Vec::new();
        let mut queues = Vec::new();
        let mut ids = Vec::new();
        for candidate in selected {
            let Some(external_id) = external_ids.get(&candidate.id) else {
                continue;
            };
            let (queue, workload) = self.build_workload(
                candidate,
                &default_queue,
                "sentry_sdk.integrations.celery.CeleryIntegration",
            )?;
            frames.push(frame(&workload, external_id));
            labels.push(format!(
                "{}.{} try={}",
                candidate.dag_id, candidate.task_id, candidate.try_number
            ));
            queues.push(queue);
            ids.push(candidate.id.clone());
        }
        let mut broker_down = false;
        let mut publisher = None;
        // The batch is already `queued`: a database error must not strand the unpublished rest.
        let mut first_error: Option<SchedulerError> = None;
        let mut last_heartbeat = std::time::Instant::now();
        for (((value, label), queue), id) in frames.iter().zip(labels).zip(queues).zip(ids) {
            // Once one publish has used up its retries, do not pay the full cost for the rest of
            // the batch: one cheap attempt each, and a success closes the breaker again.
            let retries = if broker_down {
                0
            } else {
                publish_max_retries()
            };
            let redis_url = self.config.redis_url.as_deref().ok_or_else(|| {
                SchedulerError::Config("redis broker url is not configured".into())
            })?;
            let publisher = publisher.get_or_insert_with(|| Publisher::new(redis_url));
            match publish_with_retries(publisher, &queue, value, retries).await {
                Ok(()) => {
                    broker_down = false;
                    println!("airflow-scheduler: queued {label}");
                }
                Err(err) => {
                    broker_down = true;
                    eprintln!("airflow-scheduler: cannot publish {label}: {err}");
                    if let Err(error) = self.fail_unpublished(&id, &label, &err).await {
                        eprintln!("airflow-scheduler: cannot fail {label}: {error}");
                        first_error.get_or_insert(error);
                    }
                }
            }
            // The publish attempts can take seconds; keep the scheduler job alive meanwhile, but
            // do not pay an UPDATE on the job row for every task of a batch.
            if last_heartbeat.elapsed().as_secs_f64() >= self.heartbeat_secs() {
                if let Err(error) = self.heartbeat().await {
                    eprintln!("airflow-scheduler: heartbeat failed: {error}");
                    first_error.get_or_insert(error);
                }
                last_heartbeat = std::time::Instant::now();
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// A queued task instance whose publish used up its retries.
    async fn fail_unpublished(
        &self,
        id: &str,
        label: &str,
        err: &str,
    ) -> Result<(), SchedulerError> {
        // 3.4.1's `_handle_executor_events` logs the mismatch before turning the
        // executor's FAILED event into `handle_failure`.
        let executor = airflow_config::get("core", "executor")
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "CeleryExecutor".to_string());
        insert_event_for(
            self.pool,
            id,
            "state mismatch",
            &format!(
                "Executor {executor} reported that the task instance {label} finished with state failed, but the task instance's state attribute is queued. Learn more: https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html#task-state-changed-externally"
            ),
        )
        .await?;
        crate::port::handle_attempt_failure(
            self.pool,
            id,
            &["queued"],
            &format!("Task could not be published to the broker ({err})."),
            None,
            None,
        )
        .await?;
        Ok(())
    }

    /// LocalExecutor path: send each workload to the supervisor process over its pipe instead of
    /// publishing to Redis. The transaction that queued the rows is already committed.
    fn build_workload(
        &self,
        candidate: &Candidate,
        default_queue: &str,
        sentry_integration: &str,
    ) -> Result<(String, Workload), SchedulerError> {
        let carrier = candidate
            .context_carrier
            .clone()
            .and_then(|value| value.get("__var").cloned())
            .unwrap_or(Value::Null);
        let queue = candidate
            .queue
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| default_queue.to_string());
        let ti = TiRef {
            id: candidate.id.clone(),
            task_id: candidate.task_id.clone(),
            dag_id: candidate.dag_id.clone(),
            run_id: candidate.run_id.clone(),
            try_number: candidate.try_number as i64,
            dag_version_id: candidate.dag_version_id.clone(),
            map_index: candidate.region_index as i64,
            hostname: Some(String::new()),
            context_carrier: Some(carrier),
            queue: queue.clone(),
            pool_slots: candidate.pool_slots,
            priority_weight: candidate.priority_weight,
        };
        let workload = Workload {
            token: token(&ti, self.config.task_queued_timeout_secs.max(1.0) as i64)
                .map_err(SchedulerError::Workload)?,
            dag_rel_path: candidate.relative_fileloc.clone().unwrap_or_default(),
            bundle_info: BundleInfo {
                name: candidate.bundle_name.clone(),
                version: candidate.run_bundle_version.clone(),
                version_data: resolved_version_data(
                    candidate.run_bundle_version.as_deref(),
                    candidate.created_bundle_version.as_deref(),
                    candidate.created_version_data.clone(),
                ),
            },
            log_path: Some(candidate.log_path.clone()),
            ti,
            sentry_integration: sentry_integration.to_string(),
            type_: WorkloadType::ExecuteTask,
        };
        Ok((queue, workload))
    }

    async fn send_queued_local(
        &self,
        selected: &[Candidate],
        external_ids: &HashMap<String, String>,
    ) -> Result<usize, SchedulerError> {
        let mut unsent = 0;
        // The batch is already `queued`: a database error must not strand the unsent rest.
        let mut first_error: Option<SchedulerError> = None;
        let default_queue = airflow_config::get("operators", "default_queue")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "default".to_string());
        let mut last_heartbeat = std::time::Instant::now();
        for candidate in selected {
            let Some(external_id) = external_ids.get(&candidate.id) else {
                continue;
            };
            let (_queue, workload) = self.build_workload(candidate, &default_queue, "")?;
            let label = format!(
                "{}.{} try={}",
                candidate.dag_id, candidate.task_id, candidate.try_number
            );
            let inbound = airflow_worker::local::Inbound {
                external_id: external_id.clone(),
                workload: serde_json::to_value(&workload)
                    .map_err(|err| SchedulerError::Config(err.to_string()))?,
            };
            let send_result = self
                .local_executor
                .as_ref()
                .expect("local executor")
                .send(&inbound);
            match send_result {
                Ok(()) => {
                    println!("airflow-scheduler: queued {label}");
                }
                Err(err) => {
                    eprintln!("airflow-scheduler: cannot send {label}: {err}");
                    if let Some(executor) = &self.local_executor
                        && executor.is_fatal()
                    {
                        return Err(err);
                    }
                    let message = err.to_string();
                    if message.contains("queue is full") {
                        match sqlx::query(
                            "update task_instance set state = 'scheduled', queued_dttm = null, queued_by_job_id = null, scheduled_dttm = now(), updated_at = now() where id = $1::uuid and state = 'queued' and working_set",
                        )
                        .bind(&candidate.id)
                        .execute(self.pool)
                        .await
                        {
                            Ok(_) => unsent += 1,
                            Err(error) => {
                                eprintln!("airflow-scheduler: cannot requeue {label}: {error}");
                                first_error.get_or_insert(error.into());
                            }
                        }
                    } else if let Err(error) = crate::port::handle_attempt_failure(
                        self.pool,
                        &candidate.id,
                        &["queued"],
                        &format!("Task could not be sent to the local executor ({err})."),
                        None,
                        None,
                    )
                    .await
                    {
                        eprintln!("airflow-scheduler: cannot fail {label}: {error}");
                        first_error.get_or_insert(error.into());
                    }
                }
            }
            if last_heartbeat.elapsed().as_secs_f64() >= self.heartbeat_secs() {
                if let Err(error) = self.heartbeat().await {
                    eprintln!("airflow-scheduler: heartbeat failed: {error}");
                    first_error.get_or_insert(error);
                }
                last_heartbeat = std::time::Instant::now();
            }
        }
        first_error.map_or(Ok(unsent), Err)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use serde_json::json;
    use sqlx::PgPool;

    use super::*;
    use crate::port::SchedulerConfig;

    fn capacity(total: i64, free: i64) -> PoolCapacity {
        PoolCapacity { total, free }
    }

    #[test]
    fn a_task_never_overfills_its_pool() {
        assert_eq!(pool_verdict(2, Some(&capacity(3, 2))), PoolVerdict::Fits);
        // More slots than the pool has at all: starved, whatever is free.
        assert_eq!(
            pool_verdict(2, Some(&capacity(1, 1))),
            PoolVerdict::RequestAboveTotal
        );
        // Two slots needed, one free: the pool must not go over its limit.
        assert_eq!(
            pool_verdict(2, Some(&capacity(3, 1))),
            PoolVerdict::NotEnoughSlots
        );
        assert_eq!(
            pool_verdict(1, Some(&capacity(3, 0))),
            PoolVerdict::PoolFull
        );
        assert_eq!(pool_verdict(1, None), PoolVerdict::NoSuchPool);
        // An unlimited pool (`slots = -1`) fits any finite request.
        assert_eq!(
            pool_verdict(4, Some(&capacity(i64::MAX, i64::MAX))),
            PoolVerdict::Fits
        );
    }

    #[test]
    fn an_unlimited_pool_keeps_max_tis_finite() {
        let mut pools = HashMap::new();
        pools.insert("unlimited".to_string(), capacity(i64::MAX, i64::MAX));
        pools.insert("small".to_string(), capacity(2, 2));
        assert_eq!(total_free_slots(&pools), i64::MAX);
        // max_tis stays finite: the query limit is not an overflowed sum.
        assert_eq!(16i64.min(total_free_slots(&pools)), 16);
        pools.insert("full".to_string(), capacity(4, 0));
        assert_eq!(total_free_slots(&pools), i64::MAX);
        pools.remove("unlimited");
        assert_eq!(total_free_slots(&pools), 2);
    }

    #[test]
    fn version_data_only_for_a_pinned_run_on_the_same_bundle_version() {
        let data = json!({"files": ["d.py"]});
        assert_eq!(
            resolved_version_data(Some("v"), Some("v"), Some(data.clone())),
            Some(data.clone())
        );
        // A code-only re-parse can move the version's bundle on; the run stays pinned.
        assert_eq!(
            resolved_version_data(Some("v"), Some("other"), Some(data.clone())),
            None
        );
        // An unpinned run follows the latest bundle and ships no manifest.
        assert_eq!(resolved_version_data(None, Some("v"), Some(data)), None);
        assert_eq!(resolved_version_data(Some("v"), Some("v"), None), None);
    }

    #[test]
    fn starving_filters_are_counted_per_set() {
        let mut starved = Starved::default();
        let before = starved.counts();
        assert!(!starved.grew(before));
        starved.dags.insert("d".to_string());
        assert_eq!(starved.counts(), [0, 1, 0, 0]);
        assert!(starved.grew(before));
        assert!(!starved.grew(starved.counts()));
    }

    fn scheduler_at(pool: &'static PgPool) -> Scheduler {
        let mut config = SchedulerConfig::from_config().expect("config");
        config.redis_url = None;
        config.parallel_slots = 32;
        config.max_tis_per_query = 16;
        Scheduler {
            pool,
            job_id: 0,
            config,
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            warned_asset_timetables: Mutex::new(HashSet::new()),
            partition_unreachable_seen: Mutex::new(HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(HashMap::new()),
            effective: Mutex::new(HashMap::new()),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            not_ported: Default::default(),
            result_source: crate::executor_events::ResultSource::Metadata,
            executors: airflow_config::executor::parse_executor_names("CeleryExecutor", false)
                .expect("valid executor config"),
            local_executor: None,
            callbacks: Default::default(),
            warned_pool_lines: Mutex::new(HashSet::new()),
            last_pool_warning: Mutex::new(None),
        }
    }

    /// One scratch database for the whole selection: pool capacity by `sum(pool_slots)`, the
    /// per-scheduler occupied count, and the limits of a run (per-run max_active_tasks, task
    /// limits from the run's Dag version, paused Dag, queued run, missing serialized Dag).
    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn the_selection_caps_runs_pools_and_tasks() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect(
            "AIRFLOW_SCHEDULER_DSN (a PostgreSQL server, never the Airflow installation DSN)",
        );
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
        let pool: &'static PgPool = Box::leak(Box::new(scratch.pool().clone()));
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}');
            insert into slot_pool (pool, slots, description, include_deferred, team_name)
            values ('default_pool', 8, '', false, null),
                   ('deferred_pool', 4, '', true, null),
                   ('plain_pool', 4, '', false, null),
                   ('loop_pool', 8, '', false, null);
            insert into job (id, dag_id, state, job_type, start_date, latest_heartbeat,
                             executor_class, hostname, unixname)
            values (101, null, 'running', 'SchedulerJob', now(), now(), 'x', 'h', 'u'),
                   (102, null, 'running', 'SchedulerJob', now(), now(), 'x', 'h', 'u');

            insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                             bundle_name, fileloc, timetable_type, partition_mapper_info,
                             max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, has_import_errors, fail_fast,
                             timetable_asset_gated)
            values
              ('run_cap', false, false, false, false, 'dags-folder', '/dags/d.py',
               'airflow.timetables.simple.NullTimetable', '[]', 1, 16, 0, false, false, false, false),
              ('paused', true, false, false, false, 'dags-folder', '/dags/d.py',
               'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, false, false, false, false),
              ('queued_run', false, false, false, false, 'dags-folder', '/dags/d.py',
               'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, false, false, false, false),
              ('task_limits', false, false, false, false, 'dags-folder', '/dags/d.py',
               'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, true, false, false, false),
              ('missing_version', false, false, false, false, 'dags-folder', '/dags/d.py',
               'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, true, false, false, false),
              ('loop', false, false, false, false, 'dags-folder', '/dags/d.py',
               'airflow.timetables.simple.NullTimetable', '[]', 32, 16, 0, true, false, false, false);

            insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
            values ('00000000-0000-4000-8000-000000000001'::uuid, 1, 'task_limits', 'dags-folder', now(), now()),
                   ('00000000-0000-4000-8000-000000000002'::uuid, 1, 'missing_version', 'dags-folder', now(), now()),
                   ('00000000-0000-4000-8000-000000000003'::uuid, 1, 'loop', 'dags-folder', now(), now());
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            values (gen_random_uuid(), 'task_limits',
                    '{"dag": {"tasks": [{"__var": {"task_id": "per_dag", "max_active_tis_per_dag": 1}}, {"__var": {"task_id": "per_run", "max_active_tis_per_dagrun": 1}}, {"__var": {"task_id": "free"}}]}}',
                    now(), now(), 'hash1', '00000000-0000-4000-8000-000000000001'::uuid),
                   (gen_random_uuid(), 'loop',
                    '{"dag": {"tasks": [{"__var": {"task_id": "blocked", "max_active_tis_per_dag": 1}}]}}',
                    now(), now(), 'hash3', '00000000-0000-4000-8000-000000000003'::uuid);

            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                                 created_dag_version_id)
            values
              (nextval('dag_run_id_seq'), 'run_cap', 'run_a', 'manual', now(), 'running', '2026-01-01', null),
              (nextval('dag_run_id_seq'), 'run_cap', 'run_b', 'manual', now(), 'running', '2026-01-02', null),
              (nextval('dag_run_id_seq'), 'run_cap', 'run_c', 'manual', now(), 'running', '2026-01-03', null),
              (nextval('dag_run_id_seq'), 'paused', 'run_1', 'manual', now(), 'running', '2026-01-01', null),
              (nextval('dag_run_id_seq'), 'queued_run', 'run_1', 'manual', now(), 'queued', '2026-01-01', null),
              (nextval('dag_run_id_seq'), 'task_limits', 'run_a', 'manual', now(), 'running', '2026-01-01',
               '00000000-0000-4000-8000-000000000001'::uuid),
              (nextval('dag_run_id_seq'), 'task_limits', 'run_b', 'manual', now(), 'running', '2026-01-02',
               '00000000-0000-4000-8000-000000000001'::uuid),
              (nextval('dag_run_id_seq'), 'missing_version', 'run_1', 'manual', now(), 'running', '2026-01-01',
               '00000000-0000-4000-8000-000000000002'::uuid),
              (nextval('dag_run_id_seq'), 'loop', 'run_1', 'manual', now(), 'running', '2025-12-31',
               '00000000-0000-4000-8000-000000000003'::uuid);

            insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                                       try_number, max_tries, pool, pool_slots, queue, state,
                                       working_set, priority_weight, queued_by_job_id)
            values
              -- run cap: run_a is full, run_b can queue; run_c has two scheduled and cap 1.
              ('00000000-0000-4000-8000-000000000101'::uuid, 'only', 'run_cap', 'run_a', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'running', true, 1, 101),
              ('00000000-0000-4000-8000-000000000102'::uuid, 'only', 'run_cap', 'run_b', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              ('00000000-0000-4000-8000-000000000103'::uuid, 'low', 'run_cap', 'run_c', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              ('00000000-0000-4000-8000-000000000104'::uuid, 'high', 'run_cap', 'run_c', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 9, null),
              -- a paused Dag and a queued run never queue.
              ('00000000-0000-4000-8000-000000000105'::uuid, 'parked', 'paused', 'run_1', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              ('00000000-0000-4000-8000-000000000106'::uuid, 'waiting', 'queued_run', 'run_1', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              -- task limits: one per Dag, one per run, one free.
              ('00000000-0000-4000-8000-000000000107'::uuid, 'per_dag', 'task_limits', 'run_a', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'running', true, 1, 101),
              ('00000000-0000-4000-8000-000000000108'::uuid, 'per_dag', 'task_limits', 'run_b', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              ('00000000-0000-4000-8000-000000000109'::uuid, 'per_run', 'task_limits', 'run_a', '00000000-0000-0000-0000-000000000000'::uuid, 0, 1, 0, 'default_pool', 1, 'default', 'running', true, 1, 101),
              ('00000000-0000-4000-8000-000000000110'::uuid, 'per_run', 'task_limits', 'run_a', '00000000-0000-0000-0000-000000000000'::uuid, 1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              ('00000000-0000-4000-8000-000000000111'::uuid, 'free', 'task_limits', 'run_b', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              -- no serialized Dag for the run: its scheduled instances fail.
              ('00000000-0000-4000-8000-000000000112'::uuid, 'orphan', 'missing_version', 'run_1', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'default_pool', 1, 'default', 'scheduled', true, 1, null),
              -- pool occupancy: two slots used in default_pool by job 101 (sum, not count).
              ('00000000-0000-4000-8000-000000000113'::uuid, 'filler', 'run_cap', 'run_a', '00000000-0000-0000-0000-000000000000'::uuid, 1, 1, 0, 'default_pool', 2, 'default', 'queued', true, 0, 101),
              -- deferred: counted only by an include_deferred pool.
              ('00000000-0000-4000-8000-000000000114'::uuid, 'parked', 'run_cap', 'run_a', '00000000-0000-0000-0000-000000000000'::uuid, 2, 1, 0, 'deferred_pool', 3, 'default', 'deferred', true, 0, 101),
              ('00000000-0000-4000-8000-000000000115'::uuid, 'parked', 'run_cap', 'run_a', '00000000-0000-0000-0000-000000000000'::uuid, 3, 1, 0, 'plain_pool', 3, 'default', 'deferred', true, 0, 101);
            -- Twenty blocked instances of one task (limit 1, one already running) at a higher
            -- priority than everything else: max_tis is 16, so a single query examines only
            -- them and the loop has to starve the task before the others can be selected.
            insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                                       try_number, max_tries, pool, pool_slots, queue, state,
                                       working_set, priority_weight)
            select gen_random_uuid(), 'blocked', 'loop', 'run_1',
                   '00000000-0000-0000-0000-000000000000'::uuid, i, 1, 0, 'loop_pool', 1,
                   'default', 'scheduled', true, 100
            from generate_series(0, 19) i;
            insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                                       try_number, max_tries, pool, pool_slots, queue, state,
                                       working_set, priority_weight)
            values (gen_random_uuid(), 'blocked', 'loop', 'run_1',
                    '00000000-0000-0000-0000-000000000000'::uuid, 20, 1, 0, 'loop_pool', 1,
                    'default', 'running', true, 100);
            -- every instance of a real run carries a Dag version.
            update task_instance set dag_version_id = '00000000-0000-4000-8000-000000000001'::uuid;
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");

        // A hung lock must fail the test, not wait for the suite's timeout.
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            let scheduler = scheduler_at(pool);
            let mut tx = pool.begin().await.expect("transaction");

            let pools = pool_capacity(&mut tx)
                .await
                .expect("capacity")
                .expect("free");
            // 8 - (1 + 2 + 1 + 1): the running instances and the queued two-slot filler;
            // deferred is not counted in a pool that does not include it, and counted by the
            // one that does.
            assert_eq!(pools["default_pool"], capacity(8, 3));
            assert_eq!(pools["deferred_pool"], capacity(4, 1));
            assert_eq!(pools["plain_pool"], capacity(4, 4));

            // core.parallelism is per scheduler: only this job's instances occupy slots.
            assert_eq!(occupied_slots(&mut tx, 101).await.expect("occupied"), 4);
            assert_eq!(occupied_slots(&mut tx, 102).await.expect("occupied"), 0);

            let selected = scheduler
                .select_queued(&mut tx)
                .await
                .expect("selection")
                .expect("pool rows are free");
            let queued: Vec<(&str, &str, &str, i64)> = selected
                .iter()
                .map(|c| {
                    (
                        c.dag_id.as_str(),
                        c.run_id.as_str(),
                        c.task_id.as_str(),
                        c.pool_slots,
                    )
                })
                .collect();
            assert_eq!(
                queued,
                [
                    // run_c queues only its highest priority; run_b is not at the run cap.
                    ("run_cap", "run_c", "high", 1),
                    ("run_cap", "run_b", "only", 1),
                    // the task limits starve per Dag and per run, the free task goes.
                    ("task_limits", "run_b", "free", 1),
                ]
            );

            let failed: Option<String> = sqlx::query_scalar(
                "select state from task_instance where dag_id = 'missing_version'",
            )
            .fetch_one(&mut *tx)
            .await
            .expect("the orphan instance");
            assert_eq!(failed.as_deref(), Some("failed"));
            tx.rollback().await.expect("rollback");
        })
        .await
        .expect("the database test timed out");
    }
}
