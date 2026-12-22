//! Per-run scheduling: the locked decision path of `_schedule_dag_run`.
//!
//! Sources: `jobs/scheduler_job_runner.py:3300-3400` (per-run error isolation and DagRun
//! timeout), `models/dagrun.py:1310-1500` (`update_state`), `:1506-1544`
//! (`task_instance_scheduling_decisions`), `:1745-1865` (`_get_ready_tis`), `:2687-2800`
//! (`schedule_tis`), and `ti_deps/deps/{prev_dagrun,not_previously_skipped}_dep.py`.
//!
//! Every pass takes the `dag_run` row with `FOR UPDATE SKIP LOCKED`, decides, and writes with
//! state-checked updates, so two schedulers (or a worker through the Execution API) can never
//! double-apply a decision.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Postgres, Row, Transaction};

use crate::port::{Scheduler, SchedulerError, run_json, ti_json};
use crate::state::{self, RunVerdict, TaskFacts};

/// `(relative_fileloc, bundle_name, has_success_callback, has_failure_callback)`.
type DagCallbackRow = (Option<String>, Option<String>, Option<bool>, Option<bool>);

/// Warning type owned by the Rust scheduler; the dag-processor's `_update_dag_warnings`
/// only deletes its own four types, so this row survives a Dag reparse.
pub const WARNING_TYPE: &str = "scheduler unsupported feature";

/// `State.finished`: a TI in one of these no longer owes work.
fn is_finished(state: Option<&str>) -> bool {
    matches!(
        state,
        Some("success" | "failed" | "skipped" | "upstream_failed" | "removed")
    )
}

/// `(state, deadlock check allowed, max_active_tis_per_dag, max_active_tis_per_dagrun)`.
type UnfinishedTi = (Option<String>, bool, Option<i64>, Option<i64>);

/// `(task_instance.id, state, retry_at)` of one `(task_id, region_index)`.
type TiRow = (String, Option<String>, Option<DateTime<Utc>>);

/// One state-checked action for a TI, applied after the whole run was evaluated.
struct ReadyTi {
    id: String,
    task_id: String,
    old_state: Option<String>,
    action: ReadyAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadyAction {
    Schedule,
    UpstreamFailed,
    Skipped,
}

#[derive(Default)]
struct ReadyOutcome {
    ready: Vec<ReadyTi>,
    /// A dependency wrote a state this pass (`changed_tis`).
    changed: bool,
    /// Some unfinished TI can still progress (`_are_premature_tis`).
    runnable: bool,
    unfinished: Vec<UnfinishedTi>,
    leaf_states: Vec<Option<String>>,
}

impl Scheduler {
    /// The parsed facts of a Dag: from the bounded cache when the stored version and hash
    /// match, otherwise read once and cached. Only [`DagFacts`] is kept, never the raw document.
    pub(super) async fn dag_facts(
        &self,
        dag_id: &str,
    ) -> Result<Option<std::sync::Arc<crate::state::DagFacts>>, SchedulerError> {
        let row = sqlx::query(
            "select dag_version_id::text as version, dag_hash, data \
             from serialized_dag where dag_id = $1",
        )
        .bind(dag_id)
        .fetch_optional(self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        // A compressed row stays JSON null here: treat it as missing, never as an empty Dag.
        let data: Option<Value> = row.try_get("data")?;
        let Some(data) = data.filter(|value| {
            !value.is_null() && !value.get("dag").unwrap_or(&Value::Null).is_null()
        }) else {
            return Ok(None);
        };
        let version: String = row.get("version");
        let hash: String = row.get("dag_hash");

        // Effective task settings, shared with the rest of the scheduler and keyed like the
        // facts; retries, trigger rules and past-dependency flags come from it, never from a
        // second parse of the raw task payload.
        let tasks = {
            let mut cache = self
                .effective
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match super::effective_cached(&cache, dag_id, &version, &hash)
                .map(std::sync::Arc::clone)
            {
                Some(tasks) => tasks,
                None => {
                    let tasks = std::sync::Arc::new(
                        airflow_dags::task_settings::DagTasks::from_data(&data),
                    );
                    cache.insert(
                        dag_id.to_string(),
                        (version.clone(), hash.clone(), tasks.clone()),
                    );
                    tasks
                }
            }
        };

        if let Some(facts) = self
            .dag_cache
            .lock()
            .expect("dag cache")
            .get(dag_id, &version, &hash)
        {
            return Ok(Some(facts));
        }
        let facts = std::sync::Arc::new(crate::state::DagFacts::from_tasks(
            &tasks,
            data.get("dag").unwrap_or(&Value::Null),
        ));
        self.dag_cache
            .lock()
            .expect("dag cache")
            .insert(dag_id, version, hash, facts.clone());
        Ok(Some(facts))
    }

    /// Plain version reconcile once per pass: changed, rewritten or deleted Dags leave the cache.
    pub(super) async fn reconcile_dag_cache(&self) -> Result<(), SchedulerError> {
        let dag_ids = self.dag_cache.lock().expect("dag cache").dag_ids();
        if dag_ids.is_empty() {
            return Ok(());
        }
        let rows = sqlx::query(
            "select dag_id, dag_version_id::text, dag_hash from serialized_dag where dag_id = any($1)",
        )
        .bind(&dag_ids)
        .fetch_all(self.pool)
        .await?;
        let current: Vec<(String, String, String)> = rows
            .iter()
            .map(|row| {
                (
                    row.get("dag_id"),
                    row.get("dag_version_id"),
                    row.get("dag_hash"),
                )
            })
            .collect();
        self.dag_cache
            .lock()
            .expect("dag cache")
            .reconcile(&current);
        Ok(())
    }

    /// `_schedule_dag_run` for one run: lock the row, then timeout, dependencies, run state and
    /// `schedule_tis` in one transaction. Errors roll back and put the run in backoff.
    pub(super) async fn schedule_run(
        &self,
        dag_id: &str,
        run_id: &str,
    ) -> Result<usize, SchedulerError> {
        let key = format!("{dag_id}.{run_id}");
        if self.in_backoff(&key) {
            return Ok(0);
        }
        let mut tx = self.pool.begin().await?;
        let locked: Option<i32> = sqlx::query_scalar(
            "select id from dag_run where dag_id = $1 and run_id = $2 and state = 'running' \
             for update skip locked",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await?;
        if locked.is_none() {
            tx.rollback().await?;
            return Ok(0);
        }
        let outcome: Result<usize, SchedulerError> = async {
            let Some(facts) = self.dag_facts(dag_id).await? else {
                return Err(SchedulerError::MissingDag(dag_id.to_string()));
            };
            if facts.fail_fast {
                // The real fail_fast lands with the executor integration (PR3); until then
                // the Dag must not fail silently.
                self.warn_unsupported(&mut tx, dag_id, "", "fail_fast")
                    .await?;
            }
            if self
                .handle_run_timeout(&mut tx, dag_id, run_id, &facts)
                .await?
            {
                return Ok(1);
            }
            let ready = self.get_ready(&mut tx, dag_id, run_id, &facts).await?;
            let actions = self
                .update_run_state(&mut tx, dag_id, run_id, &ready)
                .await?;
            if actions == 0 {
                return self.schedule_tis(&mut tx, dag_id, &facts, &ready).await;
            }
            Ok(actions)
        }
        .await;
        match outcome {
            Ok(actions) => {
                tx.commit().await?;
                self.clear_backoff(&key);
                Ok(actions)
            }
            Err(err) => {
                let _ = tx.rollback().await;
                self.record_failure(&key);
                Err(err)
            }
        }
    }

    fn in_backoff(&self, key: &str) -> bool {
        self.run_failures
            .lock()
            .expect("run failures")
            .get(key)
            .is_some_and(|(_, until)| *until > std::time::Instant::now())
    }

    fn record_failure(&self, key: &str) {
        let mut failures = self.run_failures.lock().expect("run failures");
        let count = failures.get(key).map(|(count, _)| *count + 1).unwrap_or(1);
        let backoff = std::time::Duration::from_secs((5u64 << count.min(3)).min(60));
        failures.insert(
            key.to_string(),
            (count, std::time::Instant::now() + backoff),
        );
    }

    fn clear_backoff(&self, key: &str) {
        self.run_failures.lock().expect("run failures").remove(key);
    }

    /// `_schedule_dag_run`'s DagRun timeout: fail the run and skip what is unfinished.
    async fn handle_run_timeout(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        facts: &crate::state::DagFacts,
    ) -> Result<bool, SchedulerError> {
        let Some(timeout) = facts.dagrun_timeout_secs else {
            return Ok(false);
        };
        let start: Option<DateTime<Utc>> =
            sqlx::query_scalar("select start_date from dag_run where dag_id = $1 and run_id = $2")
                .bind(dag_id)
                .bind(run_id)
                .fetch_one(&mut **tx)
                .await?;
        let Some(start) = start else { return Ok(false) };
        let deadline = start + chrono::Duration::microseconds((timeout * 1_000_000.0) as i64);
        if deadline >= Utc::now() {
            return Ok(false);
        }
        let updated = sqlx::query(
            "update dag_run set state = 'failed', end_date = now() \
             where dag_id = $1 and run_id = $2 and state = 'running'",
        )
        .bind(dag_id)
        .bind(run_id)
        .execute(&mut **tx)
        .await?
        .rows_affected();
        if updated == 0 {
            return Ok(false);
        }
        sqlx::query(
            r#"
            update task_instance
               set state = 'skipped', end_date = now(),
                   duration = case when start_date is not null
                                   then extract(epoch from (now() - start_date)) end
             where dag_id = $1 and run_id = $2 and working_set
               and (state is null or state not in
                    ('success', 'failed', 'skipped', 'removed', 'upstream_failed'))
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .execute(&mut **tx)
        .await?;
        println!("airflow-scheduler: run {run_id} of {dag_id} timed out");
        self.produce_dag_callback(tx, dag_id, run_id, true, "timed_out")
            .await?;
        Ok(true)
    }

    /// `_get_ready_tis` + the parts of `task_instance_scheduling_decisions` the port needs.
    async fn get_ready(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        facts: &crate::state::DagFacts,
    ) -> Result<ReadyOutcome, SchedulerError> {
        let mut outcome = ReadyOutcome::default();
        let rows = sqlx::query(
            r#"
            select id::text as id, task_id, region_index, state, retry_at
              from task_instance
             where dag_id = $1 and run_id = $2 and working_set
             order by task_id, region_index
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(&mut **tx)
        .await?;

        // `_filter_tis_and_exclude_removed`: a TI whose task left the Dag becomes removed.
        let known: Vec<String> = facts.tasks.keys().cloned().collect();
        outcome.changed |= sqlx::query(
            "update task_instance set state = 'removed' \
             where dag_id = $1 and run_id = $2 and working_set \
               and state is distinct from 'removed' and task_id <> all($3)",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(&known)
        .execute(&mut **tx)
        .await?
        .rows_affected()
            > 0;

        let mut by_task: HashMap<String, Vec<Option<String>>> = HashMap::new();
        let mut ids: HashMap<(String, i32), TiRow> = HashMap::new();
        for row in &rows {
            let task_id: String = row.get("task_id");
            if !facts.tasks.contains_key(&task_id) {
                continue;
            }
            let region: i32 = row.get("region_index");
            let state: Option<String> = row.get("state");
            by_task
                .entry(task_id.clone())
                .or_default()
                .push(state.clone());
            ids.insert(
                (task_id, region),
                (row.get("id"), state, row.get("retry_at")),
            );
        }

        // Plain version reconcile: a task added to the Dag after the run started has no TI row,
        // and without one its downstream would wait forever. The document is re-read only in
        // this rare case and filtered to the missing tasks, so the cache keeps parsed facts
        // only; `create_task_instances` itself is reused untouched.
        let missing: Vec<&str> = facts
            .order
            .iter()
            .filter(|task_id| !by_task.contains_key(*task_id))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            let row = sqlx::query(
                "select dag_version_id::text as version, data from serialized_dag where dag_id = $1",
            )
            .bind(dag_id)
            .fetch_optional(&mut **tx)
            .await?;
            let data: Option<Value> = match &row {
                Some(row) => row.try_get("data")?,
                None => None,
            };
            let version: Option<String> = match &row {
                Some(row) => row.try_get("version")?,
                None => None,
            };
            if let (Some(mut data), Some(version)) = (data, version) {
                if let Some(tasks) = data
                    .get_mut("dag")
                    .and_then(|dag| dag.get_mut("tasks"))
                    .and_then(Value::as_array_mut)
                {
                    tasks.retain(|item| {
                        item.get("__var")
                            .and_then(|task| task.get("task_id"))
                            .and_then(Value::as_str)
                            .is_some_and(|task_id| missing.contains(&task_id))
                    });
                }
                let run = sqlx::query(
                    "select logical_date, context_carrier from dag_run where dag_id = $1 and run_id = $2",
                )
                .bind(dag_id)
                .bind(run_id)
                .fetch_one(&mut **tx)
                .await?;
                let logical_date: Option<DateTime<Utc>> = run.get("logical_date");
                let carrier: Option<Value> = run.try_get("context_carrier")?;
                let carrier = carrier
                    .and_then(|value| value.get("__var").cloned())
                    .unwrap_or(Value::Null);
                match airflow_dags::dags_write::create_task_instances(
                    tx,
                    dag_id,
                    run_id,
                    &version,
                    &data,
                    logical_date,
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
                    }
                }
            }
        }

        // `ReadyToRescheduleDep`: one grouped read for the whole run.
        let reschedule: HashMap<(String, i32), DateTime<Utc>> = sqlx::query(
            r#"
            select ti.task_id, ti.region_index, max(tr.reschedule_date) as at
              from task_instance ti
              join task_reschedule tr on tr.ti_id = ti.id
             where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set
               and ti.state = 'up_for_reschedule'
             group by ti.task_id, ti.region_index
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(&mut **tx)
        .await?
        .iter()
        .filter_map(|row| {
            let at: Option<DateTime<Utc>> = row.get("at");
            at.map(|at| ((row.get("task_id"), row.get("region_index")), at))
        })
        .collect();

        // Previous run states (`PrevDagrunDep`), one query for the whole run and only when a
        // task needs them: catchup Dags use the previous scheduled run, others the previous run.
        let previous = if facts.tasks.values().any(|task| task.depends_on_past) {
            let rows = sqlx::query(
                r#"
                with prev as (
                    select run_id from dag_run
                     where dag_id = $1
                       and logical_date < (select logical_date from dag_run
                                            where dag_id = $1 and run_id = $2)
                       and (not $3::boolean or run_type <> 'manual')
                     order by logical_date desc
                     limit 1
                )
                select ti.task_id, ti.state
                  from prev left join task_instance ti
                    on ti.dag_id = $1 and ti.run_id = prev.run_id and ti.working_set
                "#,
            )
            .bind(dag_id)
            .bind(run_id)
            .bind(facts.catchup)
            .fetch_all(&mut **tx)
            .await?;
            if rows.is_empty() {
                None
            } else {
                let mut states: HashMap<String, Vec<Option<String>>> = HashMap::new();
                for row in &rows {
                    let task_id: String = row.get("task_id");
                    if !task_id.is_empty() {
                        states.entry(task_id).or_default().push(row.get("state"));
                    }
                }
                Some(states)
            }
        } else {
            None
        };

        // `skipmixin_key` XComs of the run, one query.
        let skip: HashMap<String, Value> = sqlx::query(
            r#"
            select ti.task_id, ti.region_index, x.value
              from xcom_v2 x
              join task_instance ti on ti.id = x.task_instance_id
             where ti.dag_id = $1 and ti.run_id = $2 and x.key = 'skipmixin_key'
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(&mut **tx)
        .await?
        .iter()
        .filter_map(|row| {
            let value: Option<Value> = row.get("value");
            value.map(|value| (row.get::<String, _>("task_id"), value))
        })
        .collect();

        let now = Utc::now();
        for ((task_id, region), (id, old_state, retry_at)) in &ids {
            let Some(task) = facts.tasks.get(task_id) else {
                continue;
            };
            if is_finished(old_state.as_deref()) {
                continue;
            }
            let scheduleable = airflow_readiness::is_scheduleable(old_state.as_deref());
            let mut retry_at = *retry_at;
            let mut retry_pending = false;
            if scheduleable && old_state.as_deref() == Some("up_for_retry") {
                if retry_at.is_none() {
                    let base: Option<DateTime<Utc>> = sqlx::query_scalar(
                        "select end_date from task_instance where id = $1::uuid",
                    )
                    .bind(id)
                    .fetch_one(&mut **tx)
                    .await?;
                    let deadline = base.unwrap_or(now)
                        + chrono::Duration::microseconds(
                            (task.retry_delay_secs * 1_000_000.0) as i64,
                        );
                    sqlx::query(
                        "update task_instance set retry_at = $2 \
                         where id = $1::uuid and retry_at is null and state = 'up_for_retry'",
                    )
                    .bind(id)
                    .bind(deadline)
                    .execute(&mut **tx)
                    .await?;
                    retry_at = Some(deadline);
                }
                retry_pending = retry_at.is_some_and(|at| at >= now);
            }

            // Setup constraint (`trigger_rule_dep._evaluate_setup_constraint`), skipped for
            // teardowns. A skipped setup skips the task; a failed one fails it upstream.
            let (direct_setups, _) = facts.setup_context(task_id);
            if scheduleable && !retry_pending && !task.is_teardown {
                let mut blocked = None;
                for setup in facts.setup_ancestors.get(task_id).into_iter().flatten() {
                    let setup_states: Vec<Option<&str>> = by_task
                        .get(setup)
                        .into_iter()
                        .flatten()
                        .map(|state| state.as_deref())
                        .collect();
                    match state::aggregate_state(setup_states.into_iter()) {
                        Some("success") => {}
                        Some("failed" | "upstream_failed") => {
                            blocked = Some(ReadyAction::UpstreamFailed);
                            break;
                        }
                        Some("skipped") => blocked = blocked.or(Some(ReadyAction::Skipped)),
                        _ => {
                            blocked = Some(ReadyAction::Schedule);
                            break;
                        }
                    }
                }
                match blocked {
                    Some(action @ (ReadyAction::UpstreamFailed | ReadyAction::Skipped)) => {
                        outcome.changed = true;
                        outcome.ready.push(ReadyTi {
                            id: id.clone(),
                            task_id: task_id.clone(),
                            old_state: old_state.clone(),
                            action,
                        });
                        continue;
                    }
                    Some(_) => continue,
                    None => {}
                }
            }

            // `NotPreviouslySkippedDep`: a finished direct parent that inherits from SkipMixin
            // decides through its `skipmixin_key` XCom.
            let mut skip_decision = airflow_readiness::SkipDecision::NotSkipped;
            for parent in facts.upstream.get(task_id).into_iter().flatten() {
                let can_skip = facts
                    .tasks
                    .get(parent)
                    .is_some_and(|task| task.can_skip_downstream);
                let finished = by_task
                    .get(parent)
                    .into_iter()
                    .flatten()
                    .all(|state| is_finished(state.as_deref()));
                if !can_skip || !finished {
                    continue;
                }
                match skip.get(parent) {
                    None => {}
                    Some(value) => match state::skip_decision(value) {
                        Some(record) if record.skips(task_id) => {
                            skip_decision = airflow_readiness::SkipDecision::Skip { parent };
                            break;
                        }
                        Some(_) => {}
                        None => {
                            skip_decision = airflow_readiness::SkipDecision::Unknown;
                            break;
                        }
                    },
                }
            }

            // Teardown scope: the indirect in-scope tasks of its setup must finish first.
            let teardown_pending =
                facts
                    .teardown_scope(task_id)
                    .iter()
                    .any(|in_scope| match by_task.get(in_scope) {
                        Some(states) => states.iter().any(|state| !is_finished(state.as_deref())),
                        None => true,
                    });

            let downstream_state: Option<String> = if task.wait_for_downstream {
                previous.as_ref().and_then(|states| {
                    let attempts: Vec<Option<String>> = task
                        .downstream
                        .iter()
                        .filter_map(|down| states.get(down))
                        .flatten()
                        .cloned()
                        .collect();
                    state::aggregate_state(attempts.iter().map(|state| state.as_deref()))
                        .map(str::to_string)
                })
            } else {
                None
            };
            let previous_run = if task.depends_on_past {
                previous
                    .as_ref()
                    .map(|states| airflow_readiness::PreviousRun {
                        task_state: states.get(task_id).and_then(|attempts| {
                            state::aggregate_state(attempts.iter().map(|state| state.as_deref()))
                        }),
                        downstream_state: downstream_state.as_deref(),
                    })
            } else {
                None
            };

            let upstream: Vec<(String, Option<&str>)> = facts
                .upstream
                .get(task_id)
                .into_iter()
                .flatten()
                .flat_map(|parent| {
                    let states = by_task.get(parent);
                    match states {
                        Some(states) if !states.is_empty() => states
                            .iter()
                            .map(|state| (parent.clone(), state.as_deref()))
                            .collect::<Vec<_>>(),
                        _ => vec![(parent.clone(), None)],
                    }
                })
                .collect();
            let upstream_setups: Vec<&str> = direct_setups.iter().map(String::as_str).collect();
            let ti = airflow_readiness::TiState {
                state: old_state.as_deref(),
                retry_at,
                reschedule_at: reschedule.get(&(task_id.clone(), *region)).copied(),
                depends_on_past: task.depends_on_past,
                wait_for_downstream: task.wait_for_downstream,
                trigger_rule: task.trigger_rule,
                upstream_setups: &upstream_setups,
                indirect_setups: false,
                teardown_scope_pending: teardown_pending,
                previous_run: previous_run.as_ref(),
                ignore_first_depends_on_past: task.ignore_first_depends_on_past,
                skip: skip_decision,
                now,
            };
            let verdict = airflow_readiness::is_ready(&ti, &upstream);
            match verdict {
                airflow_readiness::Ready::Ready if scheduleable => outcome.ready.push(ReadyTi {
                    id: id.clone(),
                    task_id: task_id.clone(),
                    old_state: old_state.clone(),
                    action: ReadyAction::Schedule,
                }),
                airflow_readiness::Ready::UpstreamFailed if scheduleable => {
                    outcome.changed = true;
                    outcome.ready.push(ReadyTi {
                        id: id.clone(),
                        task_id: task_id.clone(),
                        old_state: old_state.clone(),
                        action: ReadyAction::UpstreamFailed,
                    });
                }
                airflow_readiness::Ready::Skipped if scheduleable => {
                    outcome.changed = true;
                    outcome.ready.push(ReadyTi {
                        id: id.clone(),
                        task_id: task_id.clone(),
                        old_state: old_state.clone(),
                        action: ReadyAction::Skipped,
                    });
                }
                _ => {}
            }
            if verdict == airflow_readiness::Ready::Ready {
                outcome.runnable = true;
            } else {
                // `_are_premature_tis`: ignore the retry and reschedule periods, so a live
                // TI (running, queued, scheduled) or a parked retry still counts as runnable
                // and the run is not declared deadlocked.
                let mut premature = ti.clone();
                premature.retry_at = None;
                premature.reschedule_at = None;
                if premature.state == Some("up_for_retry") {
                    premature.state = None;
                }
                if airflow_readiness::is_ready(&premature, &upstream)
                    == airflow_readiness::Ready::Ready
                {
                    outcome.runnable = true;
                }
            }
        }

        outcome.runnable = outcome.runnable || outcome.changed || !outcome.ready.is_empty();
        for (task_id, states) in &by_task {
            let task = &facts.tasks[task_id];
            for state in states {
                if is_finished(state.as_deref()) {
                    continue;
                }
                outcome.unfinished.push((
                    state.clone(),
                    state::allows_deadlock_check(task, state.as_deref()),
                    task.max_active_tis_per_dag,
                    task.max_active_tis_per_dagrun,
                ));
            }
        }
        outcome.leaf_states = facts
            .leaves
            .iter()
            .flat_map(|task| by_task.get(task).into_iter().flatten())
            .filter(|state| state.as_deref() != Some("removed"))
            .cloned()
            .collect();
        Ok(outcome)
    }

    /// `schedule_tis`: apply the ready actions with state-checked writes, short-circuiting
    /// trivial `EmptyOperator`s to success and keeping `start_from_trigger` tasks queued with a
    /// warning instead of deferring them.
    async fn schedule_tis(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        facts: &crate::state::DagFacts,
        ready: &ReadyOutcome,
    ) -> Result<usize, SchedulerError> {
        let mut count = 0;
        for item in &ready.ready {
            let task = facts.tasks.get(&item.task_id);
            if item.action == ReadyAction::Schedule
                && let Some(task) = task
                && task.start_from_trigger
                && !task.runs_inline()
            {
                self.warn_unsupported(tx, dag_id, &item.task_id, "start_from_trigger")
                    .await?;
            }
            count += write_ready(tx, item, task).await? as usize;
        }
        Ok(count)
    }

    /// `DagRun.update_state`: the run's terminal state from its effective leaves, plus the
    /// deadlock branch, producing the Dag callback on a transition.
    async fn update_run_state(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        outcome: &ReadyOutcome,
    ) -> Result<usize, SchedulerError> {
        // `update_state` stamps the decision before evaluating dependencies; the reference
        // also records which scheduler job is responsible for the run.
        sqlx::query(
            "update dag_run set last_scheduling_decision = now(), scheduled_by_job_id = $3 \
             where dag_id = $1 and run_id = $2 and state = 'running'",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(self.job_id)
        .execute(&mut **tx)
        .await?;
        let should_schedule = !outcome.unfinished.is_empty()
            && outcome.unfinished.iter().all(|(_, allowed, _, _)| *allowed);
        let verdict = state::run_verdict(
            &outcome.leaf_states,
            !outcome.unfinished.is_empty(),
            should_schedule,
            outcome.runnable,
        );
        let (next, reason) = match verdict {
            RunVerdict::Running => return Ok(0),
            RunVerdict::Success => ("success", "success"),
            RunVerdict::Failed => ("failed", "task_failure"),
            RunVerdict::Deadlocked => ("failed", "all_tasks_deadlocked"),
        };
        let updated = sqlx::query(
            "update dag_run set state = $3, end_date = now() \
             where dag_id = $1 and run_id = $2 and state = 'running'",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(next)
        .execute(&mut **tx)
        .await?
        .rows_affected();
        if updated > 0 {
            if verdict == RunVerdict::Deadlocked {
                println!(
                    "airflow-scheduler: task deadlock (no runnable tasks); marking {dag_id}/{run_id} failed"
                );
            }
            if let Err(err) = self
                .produce_dag_callback(tx, dag_id, run_id, verdict != RunVerdict::Success, reason)
                .await
            {
                println!("airflow-scheduler: callback for {dag_id}.{run_id}: {err}");
            }
        }
        Ok(updated as usize)
    }

    /// `DagRun.produce_dag_callback` (`models/dagrun.py:1607-1650`): the `DagCallbackRequest`
    /// with the Execution API `DagRun`/`TaskInstance` context, stored as the `ExtendedJSON`
    /// envelope the dag-processor reads. It runs in the scheduling transaction so a rollback
    /// leaves no callback behind.
    async fn produce_dag_callback(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        failed: bool,
        reason: &str,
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
        .fetch_optional(&mut **tx)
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
        .fetch_optional(&mut **tx)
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
        .fetch_optional(&mut **tx)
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
            "msg": reason,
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
        .execute(&mut **tx)
        .await?;
        Ok(1)
    }

    /// Record a feature the Rust scheduler runs without support in `dag_warning` (a type the
    /// dag-processor does not own, so a reparse keeps it). One row per Dag and feature.
    async fn warn_unsupported(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        task_id: &str,
        feature: &str,
    ) -> Result<(), SchedulerError> {
        let message = if task_id.is_empty() {
            format!(
                "Rust scheduler: {feature} is not supported yet. See \
                 docs/FUNCTIONAL_GAPS_SCHEDULER.md#{feature}"
            )
        } else {
            format!(
                "Rust scheduler: {feature} is not supported yet (task {task_id}); the task is \
                 queued to a worker instead. See docs/FUNCTIONAL_GAPS_SCHEDULER.md#{feature}"
            )
        };
        sqlx::query(
            r#"
            insert into dag_warning (dag_id, warning_type, message, timestamp)
            values ($1, $2, $3, now())
            on conflict (dag_id, warning_type) do update
               set message = excluded.message, timestamp = excluded.timestamp
             where dag_warning.message is distinct from excluded.message
            "#,
        )
        .bind(dag_id)
        .bind(WARNING_TYPE)
        .bind(message)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
}

/// One ready action as a state-checked write. It targets the row id and the state that was
/// read for it - never `(dag_id, run_id, task_id)`, which hits every mapped row of the task
/// and would run a finished row again.
async fn write_ready(
    tx: &mut Transaction<'_, Postgres>,
    item: &ReadyTi,
    task: Option<&TaskFacts>,
) -> Result<u64, SchedulerError> {
    let affected = match item.action {
        ReadyAction::Schedule if task.is_some_and(|task| task.runs_inline()) => sqlx::query(
            r#"
                update task_instance
                   set state = 'success', start_date = now(), end_date = now(),
                       duration = 0, try_number = greatest(try_number, 1),
                       retry_at = null, retry_delay_override = null, retry_reason = null
                 where id = $1::uuid and state is not distinct from $2
                "#,
        )
        .bind(&item.id)
        .bind(&item.old_state)
        .execute(&mut **tx)
        .await?
        .rows_affected(),
        ReadyAction::Schedule => sqlx::query(
            r#"
            update task_instance
               set state = 'scheduled', scheduled_dttm = now(),
                   try_number = greatest(try_number, 1),
                   retry_at = null, retry_delay_override = null, retry_reason = null
             where id = $1::uuid and state is not distinct from $2
            "#,
        )
        .bind(&item.id)
        .bind(&item.old_state)
        .execute(&mut **tx)
        .await?
        .rows_affected(),
        ReadyAction::UpstreamFailed | ReadyAction::Skipped => {
            let next = if item.action == ReadyAction::Skipped {
                "skipped"
            } else {
                "upstream_failed"
            };
            sqlx::query(
                "update task_instance set state = $2 \
                 where id = $1::uuid and state is not distinct from $3",
            )
            .bind(&item.id)
            .bind(next)
            .bind(&item.old_state)
            .execute(&mut **tx)
            .await?
            .rows_affected()
        }
    };
    Ok(affected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finished_states_match_the_reference() {
        for state in ["success", "failed", "skipped", "upstream_failed", "removed"] {
            assert!(is_finished(Some(state)), "{state}");
        }
        for state in [
            "running",
            "queued",
            "deferred",
            "restarting",
            "up_for_retry",
        ] {
            assert!(!is_finished(Some(state)), "{state}");
        }
        assert!(!is_finished(None));
    }

    /// Two mapped rows of one task: a write keyed by `(dag_id, run_id, task_id)` would hit both
    /// and run the finished one again; the id + read-state guard may change only the second.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn a_mapped_write_only_changes_the_row_whose_state_was_read() {
        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
        let mut tx = pool.begin().await.expect("transaction");
        sqlx::raw_sql(
            r#"
            create temp table task_instance (
                id uuid primary key,
                state varchar(20),
                scheduled_dttm timestamptz,
                try_number integer not null default 0,
                retry_at timestamptz,
                retry_delay_override integer,
                retry_reason varchar(100)
            );
            insert into task_instance (id, state) values
                ('00000000-0000-0000-0000-000000000001', 'success'),
                ('00000000-0000-0000-0000-000000000002', 'up_for_retry');
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");

        let item = ReadyTi {
            id: "00000000-0000-0000-0000-000000000002".to_string(),
            task_id: "mapped".to_string(),
            old_state: Some("up_for_retry".to_string()),
            action: ReadyAction::Schedule,
        };
        assert_eq!(write_ready(&mut tx, &item, None).await.expect("write"), 1);

        let rows: Vec<(String, Option<String>)> =
            sqlx::query_as("select id::text, state from task_instance order by id")
                .fetch_all(&mut *tx)
                .await
                .expect("read back");
        assert_eq!(
            rows[0].1.as_deref(),
            Some("success"),
            "the finished mapped row must not change"
        );
        assert_eq!(
            rows[1].1.as_deref(),
            Some("scheduled"),
            "the up_for_retry row is scheduled"
        );
        tx.rollback().await.expect("rollback");
    }
}
