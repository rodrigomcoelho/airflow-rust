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

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Postgres, Row, Transaction};

use crate::port::{DagDataError, Scheduler, SchedulerError, run_json, ti_json};
use crate::state::{self, RunVerdict, TaskFacts};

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

/// The run's current task instances, one row per `(task_id, region)`.
async fn load_ti_rows(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
) -> Result<Vec<sqlx::postgres::PgRow>, SchedulerError> {
    Ok(sqlx::query(
        r#"
        select id::text as id, task_id, region_index, state, retry_at, region_id::text as region_id
          from task_instance
         where dag_id = $1 and run_id = $2 and working_set
         order by task_id, region_index
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(&mut **tx)
    .await?)
}

/// Per-task attempt states (with their region index, sorted) and the same rows keyed by
/// `(task_id, region)`.
type GroupedTis = (
    HashMap<String, Vec<(i32, Option<String>)>>,
    HashMap<(String, i32), TiRow>,
);

/// Group a run's TI rows by task (for the upstream aggregation, with the region index) and by
/// `(task_id, region)`. The rows come ordered by `(task_id, region_index)`.
fn grouped_rows(rows: &[sqlx::postgres::PgRow], facts: &crate::state::DagFacts) -> GroupedTis {
    let mut by_task: HashMap<String, Vec<(i32, Option<String>)>> = HashMap::new();
    let mut ids: HashMap<(String, i32), TiRow> = HashMap::new();
    for row in rows {
        let task_id: String = row.get("task_id");
        if !facts.tasks.contains_key(&task_id) {
            continue;
        }
        let region: i32 = row.get("region_index");
        let state: Option<String> = row.get("state");
        by_task
            .entry(task_id.clone())
            .or_default()
            .push((region, state.clone()));
        ids.insert(
            (task_id, region),
            (
                row.get("id"),
                state,
                row.get("retry_at"),
                row.get("region_id"),
            ),
        );
    }
    (by_task, ids)
}

/// Show a revision to the rest of the pass as 3.4.1 does: the new instances count as unfinished
/// upstreams, and removed ones turn `removed` only if they were finished when the pass started
/// (`finished_tis` is that snapshot, so one removed while unfinished still blocks until the next).
fn apply_revision(
    by_task: &mut HashMap<String, Vec<(i32, Option<String>)>>,
    task_id: &str,
    revised: &crate::mapped::Revised,
) {
    let rows = by_task.entry(task_id.to_string()).or_default();
    for (index, state) in rows.iter_mut() {
        if is_finished(state.as_deref()) && revised.removed.contains(index) {
            *state = Some("removed".to_string());
        }
    }
    rows.extend(revised.created_indexes.iter().map(|index| (*index, None)));
    rows.sort_by_key(|(index, _)| *index);
}

/// One TI's selected rows of a relative task: the `(task_id, state)` pairs the trigger rule sees,
/// how many tasks have at least one selected row, and whether any needs expansion (the
/// reference's `task_id_counts is not None`).
struct Selection<'a> {
    states: Vec<(String, Option<&'a str>)>,
    tasks_with_rows: usize,
    expansion: bool,
}

/// `get_closest_mapped_task_group`: the innermost mapped task group enclosing a task.
fn closest_mapped_group<'a>(facts: &'a crate::state::DagFacts, task_id: &str) -> Option<&'a str> {
    facts
        .mapped
        .get(task_id)?
        .groups
        .first()
        .map(|group| group.group_id.as_str())
}

/// One finished `SkipMixin` decision of a mapped group.
struct GroupSkip<'a> {
    parent: &'a str,
    succeeded: bool,
    decision: state::SkipDecision,
}

/// `_mapped_group_skip_decisions`: the decisions of a mapped group's finished `SkipMixin`
/// task instances, by map index. Built once per pass, as the reference memoizes it per run.
type GroupSkips<'a> = HashMap<&'a str, HashMap<i32, Vec<GroupSkip<'a>>>>;

/// Group the run's `skipmixin_key` XComs once: only a finished writer has a decision (clearing
/// keeps XComs until the task runs again), and only tasks of the same mapped group share one.
fn group_skip_decisions<'a>(
    facts: &'a crate::state::DagFacts,
    by_task: &HashMap<String, Vec<(i32, Option<String>)>>,
    skip: &'a HashMap<(String, i32), (Option<String>, Value)>,
) -> GroupSkips<'a> {
    let mut groups: GroupSkips<'a> = HashMap::new();
    for ((task_id, index), (_, value)) in skip {
        let Some(task) = facts.tasks.get(task_id) else {
            continue;
        };
        if !task.can_skip_downstream {
            continue;
        }
        let Some(group) = closest_mapped_group(facts, task_id) else {
            continue;
        };
        let writer = by_task
            .get(task_id)
            .into_iter()
            .flatten()
            .find(|(row_index, _)| row_index == index)
            .and_then(|(_, state)| state.as_deref());
        if !is_finished(writer) {
            continue;
        }
        let Some(decision) = state::skip_decision(value) else {
            continue;
        };
        groups
            .entry(group)
            .or_default()
            .entry(*index)
            .or_default()
            .push(GroupSkip {
                parent: task_id,
                succeeded: writer == Some("success"),
                decision,
            });
    }
    groups
}

/// `NotPreviouslySkippedDep` (`ti_deps/deps/not_previously_skipped_dep.py`): a SkipMixin
/// decision of the same map index, from a direct parent or from a task of the mapped group.
fn not_previously_skipped<'a>(
    facts: &'a crate::state::DagFacts,
    by_task: &HashMap<String, Vec<(i32, Option<String>)>>,
    skip: &'a HashMap<(String, i32), (Option<String>, Value)>,
    group_skips: &'a GroupSkips<'a>,
    task_id: &str,
    map_index: i32,
) -> airflow_readiness::SkipDecision<'a> {
    let mapped_group = facts
        .mapped
        .get(task_id)
        .filter(|_| map_index >= 0)
        .and_then(|facts| facts.groups.first())
        .map(|group| group.group_id.as_str());
    let mut skip_decision = airflow_readiness::SkipDecision::NotSkipped;
    for parent in facts.upstream.get(task_id).into_iter().flatten() {
        let can_skip = facts
            .tasks
            .get(parent)
            .is_some_and(|task| task.can_skip_downstream);
        if !can_skip {
            continue;
        }
        // A SkipMixin task of the same mapped group is read once per index below.
        if mapped_group.is_some_and(|group| closest_mapped_group(facts, parent) == Some(group)) {
            continue;
        }
        // An unmapped parent writes at index -1; a mapped one is expanded like this
        // task, so its XCom carries this map index.
        let xcom_index = if facts.mapped.contains_key(parent) {
            map_index
        } else {
            -1
        };
        // A cleared task keeps its XCom: only a finished writer has a decision.
        let finished = by_task
            .get(parent)
            .into_iter()
            .flatten()
            .any(|(index, state)| *index == xcom_index && is_finished(state.as_deref()));
        if !finished {
            continue;
        }
        let Some((_, value)) = skip.get(&(parent.clone(), xcom_index)) else {
            continue;
        };
        match state::skip_decision(value) {
            Some(record) if record.skips(task_id) => {
                skip_decision = airflow_readiness::SkipDecision::Skip { parent };
                break;
            }
            Some(_) => {}
            // Malformed is absent: the reference logs and ignores it.
            None => {}
        }
    }
    if matches!(skip_decision, airflow_readiness::SkipDecision::NotSkipped)
        && let Some(group) = mapped_group
    {
        // A SkipMixin task inside the group decides once per map index and may skip
        // tasks that are not its direct downstream: honour any finished decision of the
        // group for this index.
        for decision in group_skips
            .get(group)
            .and_then(|by_index| by_index.get(&map_index))
            .into_iter()
            .flatten()
        {
            let is_direct = facts
                .upstream
                .get(task_id)
                .is_some_and(|upstream| upstream.iter().any(|id| id == decision.parent));
            // A direct parent counts once finished; a task further down follows only
            // a successful writer, not a cleared try that never ran again.
            if !is_direct && !decision.succeeded {
                continue;
            }
            // "followed" only lists the branch's direct downstream tasks.
            let skips = if is_direct {
                decision.decision.skips(task_id)
            } else {
                decision.decision.skipped.iter().any(|id| id == task_id)
            };
            if skips {
                skip_decision = airflow_readiness::SkipDecision::Skip {
                    parent: decision.parent,
                };
                break;
            }
        }
    }

    skip_decision
}

fn fast_triggered(task: Option<&TaskFacts>) -> bool {
    task.is_some_and(|task| {
        matches!(
            task.trigger_rule,
            airflow_readiness::TriggerRule::OneSuccess
                | airflow_readiness::TriggerRule::OneFailed
                | airflow_readiness::TriggerRule::OneDone
        )
    })
}

/// The relevant map indexes of `parent` for the instance `task_id`/`map_index`, `None` when
/// every instance is relevant (`_get_relevant_upstream_map_indexes`).
fn relevance_for(
    facts: &crate::state::DagFacts,
    task_id: &str,
    parent: &str,
    map_index: i32,
    mapped_pass: Option<&crate::mapped::MappedPass>,
) -> Option<crate::mapped::RelevantIndexes> {
    let task = facts.mapped.get(task_id)?;
    let pass = mapped_pass?;
    crate::mapped::upstream_relevant_indexes(
        task,
        facts.mapped.get(parent),
        facts.tasks.get(parent).is_some_and(|task| task.is_mapped),
        fast_triggered(facts.tasks.get(task_id)),
        parent,
        pass.ti_count(task_id),
        map_index,
        pass,
    )
}

/// The rows of one task a relevant-index set selects: the unexpanded rows (index < 0) always,
/// plus the matching indexes. The rows are sorted by index; `None` selects all of them.
fn selected_rows<'a>(
    states: &'a [(i32, Option<String>)],
    relevant: Option<&crate::mapped::RelevantIndexes>,
) -> impl Iterator<Item = &'a (i32, Option<String>)> {
    use crate::mapped::RelevantIndexes;
    let unexpanded = states.partition_point(|(index, _)| *index < 0);
    let (start, end) = match relevant {
        None => (unexpanded, states.len()),
        Some(RelevantIndexes::One(one)) => (
            states.partition_point(|(index, _)| i64::from(*index) < *one),
            states.partition_point(|(index, _)| i64::from(*index) <= *one),
        ),
        Some(RelevantIndexes::Range { start, end }) => (
            states.partition_point(|(index, _)| i64::from(*index) < *start),
            states.partition_point(|(index, _)| i64::from(*index) < *end),
        ),
    };
    let start = start.max(unexpanded);
    let end = end.max(start);
    states[..unexpanded].iter().chain(states[start..end].iter())
}

/// The setup rows one TI depends on, `_evaluate_setup_constraint` (`trigger_rule_dep.py:313-397`):
/// each setup ancestor with only its relevant rows.
fn selected_setup_rows(
    facts: &crate::state::DagFacts,
    by_task: &HashMap<String, Vec<(i32, Option<String>)>>,
    task_id: &str,
    map_index: i32,
    mapped_pass: Option<&crate::mapped::MappedPass>,
) -> HashMap<String, Vec<(i32, Option<String>)>> {
    let direct = facts
        .upstream
        .get(task_id)
        .map(|upstream| &upstream[..])
        .unwrap_or(&[]);
    facts
        .setup_ancestors
        .get(task_id)
        .into_iter()
        .flatten()
        // `indirect_setups`: a direct setup is judged by the trigger rule instead; with
        // ALL_SUCCESS both ways give the same result.
        .filter(|setup| !direct.contains(setup))
        .map(|setup| {
            let rows = by_task.get(setup).map(|rows| &rows[..]).unwrap_or(&[]);
            let relevant = relevance_for(facts, task_id, setup, map_index, mapped_pass);
            (
                setup.clone(),
                selected_rows(rows, relevant.as_ref()).cloned().collect(),
            )
        })
        .collect()
}

/// Whether the teardown still waits for a task between it and its setup,
/// `_evaluate_teardown_scope` (`trigger_rule_dep.py:720-770`): the finished relevant rows are
/// compared with the selected rows (one per in-scope task when nothing needs expansion).
fn teardown_pending(
    facts: &crate::state::DagFacts,
    by_task: &HashMap<String, Vec<(i32, Option<String>)>>,
    task_id: &str,
    map_index: i32,
    mapped_pass: Option<&crate::mapped::MappedPass>,
) -> bool {
    for in_scope in facts.teardown_scope(task_id) {
        let rows = by_task.get(&in_scope).map(|rows| &rows[..]).unwrap_or(&[]);
        let relevant = relevance_for(facts, task_id, &in_scope, map_index, mapped_pass);
        let selected: Vec<_> = selected_rows(rows, relevant.as_ref()).collect();
        let expected = if facts.mapped.contains_key(&in_scope) {
            selected.len()
        } else {
            1
        };
        let done = selected
            .iter()
            .filter(|(_, state)| is_finished(state.as_deref()))
            .count();
        if done < expected {
            return true;
        }
    }
    false
}

/// The summary instance of a task in a mapped task group lets the expanded instances decide for
/// these two rules (`trigger_rule_dep.py:460-472`).
fn trigger_rule_deferred(
    facts: &crate::state::DagFacts,
    task_id: &str,
    map_index: i32,
    selection: &Selection<'_>,
) -> bool {
    map_index < 0
        && facts.tasks.get(task_id).is_some_and(|task| {
            matches!(
                task.trigger_rule,
                airflow_readiness::TriggerRule::AllDoneMinOneSuccess
                    | airflow_readiness::TriggerRule::NoneFailedMinOneSuccess
            )
        })
        && selection.expansion
        && selection.tasks_with_rows < facts.upstream.get(task_id).map_or(0, Vec::len)
        && facts
            .mapped
            .get(task_id)
            .is_some_and(|facts| !facts.groups.is_empty())
}

/// The rows of `parent` one TI depends on, for the trigger rule, the setup constraint and the
/// teardown scope (`trigger_rule_dep._iter_upstream_conditions`).
fn upstream_selection<'a>(
    facts: &crate::state::DagFacts,
    by_task: &'a HashMap<String, Vec<(i32, Option<String>)>>,
    task_id: &str,
    map_index: i32,
    mapped_pass: Option<&crate::mapped::MappedPass>,
) -> Selection<'a> {
    let mut selection = Selection {
        states: Vec::new(),
        tasks_with_rows: 0,
        expansion: false,
    };
    for parent in facts.upstream.get(task_id).into_iter().flatten() {
        selection.expansion |= facts.mapped.contains_key(parent);
        let Some(states) = by_task.get(parent).filter(|states| !states.is_empty()) else {
            selection.states.push((parent.clone(), None));
            continue;
        };
        let relevant = relevance_for(facts, task_id, parent, map_index, mapped_pass);
        let mut any = false;
        for (_, state) in selected_rows(states, relevant.as_ref()) {
            any = true;
            selection.states.push((parent.clone(), state.as_deref()));
        }
        if any {
            selection.tasks_with_rows += 1;
        }
    }
    selection
}

/// The previous run's logical date and its task states (one entry per task and attempt).
type PreviousStates = (DateTime<Utc>, HashMap<String, Vec<Option<String>>>);

/// The previous run `PrevDagrunDep` selects and its task states, or `None` for the first run.
/// A row with a NULL `task_id` means the previous run exists but has no instance of that task.
async fn previous_run_states(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    catchup: bool,
) -> Result<Option<PreviousStates>, SchedulerError> {
    let rows = sqlx::query(
        r#"
        with prev as (
            select run_id, logical_date from dag_run
             where dag_id = $1
               and logical_date < (select logical_date from dag_run
                                    where dag_id = $1 and run_id = $2)
               and (not $3::boolean or run_type <> 'manual')
             order by logical_date desc
             limit 1
        )
        select prev.logical_date, ti.task_id, ti.state
          from prev left join task_instance ti
            on ti.dag_id = $1 and ti.run_id = prev.run_id and ti.working_set
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(catchup)
    .fetch_all(&mut **tx)
    .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let logical_date: Option<DateTime<Utc>> = first.get("logical_date");
    let Some(logical_date) = logical_date else {
        return Ok(None);
    };
    let mut states: HashMap<String, Vec<Option<String>>> = HashMap::new();
    for row in &rows {
        let task_id: Option<String> = row.get("task_id");
        if let Some(task_id) = task_id {
            states.entry(task_id).or_default().push(row.get("state"));
        }
    }
    Ok(Some((logical_date, states)))
}

/// Tasks that need `_has_any_prior_tis`: they depend on the past, ignore their first run and
/// have no instance in the previous run. `ignore_first_depends_on_past_by_default` is true in
/// 3.4.1, so keying the query on that flag alone would ask for almost every Dag.
fn prior_ti_candidates(
    facts: &crate::state::DagFacts,
    previous: Option<&PreviousStates>,
) -> Vec<String> {
    let Some((_, states)) = previous else {
        return Vec::new();
    };
    facts
        .tasks
        .values()
        .filter(|task| {
            task.depends_on_past
                && task.ignore_first_depends_on_past
                && !states.contains_key(&task.task_id)
        })
        .map(|task| task.task_id.clone())
        .collect()
}

/// `_has_any_prior_tis` for the candidate tasks, one `exists` per task (index-backed) instead
/// of a scan of every earlier task instance of the Dag. Nothing is queried without candidates.
async fn has_any_prior_tis(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    candidates: &[String],
) -> Result<HashSet<String>, SchedulerError> {
    if candidates.is_empty() {
        return Ok(HashSet::new());
    }
    Ok(sqlx::query(
        r#"
        select t.task_id
          from unnest($3::text[]) as t(task_id)
         where exists (
             select 1
               from task_instance ti
               join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
              where ti.dag_id = $1 and ti.working_set
                and ti.task_id = t.task_id
                and dr.logical_date < (select logical_date from dag_run
                                        where dag_id = $1 and run_id = $2))
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(candidates)
    .fetch_all(&mut **tx)
    .await?
    .iter()
    .map(|row| row.get::<String, _>("task_id"))
    .collect())
}

/// `(task_instance.id, state, retry_at)` of one `(task_id, region_index)`.
type TiRow = (
    String,
    Option<String>,
    Option<DateTime<Utc>>,
    Option<String>,
);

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

fn parse_max_task_retry_delay(value: Option<String>) -> Result<f64, SchedulerError> {
    match value {
        None => Ok(airflow_dags::task_settings::DEFAULT_MAX_TASK_RETRY_DELAY),
        Some(value) => {
            let trimmed = value.trim();
            trimmed.parse::<i64>().map(|v| v as f64).map_err(|_| {
                SchedulerError::Config(format!(
                    "[core] max_task_retry_delay is not an integer: {trimmed:?}"
                ))
            })
        }
    }
}

/// Previous-attempt info needed to compute `retry_at` for a newly up-for-retry TI.
struct RetryBase {
    try_number: i32,
    end_date: Option<DateTime<Utc>>,
    retry_delay_override: Option<f64>,
    prev_end_date: Option<DateTime<Utc>>,
}

async fn compute_retry_deadlines(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    ids: &HashMap<(String, i32), TiRow>,
    facts: &crate::state::DagFacts,
) -> Result<HashMap<String, DateTime<Utc>>, SchedulerError> {
    let now = Utc::now();
    let candidates: Vec<String> = ids
        .iter()
        .filter(|((task_id, _), (_, state, retry_at, _))| {
            retry_at.is_none()
                && state.as_deref() == Some("up_for_retry")
                && airflow_readiness::is_scheduleable(state.as_deref())
                && facts.tasks.contains_key(task_id)
        })
        .map(|(_, (id, _, _, _))| id.clone())
        .collect();
    if candidates.is_empty() {
        return Ok(HashMap::new());
    }

    let logical_date: Option<DateTime<Utc>> =
        sqlx::query_scalar("select logical_date from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(&mut **tx)
            .await?
            .flatten();

    let rows = sqlx::query(
        r#"
        select cur.id::text as id,
               cur.try_number,
               cur.end_date,
               cur.retry_delay_override,
               prev.end_date as prev_end_date
          from task_instance cur
          left join task_instance prev
            on prev.dag_id = cur.dag_id and prev.run_id = cur.run_id
           and prev.task_id = cur.task_id and prev.region_id = cur.region_id
           and prev.region_index = cur.region_index
           and prev.try_number = cur.try_number - 1
         where cur.id = any($1::uuid[])
        "#,
    )
    .bind(&candidates)
    .fetch_all(&mut **tx)
    .await?;

    let mut bases: HashMap<String, RetryBase> = HashMap::new();
    for row in &rows {
        bases.insert(
            row.get("id"),
            RetryBase {
                try_number: row.get("try_number"),
                end_date: row.get("end_date"),
                retry_delay_override: row.get("retry_delay_override"),
                prev_end_date: row.get("prev_end_date"),
            },
        );
    }

    let max_task_retry_delay =
        parse_max_task_retry_delay(airflow_config::get("core", "max_task_retry_delay"))?;

    let mut out = HashMap::new();
    for ((task_id, _), (id, state, retry_at, _region_id)) in ids {
        if retry_at.is_some() || state.as_deref() != Some("up_for_retry") {
            continue;
        }
        let Some(task) = facts.tasks.get(task_id) else {
            continue;
        };
        let Some(base) = bases.get(id.as_str()) else {
            continue;
        };
        let failed_end_date = base.prev_end_date.or(base.end_date).or(Some(now));
        let deadline = airflow_dags::task_settings::retry_deadline(
            dag_id,
            task_id,
            logical_date,
            base.try_number - 1,
            failed_end_date,
            task.retry_delay_secs,
            task.retry_exponential_backoff,
            task.max_retry_delay,
            base.retry_delay_override,
            max_task_retry_delay,
        );
        out.insert(id.clone(), deadline);
    }
    Ok(out)
}
impl Scheduler {
    /// The parsed facts of a Dag version: from the bounded cache when the stored version and
    /// hash match, otherwise read once and cached. Only [`DagFacts`] is kept, never the raw
    /// document. `version` picks the run's version (`None` = latest); the metadata row is always
    /// read (one small query), the document is transferred only on a cache miss.
    pub(super) async fn dag_facts(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        version: Option<&str>,
    ) -> Result<Option<(std::sync::Arc<crate::state::DagFacts>, String)>, SchedulerError> {
        let (version, hash) = match version {
            Some(version) => {
                let row = sqlx::query(
                    "select dag_version_id::text as version, dag_hash from serialized_dag \
                     where dag_version_id = $1::uuid",
                )
                .bind(version)
                .fetch_optional(&mut **tx)
                .await?;
                match row {
                    Some(row) => (row.get("version"), row.get("dag_hash")),
                    None => return Ok(None),
                }
            }
            None => match super::latest_dag_version(&mut **tx, dag_id).await? {
                Some(found) => found,
                None => return Ok(None),
            },
        };
        let Some(facts) = self.dag_facts_for(tx, dag_id, &version, &hash).await? else {
            return Ok(None);
        };
        Ok(Some((facts, version)))
    }

    /// The facts of one known Dag version: from the cache when the version and hash match,
    /// otherwise read once and cached.
    pub(crate) async fn dag_facts_for(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        version: &str,
        hash: &str,
    ) -> Result<Option<std::sync::Arc<crate::state::DagFacts>>, SchedulerError> {
        if let Some(facts) = self
            .dag_cache
            .lock()
            .expect("dag cache")
            .get(dag_id, version, hash)
        {
            return Ok(Some(facts));
        }

        // The document is read by the version id just found, never by `dag_id` alone: a Dag
        // edited after it has runs stores several versions and the cache key must match.
        let Some(data) = super::dag_document(&mut **tx, dag_id, version).await? else {
            return Err(super::dag_data_error(
                dag_id,
                Some(version),
                "serialized DAG data is missing",
            ));
        };

        // Effective task settings, shared with the rest of the scheduler and keyed like the
        // facts; retries, trigger rules and past-dependency flags come from it, never from a
        // second parse of the raw task payload.
        let tasks = {
            let mut cache = self
                .effective
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match super::effective_cached(&cache, dag_id, version, hash).map(std::sync::Arc::clone)
            {
                Some(tasks) => tasks,
                None => {
                    let tasks = std::sync::Arc::new(
                        airflow_dags::task_settings::DagTasks::from_data(&data),
                    );
                    cache.insert(
                        dag_id.to_string(),
                        (version.to_string(), hash.to_string(), tasks.clone()),
                    );
                    tasks
                }
            }
        };

        let dag = data.get("dag").unwrap_or(&Value::Null);
        let mut facts = crate::state::DagFacts::from_tasks(&tasks, dag);
        // A document without the key takes `[core] max_consecutive_failed_dag_runs_per_dag`, the
        // value 3.4.1 folds in at parse time (`Dag.__init__`, `fill_config_defaults`).
        facts.max_consecutive_failed_dag_runs =
            crate::state::auto_pause_limit(dag, self.config.max_consecutive_failed_dag_runs);
        let facts = std::sync::Arc::new(facts);
        self.dag_cache.lock().expect("dag cache").insert(
            dag_id,
            version.to_string(),
            hash.to_string(),
            facts.clone(),
        );
        Ok(Some(facts))
    }

    /// Plain version reconcile once per pass: changed, rewritten or deleted Dags leave the cache.
    pub(super) async fn reconcile_dag_cache(&self) -> Result<(), SchedulerError> {
        let dag_ids = self.dag_cache.lock().expect("dag cache").dag_ids();
        if dag_ids.is_empty() {
            return Ok(());
        }
        let current = super::latest_dag_versions(self.pool, &dag_ids).await?;
        self.dag_cache
            .lock()
            .expect("dag cache")
            .reconcile(&current);
        let current_keys: HashSet<String> = current
            .iter()
            .map(|(dag_id, version, _)| format!("{dag_id}@{version}"))
            .collect();
        self.warned_asset_timetables
            .lock()
            .expect("warned asset timetables")
            .retain(|key| current_keys.contains(key));
        Ok(())
    }

    /// `_schedule_dag_run` for one run: lock the row, then timeout, integrity, dependencies, run
    /// state and `schedule_tis` in one transaction. Errors roll back and put the run in backoff.
    /// `needs_verify` and `batch_version` are the batch decision of `running_runs`
    /// (`_verify_integrity_if_dag_changed`), repeated here when the version moved in between.
    pub(super) async fn schedule_run(
        &self,
        dag_id: &str,
        run_id: &str,
        needs_verify: bool,
        batch_version: Option<&str>,
    ) -> Result<usize, SchedulerError> {
        let key = format!("{dag_id}.{run_id}");
        if self.in_backoff(&key) {
            return Ok(0);
        }
        let mut tx = self.pool.begin().await?;
        let locked = sqlx::query(
            "select id, bundle_version, created_dag_version_id::text as created_dag_version_id, \
                    logical_date, context_carrier \
               from dag_run where dag_id = $1 and run_id = $2 and state = 'running' \
              for update skip locked",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(locked) = locked else {
            tx.rollback().await?;
            return Ok(0);
        };
        let bundle_version: Option<String> = locked.try_get("bundle_version")?;
        let run_version = super::dag_changed::RunVersion::from_run(
            bundle_version.as_deref(),
            locked
                .try_get::<Option<String>, _>("created_dag_version_id")?
                .as_deref(),
        );
        let logical_date: Option<DateTime<Utc>> = locked.get("logical_date");
        let carrier: Option<Value> = locked.try_get("context_carrier")?;
        let carrier = carrier
            .and_then(|value| value.get("__var").cloned())
            .unwrap_or(Value::Null);
        let outcome: Result<usize, SchedulerError> = async {
            let requested_version = match &run_version {
                super::dag_changed::RunVersion::Pinned(version) => Some(version.as_str()),
                super::dag_changed::RunVersion::Latest => None,
            };
            let Some((facts, version)) = self
                .dag_facts(&mut tx, dag_id, requested_version)
                .await?
            else {
                // `get_dag_for_run` returns None for a pinned version that no longer exists:
                // the reference logs and skips the run instead of failing the pass.
                if requested_version.is_some() {
                    println!(
                        "airflow-scheduler: run {run_id} of {dag_id} is pinned to a missing Dag version; skipping"
                    );
                    return Ok(0);
                }
                return Err(super::dag_data_error(
                    dag_id,
                    None,
                    "no serialized DAG version",
                ));
            };
            if facts.fail_fast {
                // The real fail_fast lands with the executor integration (PR3); until then
                // the Dag must not fail silently.
                self.warn_unsupported(&mut tx, dag_id, "", "fail_fast")
                    .await?;
            }
            if self
                .handle_run_timeout(&mut tx, dag_id, run_id, &facts, &version)
                .await?
            {
                return Ok(1);
            }
            // `SJR:3404-3406`: a logical date in the future stops the run before anything else.
            if logical_date.is_some_and(|date| date > Utc::now()) {
                println!(
                    "airflow-scheduler: logical date is in the future: {dag_id}/{run_id}"
                );
                return Ok(0);
            }
            // `_verify_integrity_if_dag_changed` (`SJR:3441-3477`) runs after the timeout and
            // before `update_state`; a run with a bundle version never verifies (`SJR:3408`).
            // The batch decided before the lock: repeat it when the version moved in between.
            let verify_eligible = bundle_version.as_deref().is_none_or(str::is_empty);
            let needs_verify = verify_eligible
                && super::dag_changed::needs_verify(
                    &mut tx,
                    dag_id,
                    run_id,
                    &version,
                    batch_version,
                    needs_verify,
                )
                .await?;
            if needs_verify {
                let Some(data) = super::dag_document(&mut *tx, dag_id, &version).await? else {
                    return Err(super::dag_data_error(
                        dag_id,
                        Some(&version),
                        "serialized DAG data is missing",
                    ));
                };
                super::dag_changed::verify_if_dag_changed(
                    &mut tx,
                    dag_id,
                    run_id,
                    &version,
                    &data,
                    logical_date,
                    &carrier,
                )
                .await?;
            }
            let ready = self.get_ready(&mut tx, dag_id, run_id, &facts).await?;
            let actions = self
                .update_run_state(&mut tx, dag_id, run_id, &ready, &facts, &version)
                .await?;
            if actions == 0 {
                return self
                    .schedule_tis(&mut tx, dag_id, run_id, &facts, &ready)
                    .await;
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
        version: &str,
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
        let finished: Option<String> = sqlx::query_scalar(
            "update dag_run set state = 'failed', end_date = now() \
             where dag_id = $1 and run_id = $2 and state = 'running' returning run_type",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some(run_type) = finished else {
            return Ok(false);
        };
        sqlx::query(
            r#"
            update task_instance
               set state = 'skipped',
                   start_date = coalesce(start_date, now()),
                   end_date = coalesce(end_date, now()),
                   duration = extract(epoch from (coalesce(end_date, now())
                                                 - coalesce(start_date, now()))),
                   retry_reason = case when state = 'up_for_retry' then null else retry_reason end,
                   retry_delay_override = case when state = 'up_for_retry' then null
                                               else retry_delay_override end,
                   retry_at = case when state = 'up_for_retry' then null else retry_at end,
                   updated_at = now()
             where dag_id = $1 and run_id = $2 and working_set
               and (state is null or state not in
                    ('success', 'failed', 'skipped', 'removed', 'upstream_failed'))
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .execute(&mut **tx)
        .await?;
        if run_type != "backfill" {
            self.refresh_exceeds_max_active_runs(tx, dag_id).await?;
        }
        println!("airflow-scheduler: run {run_id} of {dag_id} timed out");
        self.produce_dag_callback(tx, dag_id, run_id, true, "timed_out", version)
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
        let rows = load_ti_rows(tx, dag_id, run_id).await?;

        // `_filter_tis_and_exclude_removed`: a TI whose task left the Dag becomes removed.
        let known: Vec<String> = facts.tasks.keys().cloned().collect();
        outcome.changed |= sqlx::query(
            "update task_instance set state = 'removed', updated_at = now() \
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

        let (mut by_task, ids) = grouped_rows(&rows, facts);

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
            // The first run of a backfill has no past to look at (`sort_ordinal == 1`).
            let first_in_backfill: bool = sqlx::query_scalar(
                r#"
                select exists (
                    select 1 from dag_run r
                      join backfill_dag_run b on b.dag_run_id = r.id
                     where r.dag_id = $1 and r.run_id = $2 and b.sort_ordinal = 1)
                "#,
            )
            .bind(dag_id)
            .bind(run_id)
            .fetch_one(&mut **tx)
            .await?;
            if first_in_backfill {
                None
            } else {
                previous_run_states(tx, dag_id, run_id, facts.catchup).await?
            }
        } else {
            None
        };

        // `_has_any_prior_tis` for `ignore_first_depends_on_past`, only for the tasks that
        // can use it (see [`prior_ti_candidates`]) and nothing otherwise.
        let prior_tis = has_any_prior_tis(
            tx,
            dag_id,
            run_id,
            &prior_ti_candidates(facts, previous.as_ref()),
        )
        .await?;

        // `skipmixin_key` XComs of the run, one query, keyed by (task, map index): a branch
        // decides once per map index, not once per task.
        let skip: HashMap<(String, i32), (Option<String>, Value)> = sqlx::query(
            r#"
            select ti.task_id, ti.region_index, ti.state, x.value
              from xcom_v2 x
              join task_instance ti on ti.id = x.task_instance_id
             where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set
               and x.key = 'skipmixin_key'
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(&mut **tx)
        .await?
        .iter()
        .filter_map(|row| {
            let value: Option<Value> = row.get("value");
            value.map(|value| {
                (
                    (row.get::<String, _>("task_id"), row.get("region_index")),
                    (row.get("state"), value),
                )
            })
        })
        .collect();

        // The map-index math of the trigger rules and the revision of expanded lengths: the
        // lengths are resolved once for the whole pass, only when a task is mapped.
        let mapped_pass = if facts.mapped.is_empty() {
            None
        } else {
            Some(crate::mapped::MappedPass::load(tx, dag_id, run_id, facts).await?)
        };

        // The mapped groups' SkipMixin decisions, grouped once for the whole pass.
        let group_skips = group_skip_decisions(facts, &by_task, &skip);
        // `revised_expansion_keys`: the removed indexes of every `(task, region)` already
        // revised in this pass, so a task with many indexes is revised once.
        let mut revised_regions: HashMap<(String, String), Vec<i32>> = HashMap::new();

        let now = Utc::now();
        let retry_deadlines = compute_retry_deadlines(tx, dag_id, run_id, &ids, facts).await?;
        // Dag order, not `HashMap` order: what a revision changes is then seen by the tasks
        // declared after the revised one, the same way on every pass.
        let position: HashMap<&str, usize> = facts
            .order
            .iter()
            .enumerate()
            .map(|(position, task_id)| (task_id.as_str(), position))
            .collect();
        let mut in_dag_order: Vec<_> = ids.iter().collect();
        in_dag_order.sort_unstable_by_key(|((task_id, region), _)| {
            (position.get(task_id.as_str()), task_id, *region)
        });
        let mut pending_revision: Option<(&str, crate::mapped::Revised)> = None;
        for ((task_id, region), (id, old_state, retry_at, region_id)) in in_dag_order {
            // Applied here because the previous iteration still borrowed `by_task`.
            if let Some((revised_task, revised)) = pending_revision.take() {
                apply_revision(&mut by_task, revised_task, &revised);
            }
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
                if retry_at.is_none()
                    && let Some(deadline) = retry_deadlines.get(id.as_str()).copied()
                {
                    sqlx::query(
                        "update task_instance set retry_at = $2, updated_at = now() \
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
                let setup_rows =
                    selected_setup_rows(facts, &by_task, task_id, *region, mapped_pass.as_ref());
                let action = match facts.setup_verdict(&setup_rows) {
                    state::SetupVerdict::UpstreamFailed => Some(ReadyAction::UpstreamFailed),
                    state::SetupVerdict::Skipped => Some(ReadyAction::Skipped),
                    state::SetupVerdict::Wait => continue,
                    state::SetupVerdict::Pass => None,
                };
                if let Some(action) = action {
                    outcome.changed = true;
                    outcome.ready.push(ReadyTi {
                        id: id.clone(),
                        task_id: task_id.clone(),
                        old_state: old_state.clone(),
                        action,
                    });
                    continue;
                }
            }

            // `NotPreviouslySkippedDep`: a SkipMixin decision decides for the same map index.
            let skip_decision =
                not_previously_skipped(facts, &by_task, &skip, &group_skips, task_id, *region);
            // Teardown scope: the indirect in-scope tasks of its setup must finish first.
            let teardown_pending =
                teardown_pending(facts, &by_task, task_id, *region, mapped_pass.as_ref());

            let downstream_state: Option<String> = if task.wait_for_downstream {
                previous.as_ref().and_then(|(_, states)| {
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
                    .filter(|(logical_date, _)| {
                        // With catchup, a previous run older than the task's start date is the
                        // first one for the task (`PrevDagrunDep`).
                        !(facts.catchup
                            && task.start_date.is_some_and(|start| *logical_date < start))
                    })
                    .map(|(_, states)| airflow_readiness::PreviousRun {
                        task_state: states.get(task_id).and_then(|attempts| {
                            state::aggregate_state(attempts.iter().map(|state| state.as_deref()))
                        }),
                        downstream_state: downstream_state.as_deref(),
                    })
                    .filter(|run| {
                        // `ignore_first_depends_on_past`: no instance in the previous run and
                        // none ever before passes as the first instance of the task.
                        !(run.task_state.is_none()
                            && task.ignore_first_depends_on_past
                            && !prior_tis.contains(task_id))
                    })
            } else {
                None
            };

            let selection =
                upstream_selection(facts, &by_task, task_id, *region, mapped_pass.as_ref());
            let trigger_rule_deferred = trigger_rule_deferred(facts, task_id, *region, &selection);
            let upstream = selection.states;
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
                trigger_rule_deferred,
                previous_run: previous_run.as_ref(),
                ignore_first_depends_on_past: task.ignore_first_depends_on_past,
                skip: skip_decision,
                now,
            };
            let verdict = airflow_readiness::is_ready(&ti, &upstream);
            match verdict {
                airflow_readiness::Ready::Ready if scheduleable => {
                    // `_expand_mapped_task_if_needed`: a placeholder that became ready is
                    // resolved before it could be executed as map index -1.
                    let expansion = match facts.mapped.get(task_id) {
                        Some(mapped) if *region < 0 => Some(
                            crate::mapped::expand_placeholder(
                                tx, dag_id, run_id, task_id, id, mapped, facts,
                            )
                            .await?,
                        ),
                        _ => None,
                    };
                    match expansion {
                        Some(crate::mapped::Expanded::Happened) => outcome.changed = true,
                        Some(crate::mapped::Expanded::Deferred) => {}
                        None => {
                            // `_revise_map_indexes_if_mapped`: once per task and region, the
                            // expanded length may have changed after a producer re-ran. It can
                            // mark this very instance removed, so check before scheduling it.
                            if facts.mapped.contains_key(task_id) {
                                let Some(region_id) = region_id.clone() else {
                                    // No region: not an expanded instance, nothing to revise.
                                    outcome.ready.push(ReadyTi {
                                        id: id.clone(),
                                        task_id: task_id.clone(),
                                        old_state: old_state.clone(),
                                        action: ReadyAction::Schedule,
                                    });
                                    continue;
                                };
                                let key = (task_id.clone(), region_id);
                                if !revised_regions.contains_key(&key) {
                                    let mapped_pass =
                                        mapped_pass.as_ref().expect("loaded when a task is mapped");
                                    let revised = crate::mapped::revise_map_indexes(
                                        tx,
                                        dag_id,
                                        run_id,
                                        task_id,
                                        id,
                                        mapped_pass,
                                    )
                                    .await?;
                                    for created_id in &revised.created {
                                        outcome.ready.push(ReadyTi {
                                            id: created_id.clone(),
                                            task_id: task_id.clone(),
                                            old_state: None,
                                            action: ReadyAction::Schedule,
                                        });
                                    }
                                    outcome.changed |= revised.changed;
                                    revised_regions.insert(key.clone(), revised.removed.clone());
                                    pending_revision = Some((task_id, revised));
                                }
                                if revised_regions[&key].contains(region) {
                                    // The reference re-checks the state after the revision:
                                    // this instance is REMOVED and must not be scheduled.
                                    continue;
                                }
                            }
                            outcome.ready.push(ReadyTi {
                                id: id.clone(),
                                task_id: task_id.clone(),
                                old_state: old_state.clone(),
                                action: ReadyAction::Schedule,
                            });
                        }
                    }
                }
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

        if let Some((revised_task, revised)) = pending_revision {
            apply_revision(&mut by_task, revised_task, &revised);
        }
        outcome.runnable = outcome.runnable || outcome.changed || !outcome.ready.is_empty();
        for (task_id, states) in &by_task {
            let task = &facts.tasks[task_id];
            for (_, state) in states {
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
            .map(|(_, state)| state)
            .filter(|state| state.as_deref() != Some("removed"))
            .cloned()
            .collect();
        Ok(outcome)
    }

    /// `schedule_tis`: apply the ready actions with state-checked writes, short-circuiting
    /// trivial `EmptyOperator`s to success and deferring a `start_from_trigger` task (its trigger
    /// row is created here, `start_from_trigger.rs`) instead of queueing it to a worker. A task
    /// with no start trigger args falls through to normal scheduling, as in 3.4.1.
    async fn schedule_tis(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        facts: &crate::state::DagFacts,
        ready: &ReadyOutcome,
    ) -> Result<usize, SchedulerError> {
        self.retry_hook(tx, dag_id, run_id, ready).await?;
        let mut count = 0;
        // The team is a property of the Dag's bundle: read it once per Dag, not once per TI.
        let mut team: Option<Option<String>> = None;
        for item in &ready.ready {
            let task = facts.tasks.get(&item.task_id);
            if item.action == ReadyAction::Schedule
                && let Some(task) = task
                && task.start_from_trigger
                && !task.runs_inline()
            {
                if team.is_none() {
                    team = Some(crate::start_from_trigger::dag_team(tx, dag_id).await?);
                }
                match crate::start_from_trigger::defer(
                    tx,
                    &item.id,
                    item.old_state.as_deref(),
                    team.as_ref().and_then(Option::as_deref),
                    task,
                )
                .await?
                {
                    // Deferred: the triggerer starts it. Superseded: the row changed, so the
                    // stale ready item is not scheduled either.
                    crate::start_from_trigger::Outcome::Deferred
                    | crate::start_from_trigger::Outcome::Superseded => continue,
                    crate::start_from_trigger::Outcome::Unreadable => {
                        let err = task.start_trigger_args_error.as_deref().unwrap_or_default();
                        self.warn_invalid_start_trigger_args(tx, dag_id, &item.task_id, err)
                            .await?;
                        continue;
                    }
                    // No start_trigger_args: schedule it like a normal task (3.4.1 defer_task
                    // returns False, so schedule_tis queues it).
                    crate::start_from_trigger::Outcome::NoArgs => {}
                }
            }
            count += write_ready(tx, item, task).await? as usize;
        }
        Ok(count)
    }

    /// `schedule_tis` first refreshes every `up_for_retry` instance from its task
    /// (`dagrun.py:2705-2715`), and `refresh_from_task` re-runs `task_instance_mutation_hook`
    /// (`taskinstance.py:1602`). The hook's changed columns are written before the state write;
    /// with no hook registered nothing here runs.
    async fn retry_hook(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        ready: &ReadyOutcome,
    ) -> Result<(), SchedulerError> {
        use airflow_dags::ti_mutation;

        if !ti_mutation::enabled() {
            return Ok(());
        }
        let retried: Vec<&ReadyTi> = ready
            .ready
            .iter()
            .filter(|item| {
                item.action == ReadyAction::Schedule
                    && item.old_state.as_deref() == Some("up_for_retry")
            })
            .collect();
        if retried.is_empty() {
            return Ok(());
        }
        let ids: Vec<String> = retried.iter().map(|item| item.id.clone()).collect();
        let version_rows = sqlx::query(
            r#"
            select ti.id::text as id,
                   coalesce(ti.dag_version_id, dr.created_dag_version_id)::text as version
              from task_instance ti
              join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
             where ti.id::text = any($1::text[])
            "#,
        )
        .bind(&ids)
        .fetch_all(&mut **tx)
        .await?;
        let mut version_by_id: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        for row in version_rows {
            let id: String = row.get("id");
            let version: Option<String> = row.try_get("version")?;
            if let Some(version) = version.filter(|value| !value.is_empty()) {
                version_by_id.insert(id, version);
            } else {
                eprintln!(
                    "airflow-scheduler: skipping retry mutation hook for {dag_id} {id}: dag version is missing"
                );
            }
        }
        let run = ti_mutation::run_payload(tx, dag_id, run_id).await?;
        let rows: Vec<Value> = sqlx::query_scalar(
            "select to_jsonb(ti) from task_instance ti where ti.id::text = any($1::text[])",
        )
        .bind(&ids)
        .fetch_all(&mut **tx)
        .await?;
        let mut by_id: std::collections::HashMap<String, Value> = std::collections::HashMap::new();
        for row in rows {
            let Some(id) = row.get("id").and_then(Value::as_str) else {
                return Err(super::dag_data_error(
                    dag_id,
                    None,
                    "task instance row is missing id",
                ));
            };
            by_id.insert(id.to_string(), row);
        }
        let mut grouped: std::collections::BTreeMap<String, Vec<ti_mutation::TiPayload>> =
            std::collections::BTreeMap::new();
        for item in &retried {
            let Some(version) = version_by_id.get(&item.id).cloned() else {
                eprintln!(
                    "airflow-scheduler: skipping retry mutation hook for {dag_id} {}: dag version is missing",
                    item.id
                );
                continue;
            };
            let Some(row) = by_id.get(&item.id).cloned() else {
                return Err(super::dag_data_error(
                    dag_id,
                    Some(&version),
                    format!("task instance row is missing for {}", item.id),
                ));
            };
            let Some(region_id) = row.get("region_id").and_then(Value::as_str) else {
                return Err(super::dag_data_error(
                    dag_id,
                    Some(&version),
                    format!("task instance row is missing region_id for {}", item.id),
                ));
            };
            let Some(region_index) = row.get("region_index").and_then(Value::as_i64) else {
                return Err(super::dag_data_error(
                    dag_id,
                    Some(&version),
                    format!("task instance row is missing region_index for {}", item.id),
                ));
            };
            grouped
                .entry(version.clone())
                .or_default()
                .push(ti_mutation::TiPayload {
                    id: item.id.clone(),
                    task_id: item.task_id.clone(),
                    run_id: run_id.to_string(),
                    region_id: region_id.to_string(),
                    region_index: region_index as i32,
                    dag_version_id: Some(version),
                    row,
                });
        }
        for (version, payloads) in grouped {
            let Some(data) = super::dag_document(&mut **tx, dag_id, &version).await? else {
                return Err(super::dag_data_error(
                    dag_id,
                    Some(&version),
                    "serialized DAG data is missing",
                ));
            };
            let document = ti_mutation::DagDocument {
                version_id: &version,
                data: &data,
            };
            let mut results =
                ti_mutation::mutate(ti_mutation::Mode::Refresh, &document, &run, &payloads)
                    .await
                    .map_err(|error| {
                        SchedulerError::DagData(DagDataError {
                            dag_id: dag_id.to_string(),
                            version: Some(version.clone()),
                            reason: error.to_string(),
                        })
                    })?;
            for result in &mut results {
                for blocked in [
                    "state",
                    "try_number",
                    "queued_dttm",
                    "scheduled_dttm",
                    "queued_by_job_id",
                ] {
                    result.changes.remove(blocked);
                }
            }
            ti_mutation::apply_changes_when_state(tx, &by_id, &results, "up_for_retry").await?;
        }
        Ok(())
    }

    /// `DagRun.update_state`: the run's terminal state from its effective leaves, plus the
    /// deadlock branch, producing the Dag callback on a transition.
    /// `_set_exceeds_max_active_runs` from the database (`SJR:3355-3356,3419-3420`): a finished
    /// non-backfill run frees the Dag, so a `max_active_runs` Dag is selected again without a
    /// parse. 3.4.1 does not do this when a run is finished outside the scheduler (API mark,
    /// delete, clear); the flag then clears on the next Dag parse.
    async fn refresh_exceeds_max_active_runs(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
    ) -> Result<(), SchedulerError> {
        sqlx::query(
            r#"
            update dag d
               set exceeds_max_non_backfill = (
                   select count(*) from dag_run r
                    where r.dag_id = d.dag_id
                      and r.state in ('queued', 'running')
                      and r.run_type != 'backfill'
               ) >= coalesce(d.max_active_runs, 0)
             where d.dag_id = $1
            "#,
        )
        .bind(dag_id)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    async fn update_run_state(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        outcome: &ReadyOutcome,
        facts: &crate::state::DagFacts,
        version: &str,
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
        let finished: Option<String> = sqlx::query_scalar(
            "update dag_run set state = $3, end_date = now() \
             where dag_id = $1 and run_id = $2 and state = 'running' returning run_type",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(next)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(run_type) = finished {
            if run_type != "backfill" {
                self.refresh_exceeds_max_active_runs(tx, dag_id).await?;
            }
            if verdict == RunVerdict::Deadlocked {
                println!(
                    "airflow-scheduler: task deadlock (no runnable tasks); marking {dag_id}/{run_id} failed"
                );
            }
            self.produce_dag_callback(
                tx,
                dag_id,
                run_id,
                verdict != RunVerdict::Success,
                reason,
                version,
            )
            .await?;
            // `_check_last_n_dagruns_failed` is called only from the task-failure branch in
            // 3.4.1, never for a deadlock, a timeout or an API-set state. The run row above is
            // already failed in this transaction, so the last-N query counts it.
            if verdict == RunVerdict::Failed {
                crate::auto_pause::check_last_n_dagruns_failed(
                    tx,
                    dag_id,
                    facts.max_consecutive_failed_dag_runs,
                )
                .await?;
            }
            return Ok(1);
        }
        Ok(0)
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
        version: &str,
    ) -> Result<usize, SchedulerError> {
        let dag: Option<(Option<String>, Option<String>)> =
            sqlx::query_as("select relative_fileloc, bundle_name from dag where dag_id = $1")
                .bind(dag_id)
                .fetch_optional(&mut **tx)
                .await?;
        let Some((filepath, bundle_name)) = dag else {
            return Ok(0);
        };
        // `get_dag_for_run`: the run's own version, never another Dag version.
        let Some(data) = super::dag_document(&mut **tx, dag_id, version).await? else {
            return Ok(0);
        };
        let dag = data.get("dag").unwrap_or(&Value::Null);
        let has_success = dag.get("has_on_success_callback").and_then(Value::as_bool);
        let has_failure = dag.get("has_on_failure_callback").and_then(Value::as_bool);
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

    /// A start-from-trigger task whose args are present but unreadable: warn and do not start it.
    async fn warn_invalid_start_trigger_args(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        task_id: &str,
        err: &str,
    ) -> Result<(), SchedulerError> {
        let message = format!(
            "Rust scheduler: start_from_trigger args could not be read (task {task_id}); \
             the task was not started: {err}. See \
             docs/FUNCTIONAL_GAPS_SCHEDULER.md#start_from_trigger"
        );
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
                       retry_at = null, retry_delay_override = null, retry_reason = null,
                       updated_at = now()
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
                   retry_at = null, retry_delay_override = null, retry_reason = null,
                   updated_at = now()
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
            // `TaskInstance.set_state`: stamp the attempt's dates and leave the retry fields
            // behind when the pending attempt never runs.
            sqlx::query(
                r#"
                update task_instance
                   set state = $2,
                       start_date = coalesce(start_date, now()),
                       end_date = coalesce(end_date, now()),
                       duration = extract(epoch from (coalesce(end_date, now())
                                                     - coalesce(start_date, now()))),
                       retry_reason = case when $3 = 'up_for_retry' then null else retry_reason end,
                       retry_delay_override = case when $3 = 'up_for_retry' then null
                                                   else retry_delay_override end,
                       retry_at = case when $3 = 'up_for_retry' then null else retry_at end,
                       updated_at = now()
                 where id = $1::uuid and state is not distinct from $3
                "#,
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
impl Scheduler {
    async fn get_ready_for_test(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        facts: &crate::state::DagFacts,
    ) -> Result<ReadyOutcome, SchedulerError> {
        self.get_ready(tx, dag_id, run_id, facts).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapped_group(id: &str) -> crate::mapped::MappedFacts {
        crate::mapped::MappedFacts {
            groups: vec![airflow_dags::task_settings::MappedGroup {
                group_id: id.to_string(),
                input: json!({"type": "list-of-dicts", "value": [1, 2, 3]}),
            }],
            ..Default::default()
        }
    }

    fn pass(group: usize, instances: &[(&str, usize)]) -> crate::mapped::MappedPass {
        crate::mapped::MappedPass::with_counts(
            HashMap::from([("g".to_string(), Some(group))]),
            instances
                .iter()
                .map(|(task, count)| (task.to_string(), Some(*count)))
                .collect(),
        )
    }

    /// A Dag `a -> b -> c` where `a` and `b` are in the mapped group `g`; `d` is a mapped
    /// operator outside it.
    fn mapped_dag() -> crate::state::DagFacts {
        let task = |task_id: &str| TaskFacts::from_effective(task_id, &json!({}), None).unwrap();
        let mut facts = crate::state::DagFacts::default();
        for task_id in ["a", "b", "c", "d"] {
            facts.tasks.insert(task_id.to_string(), task(task_id));
        }
        facts.tasks.get_mut("d").unwrap().is_mapped = true;
        facts
            .upstream
            .insert("b".to_string(), vec!["a".to_string()]);
        facts
            .upstream
            .insert("c".to_string(), vec!["a".to_string()]);
        facts
            .upstream
            .insert("d".to_string(), vec!["a".to_string()]);
        facts.mapped.insert("a".to_string(), mapped_group("g"));
        facts.mapped.insert("b".to_string(), mapped_group("g"));
        facts.mapped.insert("d".to_string(), Default::default());
        facts
    }

    fn group_states() -> HashMap<String, Vec<(i32, Option<String>)>> {
        HashMap::from([(
            "a".to_string(),
            vec![
                (-1, None),
                (0, Some("failed".to_string())),
                (1, Some("success".to_string())),
                (2, Some("success".to_string())),
            ],
        )])
    }

    #[test]
    fn a_failed_index_only_fails_the_dependent_instances() {
        let facts = mapped_dag();
        let states = group_states();
        let pass = pass(3, &[("a", 3), ("b", 3)]);
        // b[1] depends on a[1] alone: a[0]'s failure does not reach it.
        // The unexpanded upstream row is always kept next to the matching index.
        assert_eq!(
            upstream_selection(&facts, &states, "b", 1, Some(&pass)).states,
            vec![("a".to_string(), None), ("a".to_string(), Some("success"))]
        );
        assert_eq!(
            upstream_selection(&facts, &states, "b", 0, Some(&pass)).states,
            vec![("a".to_string(), None), ("a".to_string(), Some("failed"))]
        );
        // The placeholder of an all_success task only waits for the upstream placeholder.
        assert_eq!(
            upstream_selection(&facts, &states, "b", -1, Some(&pass)).states,
            vec![("a".to_string(), None)]
        );
        // A fast trigger rule (one_failed) of the placeholder depends on every instance.
        let mut facts = facts;
        facts.tasks.get_mut("b").unwrap().trigger_rule = airflow_readiness::TriggerRule::OneFailed;
        assert_eq!(
            upstream_selection(&facts, &states, "b", -1, Some(&pass))
                .states
                .len(),
            4
        );
    }

    #[test]
    fn tasks_outside_the_group_keep_every_upstream_instance() {
        let facts = mapped_dag();
        let states = group_states();
        let pass = pass(3, &[("a", 3), ("b", 3)]);
        // A plain downstream task sees every upstream row.
        assert_eq!(
            upstream_selection(&facts, &states, "c", 0, Some(&pass))
                .states
                .len(),
            4
        );
        // A mapped task whose own expansion is not in the group: no common mapped group.
        assert_eq!(
            upstream_selection(&facts, &states, "d", 1, Some(&pass))
                .states
                .len(),
            4
        );
    }

    fn rows(states: &[(i32, Option<&str>)]) -> Vec<(i32, Option<String>)> {
        states
            .iter()
            .map(|(index, state)| (*index, state.map(str::to_string)))
            .collect()
    }

    #[test]
    fn the_setup_constraint_follows_the_index_of_the_group() {
        let task = |task_id: &str| TaskFacts::from_effective(task_id, &json!({}), None).unwrap();
        let mut facts = crate::state::DagFacts::default();
        for task_id in ["setup", "middle", "work"] {
            facts.tasks.insert(task_id.to_string(), task(task_id));
        }
        facts.tasks.get_mut("setup").unwrap().is_setup = true;
        // The setup is an indirect ancestor: middle is the direct upstream of work.
        facts
            .upstream
            .insert("middle".to_string(), vec!["setup".to_string()]);
        facts
            .upstream
            .insert("work".to_string(), vec!["middle".to_string()]);
        facts
            .setup_ancestors
            .insert("work".to_string(), vec!["setup".to_string()]);
        facts.mapped.insert("setup".to_string(), mapped_group("g"));
        facts.mapped.insert("work".to_string(), mapped_group("g"));
        let pass = pass(3, &[("setup", 3), ("work", 3)]);
        let by_task = HashMap::from([(
            "setup".to_string(),
            rows(&[
                (0, Some("failed")),
                (1, Some("success")),
                (2, Some("success")),
            ]),
        )]);

        // work[1] only sees setup[1]: setup[0]'s failure does not reach it.
        let selected = selected_setup_rows(&facts, &by_task, "work", 1, Some(&pass));
        assert_eq!(facts.setup_verdict(&selected), state::SetupVerdict::Pass);
        // Without the selection every row was walked and work[1] failed upstream.
        let every_row = HashMap::from([("setup".to_string(), by_task["setup"].clone())]);
        assert_eq!(
            facts.setup_verdict(&every_row),
            state::SetupVerdict::UpstreamFailed
        );
        let selected = selected_setup_rows(&facts, &by_task, "work", 0, Some(&pass));
        assert_eq!(
            facts.setup_verdict(&selected),
            state::SetupVerdict::UpstreamFailed
        );

        // A mapped setup with no relevant row contributes nothing (the placeholder must not
        // hang)...
        let empty = HashMap::from([("setup".to_string(), Vec::new())]);
        assert_eq!(facts.setup_verdict(&empty), state::SetupVerdict::Pass);
        // ...but an unmapped one without a row is still one expected upstream.
        facts.mapped.remove("setup");
        assert_eq!(facts.setup_verdict(&empty), state::SetupVerdict::Wait);

        // A direct setup is left to the trigger rule.
        facts.mapped.insert("setup".to_string(), mapped_group("g"));
        facts
            .upstream
            .insert("work".to_string(), vec!["setup".to_string()]);
        assert!(selected_setup_rows(&facts, &by_task, "work", 1, Some(&pass)).is_empty());
    }

    #[test]
    fn the_summary_instance_defers_to_the_expanded_instances() {
        let mut facts = mapped_dag();
        facts.tasks.get_mut("b").unwrap().trigger_rule =
            airflow_readiness::TriggerRule::NoneFailedMinOneSuccess;
        let pass = pass(3, &[("a", 3), ("b", 3)]);
        // a is expanded: the summary instance of b selects none of its rows.
        let expanded = HashMap::from([(
            "a".to_string(),
            rows(&[
                (0, Some("success")),
                (1, Some("success")),
                (2, Some("success")),
            ]),
        )]);
        let selection = upstream_selection(&facts, &expanded, "b", -1, Some(&pass));
        assert!(selection.expansion);
        assert_eq!(selection.tasks_with_rows, 0);
        assert!(trigger_rule_deferred(&facts, "b", -1, &selection));

        let ti = airflow_readiness::TiState::new(
            None,
            airflow_readiness::TriggerRule::NoneFailedMinOneSuccess,
            Utc::now(),
        );
        // An outside upstream that was skipped would skip the summary instance...
        let upstream = vec![("a".to_string(), Some("skipped"))];
        assert_eq!(
            airflow_readiness::is_ready(&ti, &upstream),
            airflow_readiness::Ready::Skipped
        );
        // ...but the expanded instances decide instead.
        let deferred = airflow_readiness::TiState {
            trigger_rule_deferred: true,
            ..ti.clone()
        };
        assert_eq!(
            airflow_readiness::is_ready(&deferred, &upstream),
            airflow_readiness::Ready::Ready
        );

        // Before a expands (its placeholder row is there) the summary instance is evaluated.
        let placeholder = group_states();
        let selection = upstream_selection(&facts, &placeholder, "b", -1, Some(&pass));
        assert!(!trigger_rule_deferred(&facts, "b", -1, &selection));
    }

    #[test]
    fn the_teardown_scope_counts_only_the_relevant_rows() {
        let task = |task_id: &str| TaskFacts::from_effective(task_id, &json!({}), None).unwrap();
        let mut facts = crate::state::DagFacts::default();
        for task_id in ["s", "w", "x", "td"] {
            facts.tasks.insert(task_id.to_string(), task(task_id));
        }
        facts.tasks.get_mut("s").unwrap().is_setup = true;
        facts.tasks.get_mut("td").unwrap().is_teardown = true;
        // s -> w -> x -> td and s -> x, s -> td: w is between the setup and the teardown
        // without being a direct upstream of the teardown.
        facts
            .upstream
            .insert("w".to_string(), vec!["s".to_string()]);
        facts
            .upstream
            .insert("x".to_string(), vec!["w".to_string(), "s".to_string()]);
        facts
            .upstream
            .insert("td".to_string(), vec!["x".to_string(), "s".to_string()]);
        facts.tasks.get_mut("td").unwrap().upstream = vec!["x".to_string(), "s".to_string()];
        facts.setup_scope.insert(
            "s".to_string(),
            HashSet::from(["w".to_string(), "x".to_string(), "td".to_string()]),
        );
        facts.mapped.insert("w".to_string(), mapped_group("g"));
        facts.mapped.insert("td".to_string(), mapped_group("g"));
        let pass = pass(3, &[("w", 3), ("td", 3)]);
        let by_task = HashMap::from([(
            "w".to_string(),
            rows(&[
                (0, Some("running")),
                (1, Some("success")),
                (2, Some("success")),
            ]),
        )]);

        // teardown[1] only waits for w[1], not for the still running w[0].
        assert!(!teardown_pending(&facts, &by_task, "td", 1, Some(&pass)));
        assert!(teardown_pending(&facts, &by_task, "td", 0, Some(&pass)));
        // Without the selection every row is walked and teardown[1] waits for w[0].
        assert!(teardown_pending(&facts, &by_task, "td", 1, None));
    }

    #[test]
    fn branch_decisions_follow_the_map_index() {
        use airflow_readiness::SkipDecision;
        let task = |task_id: &str| TaskFacts::from_effective(task_id, &json!({}), None).unwrap();
        let mut facts = crate::state::DagFacts::default();
        for task_id in ["branch", "left", "right", "first", "second"] {
            facts.tasks.insert(task_id.to_string(), task(task_id));
            facts.mapped.insert(task_id.to_string(), mapped_group("g"));
        }
        facts.tasks.get_mut("branch").unwrap().can_skip_downstream = true;
        for child in ["left", "right", "first"] {
            facts
                .upstream
                .insert(child.to_string(), vec!["branch".to_string()]);
        }
        facts
            .upstream
            .insert("second".to_string(), vec!["first".to_string()]);

        let success = Some("success".to_string());
        let skip = HashMap::from([
            (
                ("branch".to_string(), 0),
                (
                    success.clone(),
                    json!({"followed": ["left"], "skipped": ["right"]}),
                ),
            ),
            (
                ("branch".to_string(), 1),
                (
                    success.clone(),
                    json!({"followed": ["right"], "skipped": ["left", "second"]}),
                ),
            ),
        ]);
        let by_task = HashMap::from([(
            "branch".to_string(),
            rows(&[(0, Some("success")), (1, Some("success"))]),
        )]);
        let group_skips = group_skip_decisions(&facts, &by_task, &skip);
        // Index 0 follows left, index 1 follows right.
        assert_eq!(
            not_previously_skipped(&facts, &by_task, &skip, &group_skips, "left", 0),
            SkipDecision::NotSkipped
        );
        assert_eq!(
            not_previously_skipped(&facts, &by_task, &skip, &group_skips, "right", 0),
            SkipDecision::Skip { parent: "branch" }
        );
        assert_eq!(
            not_previously_skipped(&facts, &by_task, &skip, &group_skips, "left", 1),
            SkipDecision::Skip { parent: "branch" }
        );
        assert_eq!(
            not_previously_skipped(&facts, &by_task, &skip, &group_skips, "right", 1),
            SkipDecision::NotSkipped
        );
        // A task further down the group follows the skipped list of its own index.
        assert_eq!(
            not_previously_skipped(&facts, &by_task, &skip, &group_skips, "second", 1),
            SkipDecision::Skip { parent: "branch" }
        );
        assert_eq!(
            not_previously_skipped(&facts, &by_task, &skip, &group_skips, "second", 0),
            SkipDecision::NotSkipped
        );
        // A cleared try that never ran again (failed writer) decides nothing further down.
        let stale = HashMap::from([(
            ("branch".to_string(), 1),
            (
                Some("failed".to_string()),
                json!({"followed": ["right"], "skipped": ["second"]}),
            ),
        )]);
        let failed_writer = HashMap::from([(
            "branch".to_string(),
            rows(&[(0, Some("success")), (1, Some("failed"))]),
        )]);
        let stale_skips = group_skip_decisions(&facts, &failed_writer, &stale);
        assert_eq!(
            not_previously_skipped(&facts, &failed_writer, &stale, &stale_skips, "second", 1),
            SkipDecision::NotSkipped
        );
    }

    /// A gate that was cleared and waits or runs again keeps its old XCom: it must not skip.
    #[test]
    fn an_unfinished_gate_decides_nothing() {
        use airflow_readiness::SkipDecision;
        let task = |task_id: &str| TaskFacts::from_effective(task_id, &json!({}), None).unwrap();
        let mut facts = crate::state::DagFacts::default();
        for task_id in ["branch", "left", "second"] {
            facts.tasks.insert(task_id.to_string(), task(task_id));
            facts.mapped.insert(task_id.to_string(), mapped_group("g"));
        }
        facts.tasks.get_mut("branch").unwrap().can_skip_downstream = true;
        facts
            .upstream
            .insert("left".to_string(), vec!["branch".to_string()]);
        facts
            .upstream
            .insert("second".to_string(), vec!["left".to_string()]);
        let skip = HashMap::from([(
            ("branch".to_string(), 0),
            (None, json!({"followed": ["left"], "skipped": ["second"]})),
        )]);
        for state in [None, Some("running")] {
            let by_task = HashMap::from([("branch".to_string(), rows(&[(0, state)]))]);
            let group_skips = group_skip_decisions(&facts, &by_task, &skip);
            // The direct child and the task further down both wait for the writer.
            assert_eq!(
                not_previously_skipped(&facts, &by_task, &skip, &group_skips, "left", 0),
                SkipDecision::NotSkipped
            );
            assert_eq!(
                not_previously_skipped(&facts, &by_task, &skip, &group_skips, "second", 0),
                SkipDecision::NotSkipped
            );
        }
    }

    /// The old shape scanned every upstream row for every instance (5000 x 5000); the pass
    /// must stay linear in the group size.
    #[test]
    fn a_five_thousand_instance_group_stays_linear() {
        let facts = mapped_dag();
        let states: Vec<(i32, Option<String>)> = (0..5000)
            .map(|index| (index, Some("success".to_string())))
            .collect();
        let by_task = HashMap::from([("a".to_string(), states)]);
        let pass = pass(5000, &[("a", 5000), ("b", 5000)]);

        // The minimum of a few runs keeps a loaded runner from turning the ratio around.
        let mut per_index = std::time::Duration::MAX;
        let mut full_scan = std::time::Duration::MAX;
        for _ in 0..3 {
            let start = std::time::Instant::now();
            for index in 0..5000 {
                assert_eq!(
                    upstream_selection(&facts, &by_task, "b", index, Some(&pass))
                        .states
                        .len(),
                    1
                );
            }
            per_index = per_index.min(start.elapsed());

            let start = std::time::Instant::now();
            for index in 0..5000 {
                let selected: Vec<_> = by_task["a"]
                    .iter()
                    .filter(|(row, _)| *row == index)
                    .map(|(_, state)| ("a", state.as_deref()))
                    .collect();
                assert_eq!(selected.len(), 1);
            }
            full_scan = full_scan.min(start.elapsed());
        }
        println!("5000 instances: per-index pass {per_index:?}, full scan {full_scan:?}");
        assert!(
            per_index * 3 < full_scan,
            "the pass must not scan every upstream row per instance: {per_index:?} vs {full_scan:?}"
        );
    }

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
                retry_reason varchar(100),
                start_date timestamptz,
                end_date timestamptz,
                duration double precision
            );
            insert into task_instance (id, state) values
                ('00000000-0000-0000-0000-000000000001', 'success'),
                ('00000000-0000-0000-0000-000000000002', 'up_for_retry'),
                ('00000000-0000-0000-0000-000000000003', null);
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

        // `TaskInstance.set_state` stamps the attempt: dates and duration are filled.
        let skipped = ReadyTi {
            id: "00000000-0000-0000-0000-000000000003".to_string(),
            task_id: "mapped".to_string(),
            old_state: None,
            action: ReadyAction::Skipped,
        };
        assert_eq!(
            write_ready(&mut tx, &skipped, None).await.expect("write"),
            1
        );
        let (state, start, end, duration): (Option<String>, bool, bool, bool) = sqlx::query_as(
            "select state, start_date is not null, end_date is not null, duration is not null
               from task_instance where id = '00000000-0000-0000-0000-000000000003'",
        )
        .fetch_one(&mut *tx)
        .await
        .expect("read the skipped row");
        assert_eq!(state.as_deref(), Some("skipped"));
        assert!(
            start && end && duration,
            "set_state fills the attempt fields"
        );
        tx.rollback().await.expect("rollback");
    }

    /// A previous run that exists but has no instance of the task: the row comes back with a
    /// NULL task_id and must be skipped, not unwrapped into a panic.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn previous_run_rows_without_a_task_instance_are_skipped() {
        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
        let mut tx = pool.begin().await.expect("transaction");
        sqlx::raw_sql(
            r#"
            create temp table dag_run (
                dag_id varchar(250), run_id varchar(250), logical_date timestamptz,
                run_type varchar(20)
            );
            create temp table task_instance (
                dag_id varchar(250), run_id varchar(250), task_id varchar(250),
                state varchar(20), working_set boolean
            );
            insert into dag_run values
                ('d', 'prev', '2026-01-01T00:00:00Z', 'scheduled'),
                ('d', 'current', '2026-01-02T00:00:00Z', 'manual');
            insert into task_instance values
                ('d', 'prev', 'present', 'success', true);
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");

        let (logical, states) = previous_run_states(&mut tx, "d", "current", false)
            .await
            .expect("a missing task instance must not panic")
            .expect("there is a previous run");
        assert_eq!(
            logical,
            DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        );
        assert_eq!(
            states.get("present").unwrap(),
            &[Some("success".to_string())]
        );
        assert!(!states.contains_key("absent"));
        tx.rollback().await.expect("rollback");
    }

    /// A cache hit must not transfer the document again: with the same version and hash but an
    /// unreadable `data`, only a metadata-first read can still answer.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn a_cache_hit_does_not_read_the_dag_document() {
        use crate::port::SchedulerConfig;
        use std::sync::Mutex;

        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
            .expect("connect");
        let pool: &'static sqlx::PgPool = Box::leak(Box::new(pool));
        let mut tx = pool.begin().await.expect("transaction");
        sqlx::raw_sql(
            r#"
            create temp table dag_version (
                id uuid primary key,
                dag_id varchar(250),
                version_number integer
            );
            insert into dag_version values
                ('00000000-0000-0000-0000-000000000001', 'd', 1);
            create temp table serialized_dag (
                dag_id varchar(250),
                dag_version_id uuid,
                dag_hash varchar(64),
                data jsonb,
                data_compressed bytea
            );
            insert into serialized_dag values
                ('d', '00000000-0000-0000-0000-000000000001', 'hash',
                 '{"dag": {"tasks": [{"__var": {"task_id": "t"}}]}}', null);
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");

        let scheduler = Scheduler {
            pool,
            job_id: 0,
            config: SchedulerConfig {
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
                num_runs: 1,
                only_idle: false,
                max_consecutive_failed_dag_runs: 0,
            },
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            result_source: crate::executor_events::ResultSource::Unsupported,
            warned_asset_timetables: Mutex::new(HashSet::new()),
            partition_unreachable_seen: Mutex::new(HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(HashMap::new()),
            effective: Mutex::new(HashMap::new()),
            executors: Vec::new(),
            local_executor: None,
            warned_pool_lines: Mutex::new(HashSet::new()),
            last_pool_warning: Mutex::new(None),
        };
        let first = scheduler
            .dag_facts(&mut tx, "d", None)
            .await
            .expect("first read")
            .expect("facts")
            .0;
        // Same version and hash, unreadable document: a hit answers from the cache.
        sqlx::query("update serialized_dag set data = null")
            .execute(&mut *tx)
            .await
            .expect("update");
        let second = scheduler
            .dag_facts(&mut tx, "d", None)
            .await
            .expect("second read")
            .expect("cached facts")
            .0;
        assert_eq!(first.order, second.order);

        // The unsupported-feature warning is a real dag_warning row.
        sqlx::raw_sql(
            r#"
            create temp table dag_warning (
                dag_id varchar(250) not null,
                warning_type varchar(100) not null,
                message text,
                timestamp timestamptz,
                primary key (dag_id, warning_type)
            );
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("warning fixture");
        scheduler
            .warn_unsupported(&mut tx, "d", "", "fail_fast")
            .await
            .expect("warn");
        let warnings: Vec<(String, String)> =
            sqlx::query_as("select dag_id, warning_type from dag_warning")
                .fetch_all(&mut *tx)
                .await
                .expect("read warnings");
        assert_eq!(warnings, [("d".to_string(), WARNING_TYPE.to_string())]);
        tx.rollback().await.expect("rollback");
    }

    /// Tasks needing `_has_any_prior_tis` are only depends-on-past tasks that ignore the first
    /// run and have no instance in the previous run.
    #[test]
    fn a_dag_without_depends_on_past_needs_no_prior_tis() {
        let data = json!({"dag": {"tasks": [
            {"__var": {"task_id": "plain", "ignore_first_depends_on_past": true}}
        ]}});
        let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
        let facts = crate::state::DagFacts::from_tasks(&tasks, data.get("dag").unwrap());
        let previous = (Utc::now(), HashMap::new());
        assert!(prior_ti_candidates(&facts, Some(&previous)).is_empty());

        let data = json!({"dag": {"tasks": [
            {"__var": {"task_id": "past", "depends_on_past": true,
                       "ignore_first_depends_on_past": true}}
        ]}});
        let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
        let facts = crate::state::DagFacts::from_tasks(&tasks, data.get("dag").unwrap());
        assert_eq!(prior_ti_candidates(&facts, Some(&previous)), ["past"]);
    }

    /// `serialized_dag` keeps one row per Dag version: every read must take the newest one,
    /// even when the rows were inserted out of version order, and documents must be read by
    /// `dag_version_id`, never by `dag_id` alone.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn the_newest_dag_version_is_used_everywhere() {
        use crate::port::SchedulerConfig;
        use std::sync::Mutex;

        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
            .expect("connect");
        let pool: &'static sqlx::PgPool = Box::leak(Box::new(pool));
        let mut tx = pool.begin().await.expect("transaction");
        // Physical order (v2, v3, v1) is neither version order nor hash order: a read without
        // ORDER BY gets v2, the middle version.
        sqlx::raw_sql(
            r#"
            create temp table dag_version (
                id uuid primary key,
                dag_id varchar(250),
                version_number integer
            );
            create temp table serialized_dag (
                dag_id varchar(250),
                dag_version_id uuid,
                dag_hash varchar(64),
                data jsonb,
                data_compressed bytea
            );
            insert into dag_version values
                ('00000000-0000-0000-0000-000000000002', 'd', 2),
                ('00000000-0000-0000-0000-000000000003', 'd', 3),
                ('00000000-0000-0000-0000-000000000001', 'd', 1);
            insert into serialized_dag values
                ('d', '00000000-0000-0000-0000-000000000002', 'hash-2',
                 '{"dag": {"tasks": [{"__var": {"task_id": "v2"}}]}}', null),
                ('d', '00000000-0000-0000-0000-000000000003', 'hash-3',
                 '{"dag": {"tasks": [{"__var": {"task_id": "v3"}}]}}', null),
                ('d', '00000000-0000-0000-0000-000000000001', 'hash-1',
                 null, '\x789cab564a494c57b252a8562a492cce2e06b2a2ab95e2e3cb128be082f1992940b65299a1526d6d6c6d2d00950f1034');
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");

        assert_eq!(
            crate::port::latest_dag_version(&mut *tx, "d")
                .await
                .expect("version"),
            Some((
                "00000000-0000-0000-0000-000000000003".to_string(),
                "hash-3".to_string()
            ))
        );
        assert_eq!(
            crate::port::latest_dag_versions(&mut *tx, &["d".to_string()])
                .await
                .expect("versions"),
            [(
                "d".to_string(),
                "00000000-0000-0000-0000-000000000003".to_string(),
                "hash-3".to_string()
            )]
        );
        // By version id, not by dag_id: v1 is old and compressed.
        let v1 = crate::port::dag_document(&mut *tx, "d", "00000000-0000-0000-0000-000000000001")
            .await
            .expect("document")
            .expect("v1");
        assert_eq!(v1["dag"]["tasks"][0]["__var"]["task_id"], "v1");

        let scheduler = Scheduler {
            pool,
            job_id: 0,
            config: SchedulerConfig {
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
                num_runs: 1,
                only_idle: false,
                max_consecutive_failed_dag_runs: 0,
            },
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            result_source: crate::executor_events::ResultSource::Unsupported,
            warned_asset_timetables: Mutex::new(HashSet::new()),
            partition_unreachable_seen: Mutex::new(HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(HashMap::new()),
            effective: Mutex::new(HashMap::new()),
            executors: Vec::new(),
            local_executor: None,
            warned_pool_lines: Mutex::new(HashSet::new()),
            last_pool_warning: Mutex::new(None),
        };
        let facts = scheduler
            .dag_facts(&mut tx, "d", None)
            .await
            .expect("facts")
            .expect("a serialized Dag")
            .0;
        assert_eq!(facts.order, ["v3"]);
        // The cache entry is keyed by the newest version, not by whichever row was read first.
        let current = crate::port::latest_dag_versions(&mut *tx, &["d".to_string()])
            .await
            .expect("versions");
        {
            let mut cache = scheduler.dag_cache.lock().expect("dag cache");
            assert!(
                cache
                    .get("d", "00000000-0000-0000-0000-000000000003", "hash-3")
                    .is_some()
            );
            cache.reconcile(&current);
            assert!(
                cache
                    .get("d", "00000000-0000-0000-0000-000000000003", "hash-3")
                    .is_some(),
                "reconcile keeps the entry against the newest version, not an older row"
            );
        }
        tx.rollback().await.expect("rollback");
    }

    /// Two retried instances of one run can belong to different Dag versions; refresh must read
    /// each version's document, not reuse the first instance's version for the whole batch.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN and a python3 interpreter"]
    async fn retry_hook_groups_retried_instances_by_dag_version() {
        use crate::port::SchedulerConfig;
        use std::sync::Mutex;

        // A fake hook child that echoes the dag version into queue, proving each TI was
        // mutated with its own version's document.
        let script = std::env::temp_dir().join(format!(
            "retry-hook-fake-{}-{}.py",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(
            &script,
            r#"
import json, sys
def reply(r):
    sys.stdout.write(json.dumps(r) + "\n"); sys.stdout.flush()
dags=[]
reply({"ok": True, "hook": True})
for line in sys.stdin:
    req = json.loads(line)
    doc = req.get("dag") or {}
    ver = doc.get("version_id")
    if doc.get("data") is not None:
        if ver in dags: dags.remove(ver)
        dags.append(ver)
        while len(dags) > 4: dags.pop(0)
    elif ver not in dags:
        reply({"id": req.get("id"), "ok": False, "error": {"type":"DagNotLoaded","message":ver}})
        continue
    answers=[]
    for item in req.get("tis") or []:
        answers.append({"id": item["id"], "changes": {"queue": ver}})
    reply({"id": req.get("id"), "ok": True, "tis": answers})
"#,
        )
        .expect("write fake hook");
        // SAFETY: this ignored test runs in isolation and no other thread reads this var.
        unsafe {
            std::env::set_var(
                "RUST_TI_MUTATION_CHILD",
                format!("python3 {}", script.display()),
            );
        }
        airflow_dags::ti_mutation::initialize()
            .await
            .expect("initialize fake hook");

        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
            .expect("connect");
        let pool: &'static sqlx::PgPool = Box::leak(Box::new(pool));
        let mut tx = pool.begin().await.expect("transaction");
        sqlx::raw_sql(
            r#"
            create temp table dag_version (
                id uuid primary key,
                dag_id varchar(250),
                version_number integer
            );
            create temp table serialized_dag (
                dag_id varchar(250),
                dag_version_id uuid,
                dag_hash varchar(64),
                data jsonb,
                data_compressed bytea
            );
            create temp table dag_run (
                id integer primary key,
                dag_id varchar(250),
                run_id varchar(250),
                queued_at timestamptz,
                logical_date timestamptz,
                start_date timestamptz,
                end_date timestamptz,
                state varchar(50),
                run_type varchar(50),
                conf jsonb,
                data_interval_start timestamptz,
                data_interval_end timestamptz,
                run_after timestamptz,
                triggered_by varchar(50),
                triggering_user_name varchar(250),
                partition_key varchar(250),
                bundle_version varchar(250),
                clear_number integer,
                created_dag_version_id uuid
            );
            create temp table task_instance (
                id uuid primary key,
                dag_id varchar(250),
                run_id varchar(250),
                task_id varchar(250),
                region_id varchar(250),
                region_index integer,
                dag_version_id uuid,
                state varchar(50),
                try_number integer,
                max_tries integer,
                queue varchar(256),
                pool varchar(256),
                priority_weight integer,
                operator varchar(250),
                executor_config jsonb,
                updated_at timestamptz
            );
            insert into dag_version values
                ('00000000-0000-0000-0000-000000000001', 'd', 1),
                ('00000000-0000-0000-0000-000000000002', 'd', 2);
            insert into serialized_dag (dag_id, dag_version_id, dag_hash, data, data_compressed) values
                ('d', '00000000-0000-0000-0000-000000000001', 'h1',
                 '{"dag": {"tasks": [{"__var": {"task_id": "t1"}}]}}', null),
                ('d', '00000000-0000-0000-0000-000000000002', 'h2',
                 '{"dag": {"tasks": [{"__var": {"task_id": "t2"}}]}}', null);
            insert into dag_run (id, dag_id, run_id, state, run_type, conf, clear_number, created_dag_version_id)
            values (1, 'd', 'run1', 'running', 'manual', '{}'::jsonb, 0, '00000000-0000-0000-0000-000000000002');
            insert into task_instance (id, dag_id, run_id, task_id, region_id, region_index, dag_version_id, state, try_number, max_tries, queue, pool, priority_weight, operator, executor_config)
            values
                ('00000000-0000-0000-0000-000000000101', 'd', 'run1', 't1', 'r', 0,
                 '00000000-0000-0000-0000-000000000001', 'up_for_retry', 1, 1, 'default', 'default_pool', 1, 'BashOperator', '{}'::jsonb),
                ('00000000-0000-0000-0000-000000000102', 'd', 'run1', 't2', 'r', 0,
                 '00000000-0000-0000-0000-000000000002', 'up_for_retry', 1, 1, 'default', 'default_pool', 1, 'BashOperator', '{}'::jsonb);
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");

        let scheduler = Scheduler {
            pool,
            job_id: 0,
            config: SchedulerConfig {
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
                num_runs: 1,
                only_idle: false,
                max_consecutive_failed_dag_runs: 0,
            },
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            result_source: crate::executor_events::ResultSource::Unsupported,
            warned_asset_timetables: Mutex::new(std::collections::HashSet::new()),
            partition_unreachable_seen: Mutex::new(std::collections::HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(std::collections::HashMap::new()),
            effective: Mutex::new(std::collections::HashMap::new()),
            executors: Vec::new(),
            warned_pool_lines: Mutex::new(std::collections::HashSet::new()),
            last_pool_warning: Mutex::new(None),
        };
        let ready = ReadyOutcome {
            ready: vec![
                ReadyTi {
                    id: "00000000-0000-0000-0000-000000000101".to_string(),
                    task_id: "t1".to_string(),
                    old_state: Some("up_for_retry".to_string()),
                    action: ReadyAction::Schedule,
                },
                ReadyTi {
                    id: "00000000-0000-0000-0000-000000000102".to_string(),
                    task_id: "t2".to_string(),
                    old_state: Some("up_for_retry".to_string()),
                    action: ReadyAction::Schedule,
                },
            ],
            ..ReadyOutcome::default()
        };
        scheduler
            .retry_hook(&mut tx, "d", "run1", &ready)
            .await
            .expect("retry hook");

        let rows: Vec<(String, String)> =
            sqlx::query_as("select id::text, queue from task_instance order by id::text")
                .fetch_all(&mut *tx)
                .await
                .expect("rows");
        assert_eq!(
            rows,
            vec![
                (
                    "00000000-0000-0000-0000-000000000101".to_string(),
                    "00000000-0000-0000-0000-000000000001".to_string(),
                ),
                (
                    "00000000-0000-0000-0000-000000000102".to_string(),
                    "00000000-0000-0000-0000-000000000002".to_string(),
                ),
            ],
            "each retried TI must be mutated with its own dag version document"
        );
    }

    /// A retried TI with no TI/run Dag version must not block scheduling: skip hook refresh.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn retry_hook_skips_when_dag_version_missing() {
        use crate::port::SchedulerConfig;
        use std::sync::Mutex;

        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
            .expect("connect");
        let pool: &'static sqlx::PgPool = Box::leak(Box::new(pool));
        let mut tx = pool.begin().await.expect("transaction");
        sqlx::raw_sql(
            r#"
            create temp table dag_version (id uuid primary key, dag_id varchar(250), version_number integer);
            create temp table serialized_dag (dag_id varchar(250), dag_version_id uuid, dag_hash varchar(64), data jsonb, data_compressed bytea);
            create temp table dag_run (
                id integer primary key, dag_id varchar(250), run_id varchar(250), queued_at timestamptz,
                logical_date timestamptz, start_date timestamptz, end_date timestamptz, state varchar(50),
                run_type varchar(50), conf jsonb, data_interval_start timestamptz, data_interval_end timestamptz,
                run_after timestamptz, triggered_by varchar(50), triggering_user_name varchar(250),
                partition_key varchar(250), bundle_version varchar(250), clear_number integer, created_dag_version_id uuid
            );
            create temp table task_instance (
                id uuid primary key, dag_id varchar(250), run_id varchar(250), task_id varchar(250),
                region_id varchar(250), region_index integer, dag_version_id uuid, state varchar(50),
                try_number integer, max_tries integer, queue varchar(256), pool varchar(256),
                priority_weight integer, operator varchar(250), executor_config jsonb, updated_at timestamptz
            );
            insert into dag_run (id, dag_id, run_id, state, run_type, conf, clear_number, created_dag_version_id)
            values (1, 'd', 'run1', 'running', 'manual', '{}'::jsonb, 0, null);
            insert into task_instance (id, dag_id, run_id, task_id, region_id, region_index, dag_version_id, state, try_number, max_tries, queue, pool, priority_weight, operator, executor_config)
            values ('00000000-0000-0000-0000-000000000101', 'd', 'run1', 't1', 'r', 0, null, 'up_for_retry', 1, 1, 'default', 'default_pool', 1, 'BashOperator', '{}'::jsonb);
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");
        let scheduler = Scheduler {
            pool,
            job_id: 0,
            config: SchedulerConfig {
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
                num_runs: 1,
                only_idle: false,
                max_consecutive_failed_dag_runs: 0,
            },
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            result_source: crate::executor_events::ResultSource::Unsupported,
            warned_asset_timetables: Mutex::new(std::collections::HashSet::new()),
            partition_unreachable_seen: Mutex::new(std::collections::HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(std::collections::HashMap::new()),
            effective: Mutex::new(std::collections::HashMap::new()),
            executors: Vec::new(),
            warned_pool_lines: Mutex::new(std::collections::HashSet::new()),
            last_pool_warning: Mutex::new(None),
        };
        let ready = ReadyOutcome {
            ready: vec![ReadyTi {
                id: "00000000-0000-0000-0000-000000000101".to_string(),
                task_id: "t1".to_string(),
                old_state: Some("up_for_retry".to_string()),
                action: ReadyAction::Schedule,
            }],
            ..ReadyOutcome::default()
        };
        scheduler
            .retry_hook(&mut tx, "d", "run1", &ready)
            .await
            .expect("missing version should not block scheduling");
    }
    #[test]
    fn max_task_retry_delay_must_be_integer() {
        assert_eq!(
            parse_max_task_retry_delay(None).unwrap(),
            airflow_dags::task_settings::DEFAULT_MAX_TASK_RETRY_DELAY
        );
        assert_eq!(
            parse_max_task_retry_delay(Some("120".into())).unwrap(),
            120.0
        );
        let err = parse_max_task_retry_delay(Some("nan".into())).unwrap_err();
        assert!(
            err.to_string()
                .contains("[core] max_task_retry_delay is not an integer")
        );
    }

    /// 100k earlier task instances: the prior-TI read is one `exists` per task (index-backed),
    /// and it is skipped entirely when no task needs it.
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn prior_tis_cost_does_not_grow_with_history() {
        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
        let mut tx = pool.begin().await.expect("transaction");
        // No task_instance/dag_run table exists yet: any query would fail here.
        assert!(
            has_any_prior_tis(&mut tx, "d", "current", &[])
                .await
                .expect("no query without candidates")
                .is_empty()
        );

        sqlx::raw_sql(
            r#"
            create temp table dag_run (
                dag_id varchar(250), run_id varchar(250), logical_date timestamptz
            );
            create temp table task_instance (
                dag_id varchar(250), run_id varchar(250), task_id varchar(250),
                working_set boolean
            );
            insert into dag_run
            select 'd', 'old-' || i, timestamptz '2026-01-01' + i * interval '1 hour'
              from generate_series(1, 100) i;
            insert into dag_run values ('d', 'current', '2027-01-01');
            insert into task_instance
            select 'd', 'old-' || (i % 100 + 1), 't' || (i % 10), true
              from generate_series(1, 100000) i;
            create index on task_instance (dag_id, task_id);
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");

        let candidates = ["t3".to_string()];
        let started = std::time::Instant::now();
        let found = has_any_prior_tis(&mut tx, "d", "current", &candidates)
            .await
            .expect("query");
        let scoped = started.elapsed();
        assert!(found.contains("t3"));

        // The old shape, for comparison: every earlier TI of the Dag.
        let started = std::time::Instant::now();
        sqlx::query(
            r#"
            select distinct ti.task_id
              from task_instance ti
              join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
             where ti.dag_id = $1 and ti.working_set
               and dr.logical_date < (select logical_date from dag_run
                                       where dag_id = $1 and run_id = $2)
            "#,
        )
        .bind("d")
        .bind("current")
        .fetch_all(&mut *tx)
        .await
        .expect("old query");
        println!(
            "prior-TI read over 100k old instances: scoped {scoped:?}, old full scan {:?}",
            started.elapsed()
        );
        tx.rollback().await.expect("rollback");
    }

    /// Two mapped tasks in the same nil region: revising one must not remove the other's indexes.
    /// Runs the real scheduling pass (so it exercises the (task, region) dedup key in get_ready).
    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn two_mapped_tasks_in_one_region_revise_independently() {
        use airflow_db::scratch::ScratchDatabase;
        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = ScratchDatabase::migrated(&dsn).await;
        let pool: &'static sqlx::PgPool = Box::leak(Box::new(scratch.pool().clone()));
        let scheduler = crate::port::Scheduler::for_test(pool);

        let dag_id = "revise_region";
        let run_id = "run1";
        let version = "00000000-0000-0000-0000-0000000000f1";
        let nil = airflow_dags::task_scope::SENTINEL.to_string();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, fail_fast)
            values ('{dag_id}', false, false, 'dags-folder', '/opt/airflow/dags/r.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false, false);
            insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, created_at, last_updated)
            values ('{version}'::uuid, 1, '{dag_id}', 'dags-folder', 'v1', now(), now());
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            values ('00000000-0000-0000-0000-0000000000f2'::uuid, '{dag_id}',
                    '{{"dag": {{"dag_id": "{dag_id}", "tasks": [{{"__var": {{"task_id": "a", "task_type": "EmptyOperator", "_is_mapped": true, "retries": 0, "downstream_task_ids": [], "pool": "default_pool", "pool_slots": 1, "queue": "default", "priority_weight": 1, "weight_rule": "downstream"}}, "__type": "operator"}}, {{"__var": {{"task_id": "b", "task_type": "EmptyOperator", "_is_mapped": true, "retries": 0, "downstream_task_ids": [], "pool": "default_pool", "pool_slots": 1, "queue": "default", "priority_weight": 1, "weight_rule": "downstream"}}, "__type": "operator"}}], "task_group": {{"group_id": null, "children": {{"a": ["operator", "a"], "b": ["operator", "b"]}}}}}}}}'::jsonb,
                    now(), now(), 'h', '{version}'::uuid);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf, created_dag_version_id, bundle_version)
            values (nextval('dag_run_id_seq'), '{dag_id}', '{run_id}', 'manual', now(), 'running',
                    '2026-12-01T00:00:00Z', '{{}}'::jsonb, '{version}'::uuid, 'v1');
            "#
        )))
        .execute(pool)
        .await
        .unwrap();

        for (task, prefix) in [("a", "1"), ("b", "2")] {
            for i in 0..4 {
                sqlx::query(
                    r#"
                    insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                               pool_slots, state, working_set, hostname, region_id, region_index)
                    values ($1::uuid, $2, $3, $4, 0, 0, 'default_pool', 1, null, true, '', $5::uuid, $6)
                    "#,
                )
                .bind(format!("00000000-0000-0000-000{prefix}-0000000000{i:02}"))
                .bind(task)
                .bind(dag_id)
                .bind(run_id)
                .bind(&nil)
                .bind(i)
                .execute(pool)
                .await
                .unwrap();
            }
        }

        let mut facts = crate::state::DagFacts::default();
        for (task, len) in [("a", 3usize), ("b", 4usize)] {
            facts.order.push(task.to_string());
            facts.upstream.insert(task.to_string(), vec![]);
            facts.tasks.insert(
                task.to_string(),
                TaskFacts {
                    task_id: task.to_string(),
                    task_type: "EmptyOperator".to_string(),
                    upstream: vec![],
                    downstream: vec![],
                    is_setup: false,
                    is_teardown: false,
                    on_failure_fail_dagrun: false,
                    can_skip_downstream: false,
                    start_from_trigger: false,
                    is_mapped: true,
                    is_empty: false,
                    has_execute_callback: false,
                    has_success_callback: false,
                    has_inlets: false,
                    has_outlets: false,
                    depends_on_past: false,
                    wait_for_downstream: false,
                    ignore_first_depends_on_past: false,
                    trigger_rule: airflow_readiness::TriggerRule::AllSuccess,
                    retry_delay_secs: 0.0,
                    retry_exponential_backoff: 0.0,
                    max_retry_delay: None,
                    max_active_tis_per_dag: None,
                    max_active_tis_per_dagrun: None,
                    start_date: None,
                    start_trigger_args: None,
                    start_trigger_args_error: None,
                    execution_timeout_secs: None,
                },
            );
            facts.leaves.insert(task.to_string());
            facts.mapped.insert(
                task.to_string(),
                crate::mapped::MappedFacts {
                    expand_input: Some(json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {
                            "x": {"__type": "list", "__var": (0..len).collect::<Vec<_>>()}
                        }}
                    })),
                    groups: vec![],
                    in_loop: false,
                },
            );
        }

        let mut tx = pool.begin().await.unwrap();
        let outcome = scheduler
            .get_ready_for_test(&mut tx, dag_id, run_id, &facts)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let rows: Vec<(String, i32, Option<String>)> = sqlx::query_as(
            "select task_id, region_index, state from task_instance \
              where dag_id = $1 and run_id = $2 and working_set order by task_id, region_index",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(pool)
        .await
        .unwrap();
        let a3 = rows.iter().find(|(t, i, _)| t == "a" && *i == 3).unwrap();
        let b3 = rows.iter().find(|(t, i, _)| t == "b" && *i == 3).unwrap();
        assert_eq!(a3.2.as_deref(), Some("removed"));
        assert_ne!(b3.2.as_deref(), Some("removed"));
        // A's removed index must not be scheduled; B's index 3 must be scheduled.
        assert!(
            !outcome
                .ready
                .iter()
                .any(|r| r.task_id == "a" && r.id == "00000000-0000-0000-0001-000000000003")
        );
        assert!(
            outcome
                .ready
                .iter()
                .any(|r| r.task_id == "b" && r.id == "00000000-0000-0000-0002-000000000003")
        );
    }

    /// A pass over mapped `m` (literal length 2) and `d` behind it. The serialized Dag is what
    /// `revise_map_indexes` reads; `m` holds `states` by map index.
    async fn revise_pass(
        rule: airflow_readiness::TriggerRule,
        states: &[(i32, Option<&str>)],
    ) -> ReadyOutcome {
        use airflow_db::scratch::ScratchDatabase;
        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = ScratchDatabase::migrated(&dsn).await;
        let pool: &'static sqlx::PgPool = Box::leak(Box::new(scratch.pool().clone()));
        let scheduler = crate::port::Scheduler::for_test(pool);

        let version = "00000000-0000-0000-0000-0000000000f3";
        let rule_name = if rule == airflow_readiness::TriggerRule::OneFailed {
            "one_failed"
        } else {
            "all_success"
        };
        let task = |task_id: &str, downstream: &[&str]| {
            json!({"__type": "operator", "__var": {
                "task_id": task_id, "task_type": "EmptyOperator", "retries": 0,
                "trigger_rule": rule_name, "downstream_task_ids": downstream,
                "_is_mapped": task_id == "m",
                "expand_input": (task_id == "m").then(|| json!({"type": "dict-of-lists",
                    "value": {"__type": "dict", "__var": {"x": [0, 1]}}})),
            }})
        };
        let dag = json!({"dag": {"dag_id": "r", "tasks": [task("m", &["d"]), task("d", &[])],
            "task_group": {"group_id": null,
                "children": {"m": ["operator", "m"], "d": ["operator", "d"]}}}});
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, fail_fast)
            values ('r', false, false, 'dags-folder', '/opt/airflow/dags/r.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false, false);
            insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, created_at, last_updated)
            values ('{version}'::uuid, 1, 'r', 'dags-folder', 'v1', now(), now());
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            values ('{version}'::uuid, 'r', '{dag}'::jsonb, now(), now(), 'h', '{version}'::uuid);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf, created_dag_version_id, bundle_version)
            values (nextval('dag_run_id_seq'), 'r', 'run1', 'manual', now(), 'running',
                    '2026-12-01T00:00:00Z', '{{}}'::jsonb, '{version}'::uuid, 'v1');
            "#
        )))
        .execute(pool)
        .await
        .unwrap();
        for (task_id, index, state) in states
            .iter()
            .map(|(index, state)| ("m", *index, *state))
            .chain([("d", -1, None)])
        {
            sqlx::query(
                r#"
                insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                           pool_slots, state, working_set, hostname, region_id, region_index)
                values (gen_random_uuid(), $1, 'r', 'run1', 0, 0, 'default_pool', 1, $2, true, '', $3::uuid, $4)
                "#,
            )
            .bind(task_id)
            .bind(state)
            .bind(airflow_dags::task_scope::SENTINEL.to_string())
            .bind(index)
            .execute(pool)
            .await
            .unwrap();
        }
        let mut tx = pool.begin().await.unwrap();
        let facts = scheduler.dag_facts_for(&mut tx, "r", version, "h").await;
        let facts = facts.unwrap().expect("serialized Dag");
        let outcome = scheduler
            .get_ready_for_test(&mut tx, "r", "run1", &facts)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        outcome
    }

    fn ready_for(outcome: &ReadyOutcome, task_id: &str) -> usize {
        outcome
            .ready
            .iter()
            .filter(|r| r.task_id == task_id)
            .count()
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn created_indexes_are_unfinished_in_the_same_pass() {
        let outcome = revise_pass(airflow_readiness::TriggerRule::AllSuccess, &[(0, None)]).await;
        assert_eq!(ready_for(&outcome, "m"), 2);
        assert_eq!(ready_for(&outcome, "d"), 0);
        // m[0], the new m[1] and d.
        assert_eq!(outcome.unfinished.len(), 3);
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn a_finished_index_removed_by_the_revision_no_longer_counts() {
        let states = [(0, None), (1, Some("success")), (2, Some("failed"))];
        let outcome = revise_pass(airflow_readiness::TriggerRule::OneFailed, &states).await;
        assert_eq!(ready_for(&outcome, "m"), 1);
        assert_eq!(
            ready_for(&outcome, "d"),
            0,
            "d must not fire on the removed failure"
        );
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn an_unfinished_index_removed_by_the_revision_blocks_until_the_next_pass() {
        let states = [(0, Some("success")), (1, Some("success")), (2, None)];
        let outcome = revise_pass(airflow_readiness::TriggerRule::AllSuccess, &states).await;
        assert!(outcome.changed);
        assert_eq!(ready_for(&outcome, "d"), 0);
    }
}
