//! Run-time expansion of mapped tasks: the scheduler half of SC2.
//!
//! Sources: `models/dagrun.py:1767-1830` (`_expand_mapped_task_if_needed` inside `_get_ready_tis`),
//! `models/taskinstance.py:3245-3446` (`expand_mapped_task`, `get_last_try_numbers`),
//! `serialization/definitions/mappedoperator.py:512-618` (`get_mapped_ti_count`),
//! `serialization/definitions/xcom_arg.py:150-260` (`get_task_map_length`: the length is the
//! stored `xcom_v2.mapped_length`, never `len(value)`; a mapped producer contributes its mapped
//! instance count, and map/zip/concat combine their arguments) and `models/xcom.py`
//! (`mapped_length`).
//!
//! A placeholder that becomes ready is resolved before it could run as map index -1. Indexes
//! created by one expansion are scheduled on the next pass of the scheduler loop, not in the
//! same pass as 3.4.1 does; the loop repeats at once while the run has changed rows.

use std::collections::HashMap;

use serde_json::Value;
use sqlx::{Postgres, Row, Transaction};

use crate::port::{SchedulerError, dag_document, latest_dag_version};
use crate::state::DagFacts;

/// One task's expansion inputs, carried by `DagFacts`: its own serialized expand input
/// (`{"type", "value"}`) and those of the mapped task groups enclosing it, innermost first.
#[derive(Debug, Clone, Default)]
pub struct MappedFacts {
    pub expand_input: Option<Value>,
    pub groups: Vec<airflow_dags::task_settings::MappedGroup>,
    /// Tasks inside a loop keep their sentinel placeholder (loop regions are SC5).
    pub in_loop: bool,
}

/// `get_mapped_ti_count` (`mappedoperator.py:512-618`): the instance count of a task, `None`
/// while an input is unknown. `xcom_len` resolves one XCom reference to its producer length.
pub fn map_length(
    facts: &MappedFacts,
    mut xcom_len: impl FnMut(&Value) -> Option<usize>,
) -> Option<usize> {
    let mut count = 1usize;
    if let Some(input) = &facts.expand_input {
        count = count.checked_mul(expand_len(input, &mut xcom_len)?)?;
    }
    for group in &facts.groups {
        count = count.checked_mul(expand_len(&group.input, &mut xcom_len)?)?;
    }
    Some(count)
}

/// `SchedulerExpandInput.get_parse_time_mapped_ti_count` with the XCom references resolved.
fn expand_len(input: &Value, xcom_len: &mut impl FnMut(&Value) -> Option<usize>) -> Option<usize> {
    match input.get("type")?.as_str()? {
        "dict-of-lists" => {
            let map = encoded_dict(input.get("value")?)?;
            if map.is_empty() {
                return Some(0);
            }
            map.values().try_fold(1usize, |count, item| {
                count.checked_mul(argument_len(item, xcom_len)?)
            })
        }
        // The number of dicts: an array's length, or the XCom's stored length.
        "list-of-dicts" => argument_len(input.get("value")?, xcom_len),
        _ => None,
    }
}

/// `len()` of one expand argument: a XCom reference asks its producer's length, a mapped
/// argument is only known when the task runs, everything else has a serialized length.
fn argument_len(
    value: &Value,
    xcom_len: &mut impl FnMut(&Value) -> Option<usize>,
) -> Option<usize> {
    match value {
        Value::Object(map) => match map.get("__type").and_then(Value::as_str) {
            Some("xcomref") => xcom_len(map.get("__var")?),
            Some("mapped_argument") => None,
            Some("dict" | "list" | "tuple" | "set" | "str") => {
                sized_len(map.get("__var").unwrap_or(&Value::Null))
            }
            Some(_) => None,
            None => sized_len(value),
        },
        other => sized_len(other),
    }
}

fn encoded_dict(value: &Value) -> Option<&serde_json::Map<String, Value>> {
    match value.get("__type").and_then(Value::as_str) {
        Some("dict") => value.get("__var")?.as_object(),
        Some(_) => None,
        None => value.as_object(),
    }
}

/// Python `len()` of a JSON value: arrays and objects count items, strings count characters,
/// everything else has no length.
fn sized_len(value: &Value) -> Option<usize> {
    match value {
        Value::Array(items) => Some(items.len()),
        Value::Object(map) => Some(map.len()),
        Value::String(text) => Some(text.chars().count()),
        _ => None,
    }
}

/// `get_task_map_length` of a mapped producer: the number of its XCom rows with a map index
/// (`xcom_arg.py:200-208`), `None` while any of its instances is unfinished. A skipped instance
/// or one that returned None has no row and is not counted.
pub fn mapped_instance_count(rows: &[(Option<String>, Option<i32>)]) -> Option<usize> {
    let unfinished = rows.iter().any(|(state, _)| {
        !matches!(
            state.as_deref(),
            Some("success" | "failed" | "skipped" | "upstream_failed" | "removed")
        )
    });
    if unfinished {
        return None;
    }
    Some(
        rows.iter()
            .filter(|(_, map_index)| map_index.is_some_and(|index| index >= 0))
            .count(),
    )
}

/// `get_task_map_length` of a mapped producer: its XCom row count, unless the producer lives in a
/// mapped task group too: its relevant indexes then need the coordinates, which are not ported.
pub fn mapped_producer_length(
    rows: &[(Option<String>, Option<i32>)],
    producer_has_group: bool,
) -> Option<usize> {
    if producer_has_group {
        return None;
    }
    mapped_instance_count(rows)
}

/// The map indexes of a relative task that one task instance depends on: the reference's
/// `int | range | None`, `None` meaning the whole expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelevantIndexes {
    One(i64),
    Range { start: i64, end: i64 },
}

impl RelevantIndexes {
    pub fn contains(&self, index: i64) -> bool {
        match self {
            Self::One(one) => *one == index,
            Self::Range { start, end } => *start <= index && index < *end,
        }
    }
}

/// `_get_relevant_map_indexes` (`taskinstance.py:3558-3651`): the map indexes of `relative`
/// that the instance at `map_index` of a task depends on.
///
/// `task_groups`/`relative_groups` are the mapped task groups enclosing each task, innermost
/// first; `group_counts` is the resolved expansion count of one group (its own input only) and
/// `ti_count` is the resolved total count of the current task (`get_mapped_ti_count`). `None`
/// means the whole expansion, also when a length is not known yet (`NotFullyPopulated`).
pub fn relevant_indexes(
    task_groups: &[airflow_dags::task_settings::MappedGroup],
    relative_groups: &[airflow_dags::task_settings::MappedGroup],
    relative_is_mapped: bool,
    ti_count: Option<usize>,
    map_index: i32,
    group_counts: &HashMap<String, Option<usize>>,
) -> Option<RelevantIndexes> {
    // `if not ti_count`: an empty expansion has no relevant index.
    let ti_count = ti_count.filter(|count| *count > 0)?;

    // The innermost mapped group of the relative that the current task is also in.
    let common = relative_groups
        .iter()
        .find(|group| task_groups.iter().any(|own| own.group_id == group.group_id))?;
    let position = task_groups
        .iter()
        .position(|group| group.group_id == common.group_id)?;

    // `get_mapped_ti_count(common_ancestor)`: the group and every mapped group above it.
    let ancestor_ti_count = task_groups[position..]
        .iter()
        .try_fold(1usize, |count, group| {
            count.checked_mul((*group_counts.get(&group.group_id)?)?)
        })?;
    if ancestor_ti_count == 0 {
        return None;
    }

    // Mixed radix: the outer groups are the high digits of the flat map index.
    let ancestor_map_index =
        (i64::from(map_index) * ancestor_ti_count as i64).div_euclid(ti_count as i64);

    // `_is_further_mapped_inside`: the relative is mapped itself, or inside a mapped group
    // below the common ancestor.
    let further_inside = relative_is_mapped
        || relative_groups
            .iter()
            .position(|group| group.group_id == common.group_id)
            .is_some_and(|position| position > 0);
    if !further_inside {
        return Some(RelevantIndexes::One(ancestor_map_index));
    }

    // A partial aggregation: every index of the ancestor's expansion context.
    let further_count = (ti_count / ancestor_ti_count) as i64;
    let start = ancestor_map_index * further_count;
    Some(RelevantIndexes::Range {
        start,
        end: start + further_count,
    })
}

/// `_get_relevant_upstream_map_indexes` (`trigger_rule_dep.py:184-229`): the indexes of one
/// upstream task that a TI depends on, `None` for all of them.
#[allow(clippy::too_many_arguments)]
pub fn upstream_relevant_indexes(
    task: &MappedFacts,
    upstream: Option<&MappedFacts>,
    upstream_is_mapped: bool,
    fast_triggered: bool,
    upstream_id: &str,
    ti_count: Option<usize>,
    map_index: i32,
    pass: &MappedPass,
) -> Option<RelevantIndexes> {
    if task.groups.is_empty() {
        return None;
    }
    // The not-yet-expanded placeholder of a fast trigger rule only waits for the tasks that
    // define its expansion; every other upstream is a whole-expansion dependency.
    if map_index < 0 && fast_triggered && !referenced_tasks(task).iter().any(|id| id == upstream_id)
    {
        return None;
    }
    relevant_indexes(
        &task.groups,
        upstream.map(|upstream| &upstream.groups[..]).unwrap_or(&[]),
        upstream_is_mapped,
        ti_count,
        map_index,
        pass.group_counts(),
    )
}

/// Every producer task a XCom reference of this task names, through map/zip/concat.
pub fn referenced_tasks(facts: &MappedFacts) -> Vec<String> {
    fn walk(var: &Value, out: &mut Vec<String>) {
        match var.get("type").and_then(Value::as_str) {
            None => {
                if let Some(task) = var.get("task_id").and_then(Value::as_str) {
                    out.push(task.to_string());
                }
            }
            Some("map") => {
                if let Some(arg) = var.get("arg") {
                    walk(arg, out);
                }
            }
            Some("zip" | "concat") => {
                for arg in var
                    .get("args")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    walk(arg, out);
                }
            }
            Some(_) => {}
        }
    }
    fn walk_input(value: &Value, out: &mut Vec<String>) {
        match value.get("__type").and_then(Value::as_str) {
            Some("dict") => {
                for item in value
                    .get("__var")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flat_map(|map| map.values())
                {
                    walk_input(item, out);
                }
            }
            Some("xcomref") => {
                if let Some(var) = value.get("__var") {
                    walk(var, out);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    for input in facts
        .expand_input
        .iter()
        .chain(facts.groups.iter().map(|group| &group.input))
    {
        if let Some(value) = input.get("value") {
            walk_input(value, &mut out);
        }
    }
    out.sort();
    out.dedup();
    out
}

/// `get_task_map_length` for one XCom reference: the producers' lengths were read once.
fn xcom_length(var: &Value, lengths: &HashMap<String, Option<usize>>) -> Option<usize> {
    let plain = |var: &Value| {
        let task = var.get("task_id")?.as_str()?;
        lengths.get(task).copied().flatten()
    };
    match var.get("type").and_then(Value::as_str) {
        None => plain(var),
        Some("map") => xcom_length(var.get("arg")?, lengths),
        Some("zip") => {
            let args = var.get("args")?.as_array()?;
            let ready: Option<Vec<usize>> =
                args.iter().map(|arg| xcom_length(arg, lengths)).collect();
            let ready = ready?;
            // NOTSET is absent; an explicit fillvalue (even null) means the longest.
            let fill = var.get("fillvalue").is_some();
            if fill {
                ready.into_iter().max()
            } else {
                ready.into_iter().min()
            }
        }
        Some("concat") => {
            let args = var.get("args")?.as_array()?;
            let ready: Option<Vec<usize>> =
                args.iter().map(|arg| xcom_length(arg, lengths)).collect();
            Some(ready?.into_iter().sum())
        }
        Some(_) => None,
    }
}

/// `get_task_map_length` of every producer this task references, read in one query for the run:
/// a plain producer contributes its return value's stored `mapped_length`, a mapped one the
/// number of its XCom rows once all of its instances are finished, and a producer that lives in
/// a mapped group too is unresolved (it needs the per-coordinate resolution of
/// `TaskCoordinateResolver`).
///
/// The XCom's map index is the producer row's `region_index` (`models/xcom.py:499` labels it
/// `map_index`); `xcom_v2` has no column of its own.
async fn producer_lengths(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    facts: &MappedFacts,
    dag: &DagFacts,
) -> Result<HashMap<String, Option<usize>>, sqlx::Error> {
    read_lengths(tx, dag_id, run_id, &referenced_tasks(facts), dag).await
}

/// The lengths of the given producer tasks, in one query.
async fn read_lengths(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    tasks: &[String],
    dag: &DagFacts,
) -> Result<HashMap<String, Option<usize>>, sqlx::Error> {
    let mut lengths = HashMap::new();
    if tasks.is_empty() {
        return Ok(lengths);
    }
    let rows = sqlx::query(
        r#"
        select ti.task_id, ti.state,
               case when x.id is not null then ti.region_index end as map_index,
               x.mapped_length,
               ti.region_id::text as region_id
          from task_instance ti
          left join xcom_v2 x
            on x.task_instance_id = ti.id and x.key = 'return_value'
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = any($3)
           and ti.working_set
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(tasks)
    .fetch_all(&mut **tx)
    .await?;

    for task in tasks {
        let task_rows: Vec<_> = rows
            .iter()
            .filter(|row| row.get::<String, _>("task_id") == *task)
            .collect();
        let mapped = dag.tasks.get(task).is_some_and(|task| task.is_mapped);
        let length = if mapped {
            let rows: Vec<(Option<String>, Option<i32>)> = task_rows
                .iter()
                .map(|row| (row.get("state"), row.get("map_index")))
                .collect();
            mapped_producer_length(
                &rows,
                dag.mapped
                    .get(task)
                    .is_some_and(|context| !context.groups.is_empty()),
            )
        } else if dag.mapped.contains_key(task) {
            // A member of a mapped group is not mapped itself: its XCom coordinate is per instance.
            None
        } else {
            task_rows
                .iter()
                .find_map(|row| row.get::<Option<i32>, _>("mapped_length"))
                .map(|length| length.max(0) as usize)
        };
        lengths.insert(task.clone(), length);
    }
    Ok(lengths)
}

/// The expansion lengths of one scheduler pass, resolved once for every mapped task: the
/// producer lengths (one query for the whole pass), each mapped group's own count and each
/// task's total count. A task's map index is then pure integer math, never a query.
#[derive(Debug, Default)]
pub struct MappedPass {
    group_counts: HashMap<String, Option<usize>>,
    ti_counts: HashMap<String, Option<usize>>,
}

impl MappedPass {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        run_id: &str,
        dag: &DagFacts,
    ) -> Result<Self, sqlx::Error> {
        let mut tasks: Vec<String> = dag.mapped.values().flat_map(referenced_tasks).collect();
        tasks.sort();
        tasks.dedup();
        let lengths = read_lengths(tx, dag_id, run_id, &tasks, dag).await?;
        let mut pass = Self::default();
        for (task_id, facts) in &dag.mapped {
            let count = map_length(facts, |var| xcom_length(var, &lengths));
            pass.ti_counts.insert(task_id.clone(), count);
            for group in &facts.groups {
                pass.group_counts
                    .entry(group.group_id.clone())
                    .or_insert_with(|| {
                        expand_len(&group.input, &mut |var| xcom_length(var, &lengths))
                    });
            }
        }
        Ok(pass)
    }

    /// `get_mapped_ti_count` of one task, resolved for this pass.
    pub fn ti_count(&self, task_id: &str) -> Option<usize> {
        self.ti_counts.get(task_id).copied().flatten()
    }

    pub fn group_counts(&self) -> &HashMap<String, Option<usize>> {
        &self.group_counts
    }
}

/// The dag_warning row of a loop region that cannot be expanded yet: one row per Dag, like the
/// scheduler's other unsupported features.
async fn warn_loop(tx: &mut Transaction<'_, Postgres>, dag_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        insert into dag_warning (dag_id, warning_type, message, timestamp)
        values ($1, 'scheduler unsupported feature', $2, now())
        on conflict (dag_id, warning_type) do update
           set message = excluded.message, timestamp = excluded.timestamp
         where dag_warning.message is distinct from excluded.message
        "#,
    )
    .bind(dag_id)
    .bind(
        "Rust scheduler: loop regions are not supported yet; the tasks wait. \
         See docs/FUNCTIONAL_GAPS_SCHEDULER.md",
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// What one expansion attempt did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expanded {
    /// The placeholder was resolved (skipped, promoted, or failed upstream).
    Happened,
    /// Nothing to resolve (a loop task, or no live placeholder); the run keeps waiting.
    Deferred,
}

/// Why an expansion could not resolve its length, for the log line.
fn unresolved_reason(facts: &MappedFacts, dag: &DagFacts) -> &'static str {
    let producers = referenced_tasks(facts);
    if !facts.groups.is_empty()
        && producers
            .iter()
            .any(|task| dag.tasks.get(task).is_some_and(|task| task.is_mapped))
    {
        "a mapped producer shares a mapped task group and the coordinates are not ported yet"
    } else {
        "missing upstream values"
    }
}

/// `TaskInstance.expand_mapped_task` (`taskinstance.py:3245-3446`) on the `-1` placeholder
/// `ti_id` of `task_id`: resolve the mapped length, then skip it, fail it upstream, or promote it
/// into index 0 and create the other indexes. Every write stays in the placeholder's region.
pub async fn expand_placeholder(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    ti_id: &str,
    facts: &MappedFacts,
    dag: &DagFacts,
) -> Result<Expanded, SchedulerError> {
    if facts.in_loop {
        // Loop regions are SC5: keep today's placeholder instead of guessing.
        warn_loop(tx, dag_id).await?;
        return Ok(Expanded::Deferred);
    }
    let placeholder = sqlx::query(
        r#"
        select region_id::text as region_id, state, try_number
          from task_instance
         where id = $1::uuid and dag_id = $2 and run_id = $3 and task_id = $4
           and region_index = -1 and working_set
           and (state is null or state in ('scheduled', 'queued', 'running', 'up_for_retry',
                                           'up_for_reschedule', 'restarting', 'deferred',
                                           'awaiting_input'))
         for update
        "#,
    )
    .bind(ti_id)
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(placeholder) = placeholder else {
        return Ok(Expanded::Deferred);
    };
    let mut region_id: String = placeholder.get("region_id");
    // The archived attempts stay in the region the placeholder came from.
    let unmapped_region_id = region_id.clone();
    let state: Option<String> = placeholder.get("state");
    let try_number: i32 = placeholder.get("try_number");
    // A pre-region placeholder moves, with its identity, into a region of its own.
    if region_id == airflow_dags::task_scope::SENTINEL.to_string() {
        region_id =
            airflow_dags::dags_write::ensure_original_region(tx, dag_id, run_id, task_id).await?;
        sqlx::query(
            "update task_instance set region_id = $2::uuid, updated_at = now() where id = $1::uuid",
        )
        .bind(ti_id)
        .bind(&region_id)
        .execute(&mut **tx)
        .await?;
    }

    let lengths = producer_lengths(tx, dag_id, run_id, facts, dag).await?;
    let total = map_length(facts, |var| xcom_length(var, &lengths));
    let Some(total) = total else {
        // `expand_mapped_task`: an unresolvable length fails the placeholder upstream, once.
        let changed = sqlx::query(
            "update task_instance set state = 'upstream_failed', updated_at = now() \
             where id = $1::uuid and state is not distinct from $2",
        )
        .bind(ti_id)
        .bind(&state)
        .execute(&mut **tx)
        .await?
        .rows_affected();
        if changed > 0 {
            eprintln!(
                "airflow-scheduler: cannot expand task {task_id} of {dag_id}/{run_id}: {}",
                unresolved_reason(facts, dag)
            );
        }
        return Ok(Expanded::Happened);
    };

    if total < 1 {
        // A zero-length expansion marks the placeholder skipped.
        sqlx::query(
            "update task_instance set state = 'skipped', updated_at = now() \
             where id = $1::uuid and state is not distinct from $2",
        )
        .bind(ti_id)
        .bind(&state)
        .execute(&mut **tx)
        .await?;
        return Ok(Expanded::Happened);
    }

    // `get_last_try_numbers` per index, then reconcile this placeholder with index 0.
    let last: HashMap<i32, i32> = sqlx::query(
        "select region_index, max(try_number) as last \
           from task_instance \
          where dag_id = $1 and run_id = $2 and task_id = $3 \
            and region_id in ($4::uuid, $5::uuid) \
          group by region_index",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(&region_id)
    .bind(airflow_dags::task_scope::SENTINEL.to_string())
    .fetch_all(&mut **tx)
    .await?
    .iter()
    .map(|row| (row.get("region_index"), row.get("last")))
    .collect();
    if try_number > 0 {
        // The archived attempts of the placeholder coordinate are unreachable once it is gone.
        sqlx::query(
            "delete from task_instance \
             where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid \
               and region_index = -1 and working_set is null",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(&unmapped_region_id)
        .execute(&mut **tx)
        .await?;
    }
    let zero_exists: bool = sqlx::query_scalar(
        "select exists (select 1 from task_instance \
          where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid \
            and region_index = 0 and working_set)",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(&region_id)
    .fetch_one(&mut **tx)
    .await?;
    // The row the new instances copy their settings from: index 0 (the promoted placeholder, or
    // the instance that already exists) once this block is done.
    let template_id: String = if zero_exists {
        // Index 0 already exists: the placeholder itself goes away.
        sqlx::query("delete from task_instance where id = $1::uuid")
            .bind(ti_id)
            .execute(&mut **tx)
            .await?;
        sqlx::query_scalar(
            "select id::text from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid \
                and region_index = 0 and working_set",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(&region_id)
        .fetch_one(&mut **tx)
        .await?
    } else {
        let promoted = try_number.max(last.get(&0).map(|last| last + 1).unwrap_or(0));
        sqlx::query(
            "update task_instance set region_index = 0, \
                    max_tries = max_tries + ($3 - try_number), try_number = $3, updated_at = now() \
             where id = $1::uuid and region_id = $2::uuid and region_index = -1",
        )
        .bind(ti_id)
        .bind(&region_id)
        .bind(promoted)
        .execute(&mut **tx)
        .await?;
        ti_id.to_string()
    };
    let current_max: i32 = sqlx::query_scalar(
        "select coalesce(max(region_index), 0) from task_instance \
          where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(&region_id)
    .fetch_one(&mut **tx)
    .await?;

    let new_indexes: Vec<i32> = (current_max + 1..total as i32).collect();
    if !new_indexes.is_empty() {
        let settings = task_settings_for_run(tx, dag_id, run_id, task_id).await?;
        let tries: Vec<i32> = new_indexes
            .iter()
            .map(|index| last.get(index).map(|last| last + 1).unwrap_or(0))
            .collect();
        insert_map_instances(
            tx,
            dag_id,
            run_id,
            &template_id,
            &new_indexes,
            &tries,
            &state,
            &settings,
        )
        .await?;
    }

    // Indexes past the new length are not applicable, in this region only.
    sqlx::query(
        "update task_instance set state = 'removed', updated_at = now() \
         where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid \
           and region_index >= $5 and working_set",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(&region_id)
    .bind(total as i32)
    .execute(&mut **tx)
    .await?;
    Ok(Expanded::Happened)
}

/// The settings of a task in the Dag version the run resolves to: `created_dag_version_id` only
/// for a run with a bundle version, the latest otherwise.
async fn task_settings_for_run(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
) -> Result<airflow_dags::task_settings::TaskInstanceSettings, SchedulerError> {
    let pinned: Option<String> = sqlx::query_scalar(
        "select case when bundle_version <> '' then created_dag_version_id::text end \
           from dag_run where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await?;
    let version = match pinned {
        Some(version) => Some(version),
        None => latest_dag_version(&mut **tx, dag_id)
            .await?
            .map(|(version, _)| version),
    };
    let data = match version {
        Some(version) => dag_document(&mut **tx, dag_id, &version).await?,
        None => None,
    };
    let data =
        data.ok_or_else(|| sqlx::Error::Protocol(format!("{dag_id} has no Dag document")))?;
    let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
    tasks
        .settings(task_id)
        .ok_or_else(|| sqlx::Error::Protocol(format!("task {task_id} has no settings")))?
        .map_err(|err| sqlx::Error::Protocol(format!("task {task_id} settings: {err:?}")).into())
}

/// The map instances `indexes` of a task, created from the serialized task definition (as
/// 3.4.1's `refresh_from_task` does) with the reference's per-index try numbers
/// (`task.retries + try_number`).
#[allow(clippy::too_many_arguments)]
async fn insert_map_instances(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    template_id: &str,
    indexes: &[i32],
    tries: &[i32],
    state: &Option<String>,
    settings: &airflow_dags::task_settings::TaskInstanceSettings,
) -> Result<Vec<String>, sqlx::Error> {
    let run_carrier: Option<Value> =
        sqlx::query_scalar("select context_carrier from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_one(&mut **tx)
            .await?;
    let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
    let ids: Vec<String> = indexes
        .iter()
        .map(|_| uuid::Uuid::now_v7().to_string())
        .collect();
    let max_tries_each: Vec<i32> = tries
        .iter()
        .map(|try_number| settings.max_tries as i32 + try_number)
        .collect();
    let carriers: Vec<Value> = indexes
        .iter()
        .map(|_| {
            // Stored as the ExtendedJSON envelope the column expects.
            airflow_dags::task_carrier::encode_carrier(
                &airflow_dags::task_carrier::new_task_run_carrier(run_carrier.as_ref()),
            )
        })
        .collect();
    sqlx::query(
        r#"
        insert into task_instance (
            id, task_id, dag_id, run_id, try_number, hostname, unixname, queue, pool, pool_slots,
            priority_weight, max_tries, executor, executor_config, operator,
            custom_operator_name, is_stub, region_index, region_id, state, working_set,
            task_display_name, dag_version_id, context_carrier, updated_at)
        select slot.id::uuid, old.task_id, old.dag_id, old.run_id, slot.try_number, '',
               $8, $9, $10, $11, $12, slot.max_tries, $13, $14, $15, $16, $17, slot.idx,
               old.region_id, $7, true,
               -- 3.4.1 leaves display name unset on expansion-created mapped instances.
               null, old.dag_version_id, slot.carrier, now()
          from unnest($2::text[], $3::int[], $4::int[], $5::int[], $6::jsonb[])
               as slot(id, idx, try_number, max_tries, carrier)
         cross join task_instance old
         where old.id = $1::uuid
        "#,
    )
    .bind(template_id)
    .bind(&ids)
    .bind(indexes)
    .bind(tries)
    .bind(&max_tries_each)
    .bind(&carriers)
    .bind(state)
    .bind(&unixname)
    .bind(&settings.queue)
    .bind(&settings.pool)
    .bind(settings.pool_slots)
    .bind(settings.priority_weight)
    .bind(settings.executor.as_deref())
    .bind(settings.executor_config.as_deref())
    .bind(&settings.operator)
    .bind(settings.custom_operator_name.as_deref())
    .bind(settings.is_stub)
    .execute(&mut **tx)
    .await?;
    Ok(ids)
}

/// What [`revise_map_indexes`] did.
#[derive(Debug, Default)]
pub struct Revised {
    /// Indexes past the new length, now removed: the caller must not schedule them.
    pub removed: Vec<i32>,
    /// Whether a state changed or an instance was created.
    pub changed: bool,
    /// Map indexes of missing instances created by revision (state NULL, schedulable).
    pub created_indexes: Vec<i32>,
    /// Ids of missing instances created by revision (state NULL, schedulable).
    pub created: Vec<String>,
}

/// `_revise_map_indexes_if_mapped` (`dagrun.py:2575-2652`): the length of an already expanded
/// task changed (a producer re-ran), so the indexes past it are marked removed and the missing
/// ones are created. A removed index is never restored here (`DR:2243-2246`); that is
/// `_check_for_removed_or_restored_tasks`.
pub async fn revise_map_indexes(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    ti_id: &str,
    mapped_pass: &MappedPass,
) -> Result<Revised, SchedulerError> {
    // NotFullyPopulated or a region-dependent length: the port resolves one length per task
    // per pass, so a task whose producer runs in a mapped region has no single global length to
    // revise against. `MappedPass::ti_count` is `None` for both, and we leave it untouched here
    // (the same as the other region-dependent paths that are still deferred).
    let Some(total) = mapped_pass.ti_count(task_id) else {
        return Ok(Revised::default());
    };
    let region_id: String =
        sqlx::query_scalar("select region_id::text from task_instance where id = $1::uuid")
            .bind(ti_id)
            .fetch_one(&mut **tx)
            .await?;
    let existing: std::collections::HashSet<i32> = sqlx::query_scalar(
        "select region_index from task_instance \
          where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid \
            and working_set",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(&region_id)
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .collect();
    let mut removed: Vec<i32> = existing
        .iter()
        .copied()
        .filter(|index| *index >= total as i32)
        .collect();
    removed.sort_unstable();
    let updated = if !removed.is_empty() {
        sqlx::query(
            "update task_instance set state = 'removed', updated_at = now() \
             where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid \
               and region_index = any($5) and working_set \
               and state is distinct from 'removed'",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(&region_id)
        .bind(&removed)
        .execute(&mut **tx)
        .await?
        .rows_affected()
    } else {
        0
    };
    let missing: Vec<i32> = (0..total as i32)
        .filter(|index| !existing.contains(index))
        .collect();
    if !missing.is_empty() {
        let last: HashMap<i32, i32> = sqlx::query(
            "select region_index, max(try_number) as last \
               from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = $3 \
                and region_id in ($4::uuid, $5::uuid) \
              group by region_index",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(&region_id)
        .bind(airflow_dags::task_scope::SENTINEL.to_string())
        .fetch_all(&mut **tx)
        .await?
        .iter()
        .map(|row| (row.get("region_index"), row.get("last")))
        .collect();
        let settings = task_settings_for_run(tx, dag_id, run_id, task_id).await?;
        let tries: Vec<i32> = missing
            .iter()
            .map(|index| last.get(index).map(|last| last + 1).unwrap_or(0))
            .collect();
        let created = insert_map_instances(
            tx, dag_id, run_id, ti_id, &missing, &tries, &None, &settings,
        )
        .await?;
        return Ok(Revised {
            changed: true,
            removed,
            created_indexes: missing,
            created,
        });
    }
    Ok(Revised {
        changed: updated > 0,
        removed,
        created_indexes: Vec::new(),
        created: Vec::new(),
    })
}

#[cfg(test)]
impl MappedPass {
    pub(crate) fn with_counts(
        group_counts: HashMap<String, Option<usize>>,
        ti_counts: HashMap<String, Option<usize>>,
    ) -> Self {
        Self {
            group_counts,
            ti_counts,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn group(id: &str, input: Value) -> airflow_dags::task_settings::MappedGroup {
        airflow_dags::task_settings::MappedGroup {
            group_id: id.to_string(),
            input,
        }
    }

    fn counts(entries: &[(&str, usize)]) -> HashMap<String, Option<usize>> {
        entries
            .iter()
            .map(|(id, count)| (id.to_string(), Some(*count)))
            .collect()
    }

    #[test]
    fn relevant_indexes_follow_the_ancestor_mixed_radix() {
        let outer = group(
            "outer",
            json!({"type": "list-of-dicts", "value": [1, 2, 3]}),
        );
        let inner = group(
            "inner",
            json!({"type": "list-of-dicts", "value": [1, 2, 3, 4]}),
        );
        let counts = counts(&[("outer", 3), ("inner", 4)]);

        // One group: b[1] depends on a[1] only.
        let flat = [outer.clone()];
        assert_eq!(
            relevant_indexes(&flat, &flat, false, Some(3), 1, &counts),
            Some(RelevantIndexes::One(1))
        );
        // Nested (3 x 4 = 12): b[5] is outer index 1.
        let nested = [inner.clone(), outer.clone()];
        assert_eq!(
            relevant_indexes(
                &nested,
                std::slice::from_ref(&outer),
                false,
                Some(12),
                5,
                &counts
            ),
            Some(RelevantIndexes::One(1))
        );
        // The relative is further mapped below the common ancestor: a range of its instances.
        assert_eq!(
            relevant_indexes(
                std::slice::from_ref(&outer),
                &nested,
                false,
                Some(3),
                1,
                &counts
            ),
            Some(RelevantIndexes::Range { start: 1, end: 2 })
        );
        // A mapped relative is further mapped even at the same level.
        assert_eq!(
            relevant_indexes(&flat, &flat, true, Some(3), 1, &counts),
            Some(RelevantIndexes::Range { start: 1, end: 2 })
        );
        // No common group: the whole expansion.
        assert_eq!(
            relevant_indexes(
                &flat,
                &[group("other", json!({}))],
                false,
                Some(3),
                1,
                &counts
            ),
            None
        );
        // Unknown or empty count: the whole expansion.
        assert_eq!(
            relevant_indexes(&flat, &flat, false, None, 1, &counts),
            None
        );
        assert_eq!(
            relevant_indexes(&flat, &flat, false, Some(0), 1, &counts),
            None
        );
        // The placeholder index stays negative (Python floor division).
        assert_eq!(
            relevant_indexes(
                &nested,
                std::slice::from_ref(&outer),
                false,
                Some(12),
                -1,
                &counts
            ),
            Some(RelevantIndexes::One(-1))
        );
    }

    #[test]
    fn map_lengths_resolve_xcoms_and_keep_unknowns() {
        let facts = MappedFacts {
            expand_input: Some(json!({
                "type": "dict-of-lists",
                "value": {"__type": "dict", "__var": {
                    "a": [1, 2, 3],
                    "b": {"__type": "tuple", "__var": [1, 2]},
                    "c": {"__type": "xcomref", "__var": {"task_id": "source", "key": "return_value"}},
                    "d": {"__type": "dict", "__var": {"x": 1, "y": 2, "z": 3}},
                }}
            })),
            groups: vec![group(
                "outer",
                json!({"type": "list-of-dicts", "value": [{"n": 1}, {"n": 2}]}),
            )],
            in_loop: false,
        };
        // 3 * 2 * len(source) * 3, times the group's 2.
        let source = |var: &Value| {
            (var.get("task_id").and_then(Value::as_str) == Some("source")).then_some(5)
        };
        assert_eq!(map_length(&facts, source), Some(180));
        assert_eq!(map_length(&facts, |_| None), None);
        let no_groups = MappedFacts {
            groups: Vec::new(),
            ..facts.clone()
        };
        assert_eq!(map_length(&no_groups, |_| Some(1)), Some(18));
        let empty = MappedFacts {
            expand_input: Some(json!({
                "type": "dict-of-lists", "value": {"__type": "dict", "__var": {}}
            })),
            ..MappedFacts::default()
        };
        assert_eq!(map_length(&empty, |_| None), Some(0));
    }

    #[test]
    fn xcom_lengths_combine_map_zip_and_concat() {
        let lengths: HashMap<String, Option<usize>> = [
            ("a".to_string(), Some(3)),
            ("b".to_string(), Some(5)),
            ("waiting".to_string(), None),
        ]
        .into_iter()
        .collect();
        let plain = |task: &str| json!({"task_id": task, "key": "return_value"});
        assert_eq!(xcom_length(&plain("a"), &lengths), Some(3));
        assert_eq!(xcom_length(&plain("waiting"), &lengths), None);
        assert_eq!(
            xcom_length(&json!({"type": "map", "arg": plain("a")}), &lengths),
            Some(3)
        );
        assert_eq!(
            xcom_length(
                &json!({"type": "zip", "args": [plain("a"), plain("b")]}),
                &lengths
            ),
            Some(3)
        );
        assert_eq!(
            xcom_length(
                &json!({"type": "zip", "args": [plain("a"), plain("b")], "fillvalue": 0}),
                &lengths
            ),
            Some(5)
        );
        assert_eq!(
            xcom_length(
                &json!({"type": "concat", "args": [plain("a"), plain("b")]}),
                &lengths
            ),
            Some(8)
        );
        assert_eq!(
            xcom_length(
                &json!({"type": "zip", "args": [plain("a"), plain("waiting")]}),
                &lengths
            ),
            None
        );
    }

    #[test]
    fn referenced_tasks_walks_every_composed_input() {
        let facts = MappedFacts {
            expand_input: Some(json!({
                "type": "dict-of-lists",
                "value": {"__type": "dict", "__var": {
                    "x": {"__type": "xcomref", "__var": {
                        "type": "zip", "args": [
                            {"task_id": "a", "key": "return_value"},
                            {"task_id": "b", "key": "return_value"},
                        ]
                    }},
                }}
            })),
            groups: vec![group(
                "outer",
                json!({
                    "type": "list-of-dicts",
                    "value": {"__type": "xcomref", "__var": {"task_id": "c", "key": "return_value"}}
                }),
            )],
            in_loop: false,
        };
        assert_eq!(referenced_tasks(&facts), vec!["a", "b", "c"]);
    }

    #[test]
    fn a_mapped_producer_counts_only_its_xcom_rows() {
        let success = Some("success".to_string());
        // One instance with a value, one skipped and one returning None (both without a row).
        assert_eq!(
            mapped_instance_count(&[
                (success.clone(), Some(0)),
                (Some("skipped".to_string()), None),
                (success.clone(), None),
            ]),
            Some(1)
        );
        assert_eq!(
            mapped_instance_count(&[(Some("running".to_string()), Some(0))]),
            None
        );
        assert_eq!(mapped_instance_count(&[]), Some(0));
        // A producer inside a mapped group needs coordinates; one outside resolves its rows.
        assert_eq!(
            mapped_producer_length(&[(success.clone(), Some(0))], false),
            Some(1)
        );
        assert_eq!(mapped_producer_length(&[(success, Some(0))], true), None);
    }

    fn literal_facts(count: usize) -> MappedFacts {
        MappedFacts {
            expand_input: Some(json!({
                "type": "dict-of-lists",
                "value": {"__type": "dict", "__var": {
                    "x": {"__type": "list", "__var": (0..count).collect::<Vec<_>>()}
                }}
            })),
            groups: Vec::new(),
            in_loop: false,
        }
    }

    fn empty_dag() -> DagFacts {
        DagFacts {
            order: Vec::new(),
            upstream: std::collections::HashMap::new(),
            tasks: std::collections::HashMap::new(),
            leaves: std::collections::HashSet::new(),
            setup_ancestors: std::collections::HashMap::new(),
            setup_scope: std::collections::HashMap::new(),
            dagrun_timeout_secs: None,
            catchup: false,
            fail_fast: false,
            mapped: std::collections::HashMap::new(),
            max_consecutive_failed_dag_runs: 0,
            assets: crate::assets::AssetSchedule::default(),
        }
    }

    use airflow_db::scratch::ScratchDatabase;

    const DB_DAG: &str = "db-mapped";
    const DB_RUN: &str = "db-run";
    const DB_VERSION: &str = "00000000-0000-0000-0000-0000000000ff";
    const DB_REGION: &str = "00000000-0000-0000-0000-0000000000aa";
    const PLACEHOLDER: &str = "00000000-0000-0000-0000-000000000001";

    async fn scratch() -> ScratchDatabase {
        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect(
            "AIRFLOW_SCHEDULER_DSN (a PostgreSQL server, never the Airflow installation DSN)",
        );
        ScratchDatabase::migrated(&dsn).await
    }

    /// A Dag, a version, a running run and one mapped region: what the real foreign keys need.
    async fn seed_run(pool: &sqlx::PgPool) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
            insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, fail_fast)
            values ('{DB_DAG}', false, false, 'dags-folder', '/opt/airflow/dags/mapped.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false, false);
            insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                     created_at, last_updated)
            values ('{DB_VERSION}'::uuid, 1, '{DB_DAG}', 'dags-folder', 'v1', now(), now());
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                                 conf, created_dag_version_id, bundle_version)
            values (nextval('dag_run_id_seq'), '{DB_DAG}', '{DB_RUN}', 'manual', now(),
                    'running', '2026-12-01T00:00:00Z', '{{}}'::jsonb, '{DB_VERSION}'::uuid, 'v1');
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            values ('00000000-0000-0000-0000-0000000000d1'::uuid, '{DB_DAG}',
                    '{{"dag": {{"dag_id": "{DB_DAG}", "tasks": [{{"__var": {{"task_id": "m", "task_type": "EmptyOperator", "_is_mapped": true, "retries": 2, "downstream_task_ids": [], "pool": "default_pool", "pool_slots": 1, "queue": "default", "priority_weight": 1, "weight_rule": "downstream"}}, "__type": "operator"}}], "task_group": {{"group_id": null, "children": {{"m": ["operator", "m"]}}}}}}}}'::jsonb,
                    now(), now(), 'h', '{DB_VERSION}'::uuid);
            insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path,
                                        resumes_from_index, slot_key, created_at)
            values ('{DB_REGION}'::uuid, '{DB_DAG}', '{DB_RUN}', 'm', '{DB_REGION}'::uuid,
                    ''::bytea, 0, '\x00'::bytea, now());
            "#
        )))
        .execute(pool)
        .await
        .expect("seed");
    }

    #[allow(clippy::too_many_arguments)]
    async fn ti_task<'e, E>(
        executor: E,
        task: &str,
        id: &str,
        region: &str,
        index: i32,
        state: Option<&str>,
        try_number: i32,
        working_set: Option<bool>,
    ) where
        E: sqlx::Executor<'e, Database = sqlx::Postgres>,
    {
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, state, working_set, hostname, region_id,
                                       region_index)
            values ($1::uuid, $2, $3, $4, $5, 2, 'default_pool', 1, $6, $7, 'test', $8::uuid, $9)
            "#,
        )
        .bind(id)
        .bind(task)
        .bind(DB_DAG)
        .bind(DB_RUN)
        .bind(try_number)
        .bind(state)
        .bind(working_set)
        .bind(region)
        .bind(index)
        .execute(executor)
        .await
        .expect("ti");
    }

    async fn ti<'e, E>(
        executor: E,
        id: &str,
        region: &str,
        index: i32,
        state: Option<&str>,
        try_number: i32,
        working_set: Option<bool>,
    ) where
        E: sqlx::Executor<'e, Database = sqlx::Postgres>,
    {
        ti_task(
            executor,
            "m",
            id,
            region,
            index,
            state,
            try_number,
            working_set,
        )
        .await;
    }

    async fn xcom(pool: &sqlx::PgPool, ti_id: &str, mapped_length: Option<i32>) {
        sqlx::query(
            r#"
            insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result,
                                 mapped_length)
            values (gen_random_uuid(), $1::uuid, 'return_value', 'null'::jsonb, now(), null, $2)
            "#,
        )
        .bind(ti_id)
        .bind(mapped_length)
        .execute(pool)
        .await
        .expect("xcom");
    }

    fn xcom_facts(task: &str) -> MappedFacts {
        MappedFacts {
            expand_input: Some(json!({
                "type": "dict-of-lists",
                "value": {"__type": "dict", "__var": {
                    "x": {"__type": "xcomref", "__var": {"task_id": task, "key": "return_value"}}
                }}
            })),
            groups: Vec::new(),
            in_loop: false,
        }
    }

    fn producer(task_id: &str, is_mapped: bool) -> crate::state::TaskFacts {
        crate::state::TaskFacts {
            task_id: task_id.to_string(),
            task_type: "EmptyOperator".to_string(),
            upstream: Vec::new(),
            downstream: Vec::new(),
            is_setup: false,
            is_teardown: false,
            on_failure_fail_dagrun: false,
            can_skip_downstream: false,
            start_from_trigger: false,
            start_trigger_args: None,
            start_trigger_args_error: None,
            execution_timeout_secs: None,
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
            is_mapped,
        }
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn xcom_producers_expand_or_fail_upstream() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // A plain producer whose value stored its length.
        ti_task(
            pool,
            "p1",
            "00000000-0000-0000-0000-000000000101",
            DB_REGION,
            -1,
            Some("success"),
            0,
            Some(true),
        )
        .await;
        xcom(pool, "00000000-0000-0000-0000-000000000101", Some(3)).await;
        // A mapped producer: index 0 has an XCom, index 1 was skipped and index 2 returned None.
        ti_task(
            pool,
            "p2",
            "00000000-0000-0000-0000-000000000201",
            DB_REGION,
            0,
            Some("success"),
            0,
            Some(true),
        )
        .await;
        xcom(pool, "00000000-0000-0000-0000-000000000201", None).await;
        ti_task(
            pool,
            "p2",
            "00000000-0000-0000-0000-000000000202",
            DB_REGION,
            1,
            Some("skipped"),
            0,
            Some(true),
        )
        .await;
        ti_task(
            pool,
            "p2",
            "00000000-0000-0000-0000-000000000203",
            DB_REGION,
            2,
            Some("success"),
            0,
            Some(true),
        )
        .await;
        // A producer still running, and a finished plain one without an XCom row.
        ti_task(
            pool,
            "p3",
            "00000000-0000-0000-0000-000000000301",
            DB_REGION,
            0,
            Some("running"),
            0,
            Some(true),
        )
        .await;
        ti_task(
            pool,
            "p4",
            "00000000-0000-0000-0000-000000000401",
            DB_REGION,
            -1,
            Some("success"),
            0,
            Some(true),
        )
        .await;
        for (task, id) in [
            ("m1", "00000000-0000-0000-0000-000000000011"),
            ("m2", "00000000-0000-0000-0000-000000000012"),
            ("m3", "00000000-0000-0000-0000-000000000013"),
            ("m4", "00000000-0000-0000-0000-000000000014"),
        ] {
            ti_task(pool, task, id, DB_REGION, -1, None, 0, Some(true)).await;
        }
        let dag = {
            let mut dag = empty_dag();
            for (task, is_mapped) in [("p1", false), ("p2", true), ("p3", true), ("p4", false)] {
                let facts = producer(task, is_mapped);
                dag.tasks.insert(facts.task_id.clone(), facts);
            }
            dag
        };

        // The expanded tasks must be in the serialized Dag, where their settings are read.
        sqlx::query(
            "update serialized_dag set data = jsonb_set(data, '{dag,tasks}', data #> '{dag,tasks}' || \
             (select jsonb_agg(jsonb_set(data #> '{dag,tasks,0}', '{__var,task_id}', to_jsonb(t))) \
                from unnest(array['m1', 'm2', 'm3', 'm4']) as t))",
        )
        .execute(pool)
        .await
        .expect("serialized tasks");

        let mut tx = pool.begin().await.expect("transaction");
        for (task, placeholder, producer) in [
            ("m1", "00000000-0000-0000-0000-000000000011", "p1"),
            ("m2", "00000000-0000-0000-0000-000000000012", "p2"),
            ("m3", "00000000-0000-0000-0000-000000000013", "p3"),
            ("m4", "00000000-0000-0000-0000-000000000014", "p4"),
        ] {
            let expanded = expand_placeholder(
                &mut tx,
                DB_DAG,
                DB_RUN,
                task,
                placeholder,
                &xcom_facts(producer),
                &dag,
            )
            .await
            .expect("expand");
            assert_eq!(expanded, Expanded::Happened, "{task}");
        }
        let counts: Vec<(String, i64, Option<String>)> = sqlx::query_as(
            "select task_id, count(*), max(state) from task_instance \
              where dag_id = $1 and run_id = $2 and task_id like 'm%' \
              group by task_id order by task_id",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_all(&mut *tx)
        .await
        .expect("read back");
        // A plain XCom length of 3, a mapped producer with one XCom row, two upstream failures.
        assert_eq!(
            counts,
            vec![
                ("m1".to_string(), 3, None),
                ("m2".to_string(), 1, None),
                ("m3".to_string(), 1, Some("upstream_failed".to_string())),
                ("m4".to_string(), 1, Some("upstream_failed".to_string())),
            ]
        );
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn an_existing_index_zero_deletes_the_placeholder() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        ti(pool, PLACEHOLDER, DB_REGION, -1, None, 0, Some(true)).await;
        ti(
            pool,
            "00000000-0000-0000-0000-000000000002",
            DB_REGION,
            0,
            Some("success"),
            1,
            Some(true),
        )
        .await;

        let mut tx = pool.begin().await.expect("transaction");
        let expanded = expand_placeholder(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            PLACEHOLDER,
            &literal_facts(3),
            &empty_dag(),
        )
        .await
        .expect("expand");
        assert_eq!(expanded, Expanded::Happened);

        let rows: Vec<(String, i32, i32, Option<String>)> = sqlx::query_as(
            "select id::text, region_index, try_number, state from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' order by region_index",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_all(&mut *tx)
        .await
        .expect("read back");
        assert_eq!(
            rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            vec![0, 1, 2],
            "the placeholder is gone and only indexes above the current maximum are created"
        );
        assert_eq!(rows[0].0, "00000000-0000-0000-0000-000000000002");
        assert_eq!(rows[0].2, 1, "the live index 0 keeps its attempt");
        assert_eq!(rows[1].2, 0);
        assert_eq!(
            rows[2].3, None,
            "new instances start from the placeholder's state"
        );
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn archived_attempts_of_the_placeholder_are_deleted() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        let sentinel = airflow_dags::task_scope::SENTINEL.to_string();
        // The placeholder still points at the sentinel region and already ran once before:
        // its archived attempt lives there, not where the placeholder moves to.
        ti(pool, PLACEHOLDER, &sentinel, -1, None, 2, Some(true)).await;
        ti(
            pool,
            "00000000-0000-0000-0000-000000000003",
            &sentinel,
            -1,
            Some("failed"),
            1,
            None,
        )
        .await;

        let mut tx = pool.begin().await.expect("transaction");
        let expanded = expand_placeholder(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            PLACEHOLDER,
            &literal_facts(2),
            &empty_dag(),
        )
        .await
        .expect("expand");
        assert_eq!(expanded, Expanded::Happened);

        let rows: Vec<(String, String, i32, i32)> = sqlx::query_as(
            "select id::text, region_id::text, region_index, try_number from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' order by region_index",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_all(&mut *tx)
        .await
        .expect("read back");
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].1, DB_REGION,
            "the placeholder moves into the task's region"
        );
        assert_eq!(rows[0].2, 0);
        assert_eq!(
            rows[0].3, 2,
            "the placeholder is promoted with its try number"
        );
        assert_eq!(rows[1].2, 1);
        assert!(
            !rows
                .iter()
                .any(|row| row.0 == "00000000-0000-0000-0000-000000000003"),
            "the archived attempt is unreachable and deleted"
        );

        // A new instance's carrier is the ExtendedJSON envelope the column expects.
        let carrier: Option<Value> = sqlx::query_scalar(
            "select context_carrier from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' and region_index = 1",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_one(&mut *tx)
        .await
        .expect("carrier");
        let carrier = carrier.expect("new instance carrier");
        assert_eq!(carrier.get("__type").and_then(Value::as_str), Some("dict"));
        assert!(carrier.get("__var").is_some_and(Value::is_object));

        // Also when the run itself has no carrier.
        sqlx::query("update dag_run set context_carrier = null where dag_id = $1 and run_id = $2")
            .bind(DB_DAG)
            .bind(DB_RUN)
            .execute(&mut *tx)
            .await
            .expect("clear carrier");
        ti(
            &mut *tx,
            "00000000-0000-0000-0000-000000000004",
            DB_REGION,
            -1,
            None,
            0,
            Some(true),
        )
        .await;
        let expanded = expand_placeholder(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            "00000000-0000-0000-0000-000000000004",
            &literal_facts(3),
            &empty_dag(),
        )
        .await
        .expect("expand");
        assert_eq!(expanded, Expanded::Happened);
        let carrier: Option<Value> = sqlx::query_scalar(
            "select context_carrier from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' and region_index = 2",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_one(&mut *tx)
        .await
        .expect("carrier");
        let carrier = carrier.expect("carrier without a run carrier");
        assert_eq!(carrier.get("__type").and_then(Value::as_str), Some("dict"));
        assert_eq!(carrier.get("__var"), Some(&json!({})));
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn revise_trims_extends_and_keeps_removed_instances() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // The current instance: revise reads its region and max_tries (2 from the test helper).
        ti(
            pool,
            PLACEHOLDER,
            DB_REGION,
            1,
            Some("up_for_retry"),
            1,
            Some(true),
        )
        .await;
        ti(
            pool,
            "00000000-0000-0000-0000-000000000002",
            DB_REGION,
            0,
            Some("success"),
            0,
            Some(true),
        )
        .await;
        ti(
            pool,
            "00000000-0000-0000-0000-000000000003",
            DB_REGION,
            2,
            Some("success"),
            0,
            Some(true),
        )
        .await;
        ti(
            pool,
            "00000000-0000-0000-0000-000000000004",
            DB_REGION,
            3,
            Some("removed"),
            0,
            Some(true),
        )
        .await;
        // An archived attempt past the current length: its try number still counts.
        ti(
            pool,
            "00000000-0000-0000-0000-000000000005",
            DB_REGION,
            4,
            Some("failed"),
            2,
            None,
        )
        .await;

        let mut tx = pool.begin().await.expect("transaction");
        let pass = |count: usize| {
            MappedPass::with_counts(
                HashMap::new(),
                HashMap::from([("m".to_string(), Some(count))]),
            )
        };

        // Trim: indexes past the length are removed, the others are untouched.
        let revised = revise_map_indexes(&mut tx, DB_DAG, DB_RUN, "m", PLACEHOLDER, &pass(2))
            .await
            .expect("trim");
        assert_eq!(revised.removed, vec![2, 3]);
        assert!(revised.changed);

        // Extend back: a removed index stays removed, it is not recreated.
        let revised = revise_map_indexes(&mut tx, DB_DAG, DB_RUN, "m", PLACEHOLDER, &pass(4))
            .await
            .expect("extend back");
        assert!(revised.removed.is_empty());
        assert!(!revised.changed);

        // Grow past the existing indexes: the missing ones are created, try numbers continue.
        let revised = revise_map_indexes(&mut tx, DB_DAG, DB_RUN, "m", PLACEHOLDER, &pass(6))
            .await
            .expect("grow");
        assert!(revised.removed.is_empty());
        assert!(revised.changed);

        let rows: Vec<(i32, Option<String>, i32, i32)> = sqlx::query_as(
            "select region_index, state, try_number, max_tries from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' and working_set \
              order by region_index",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_all(&mut *tx)
        .await
        .expect("read back");
        assert_eq!(
            rows,
            vec![
                (0, Some("success".to_string()), 0, 2),
                (1, Some("up_for_retry".to_string()), 1, 2),
                (2, Some("removed".to_string()), 0, 2),
                (3, Some("removed".to_string()), 0, 2),
                // try_number is the archived attempt's 2 plus one, max_tries adds it.
                (4, None, 3, 5),
                (5, None, 0, 2),
            ]
        );
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn expand_promotes_placeholder_with_original_max_tries_formula() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // retries=2, placeholder cleared once: try_number=2, max_tries = previous try 1 + retries 2 = 3.
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, state, working_set, hostname, region_id,
                                       region_index)
            values ($1::uuid, 'm', $2, $3, 2, 3, 'default_pool', 1, 'scheduled', true,
                    'test', $4::uuid, -1)
            "#,
        )
        .bind("00000000-0000-0000-0000-0000000000a1")
        .bind(DB_DAG)
        .bind(DB_RUN)
        .bind(DB_REGION)
        .execute(pool)
        .await
        .expect("placeholder");
        let mut dag = empty_dag();
        dag.tasks.insert("m".to_string(), producer("m", true));
        let mut tx = pool.begin().await.expect("transaction");
        let expanded = expand_placeholder(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            "00000000-0000-0000-0000-0000000000a1",
            &literal_facts(2),
            &dag,
        )
        .await
        .expect("expand");
        assert_eq!(expanded, Expanded::Happened);
        let row: (i32, i32, i32) = sqlx::query_as(
            "select region_index, try_number, max_tries from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' and region_index = 0",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_one(&mut *tx)
        .await
        .expect("promoted");
        // Promotion keeps the original max_tries (3), not retries + promoted_try (4).
        assert_eq!(row, (0, 2, 3));
        let row1: (i32, i32) = sqlx::query_as(
            "select try_number, max_tries from task_instance               where dag_id = $1 and run_id = $2 and task_id = 'm' and region_index = 1",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_one(&mut *tx)
        .await
        .expect("index 1");
        // New index uses task.retries (2) + try_number (0), not the template's max_tries.
        assert_eq!(row1, (0, 2));
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn read_lengths_resolves_mapped_producer_in_single_non_nil_region() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // Normal mapped producer (no mapped group) with finished rows in a non-nil region.
        for (i, id) in [
            (0, "00000000-0000-0000-0000-000000000211"),
            (1, "00000000-0000-0000-0000-000000000212"),
        ] {
            ti_task(pool, "p", id, DB_REGION, i, Some("success"), 0, Some(true)).await;
            xcom(pool, id, None).await;
        }
        let mut dag = empty_dag();
        dag.tasks.insert("p".to_string(), producer("p", true));
        dag.mapped.insert("p".to_string(), MappedFacts::default());
        let mut tx = pool.begin().await.expect("tx");
        let lengths = read_lengths(&mut tx, DB_DAG, DB_RUN, &["p".to_string()], &dag)
            .await
            .expect("lengths");
        assert_eq!(lengths.get("p"), Some(&Some(2)));
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn read_lengths_is_none_for_mapped_producer_in_non_nil_region() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // Mapped producer in a mapped group, rows in a non-nil region (DB_REGION).
        for (i, id) in [
            (0, "00000000-0000-0000-0000-000000000201"),
            (1, "00000000-0000-0000-0000-000000000202"),
        ] {
            ti_task(pool, "p", id, DB_REGION, i, Some("success"), 0, Some(true)).await;
            xcom(pool, id, None).await;
        }
        let mut dag = empty_dag();
        dag.tasks.insert("p".to_string(), producer("p", true));
        dag.mapped.insert(
            "p".to_string(),
            MappedFacts {
                expand_input: None,
                groups: vec![airflow_dags::task_settings::MappedGroup {
                    group_id: "g".to_string(),
                    input: json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"x": {"__type": "list", "__var": [1, 2]}}}
                    }),
                }],
                in_loop: false,
            },
        );
        let mut tx = pool.begin().await.expect("tx");
        let lengths = read_lengths(&mut tx, DB_DAG, DB_RUN, &["p".to_string()], &dag)
            .await
            .expect("lengths");
        assert_eq!(lengths.get("p"), Some(&None));
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn revise_uses_task_retries_not_instance_max_tries() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // retries=2, index 0 was cleared after try 1: max_tries = retries + try_number = 3.
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, state, working_set, hostname, region_id,
                                       region_index)
            values ($1::uuid, 'm', $2, $3, 1, 3, 'default_pool', 1, 'up_for_retry', true,
                    'test', $4::uuid, 0)
            "#,
        )
        .bind("00000000-0000-0000-0000-000000000010")
        .bind(DB_DAG)
        .bind(DB_RUN)
        .bind(DB_REGION)
        .execute(pool)
        .await
        .expect("index 0");
        let mut tx = pool.begin().await.expect("transaction");
        let pass =
            MappedPass::with_counts(HashMap::new(), HashMap::from([("m".to_string(), Some(2))]));
        let revised = revise_map_indexes(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            "00000000-0000-0000-0000-000000000010",
            &pass,
        )
        .await
        .expect("revise");
        assert!(revised.changed);
        let row: (i32, i32) = sqlx::query_as(
            "select try_number, max_tries from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' and region_index = 1 and working_set",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_one(&mut *tx)
        .await
        .expect("new index");
        // No history for index 1: try_number 0, max_tries = task.retries (2), not 3.
        assert_eq!(row, (0, 2));
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn revise_creates_missing_index_from_task_definition_not_template() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // Template row has stale mutable config (pool differs from serialized task).
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, state, working_set, hostname, region_id,
                                       region_index, queue, priority_weight, operator)
            values ($1::uuid, 'm', $2, $3, 0, 2, 'small_pool', 9, 'success', true,
                    'test', $4::uuid, 0, 'old_queue', 99, 'OldOperator')
            "#,
        )
        .bind("00000000-0000-0000-0000-0000000000b1")
        .bind(DB_DAG)
        .bind(DB_RUN)
        .bind(DB_REGION)
        .execute(pool)
        .await
        .expect("index 0");
        // A run without a bundle version reads the latest Dag version.
        sqlx::query("update dag_run set bundle_version = null, created_dag_version_id = null")
            .execute(pool)
            .await
            .expect("unpinned run");
        let mut tx = pool.begin().await.expect("transaction");
        let pass =
            MappedPass::with_counts(HashMap::new(), HashMap::from([("m".to_string(), Some(2))]));
        let revised = revise_map_indexes(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            "00000000-0000-0000-0000-0000000000b1",
            &pass,
        )
        .await
        .expect("revise");
        assert!(revised.changed);
        let row: (String, i32, String, i32, String) = sqlx::query_as(
            "select pool, pool_slots, queue, priority_weight, operator from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' and region_index = 1 and working_set",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_one(&mut *tx)
        .await
        .expect("new index");
        // Mutable scheduling config comes from the serialized task definition (seed_run), not the template row.
        assert_eq!(row.0, "default_pool");
        assert_eq!(row.1, 1);
        assert_eq!(row.2, "default");
        assert_eq!(row.3, 1);
        assert_eq!(row.4, "EmptyOperator");
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn revise_leaves_rows_unchanged_when_length_unknown() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        ti(
            pool,
            "00000000-0000-0000-0000-0000000000c1",
            DB_REGION,
            0,
            Some("success"),
            0,
            Some(true),
        )
        .await;
        let before: Vec<(i32, Option<String>)> = sqlx::query_as(
            "select region_index, state from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' order by region_index",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_all(pool)
        .await
        .expect("before");
        let mut tx = pool.begin().await.expect("transaction");
        let pass =
            MappedPass::with_counts(HashMap::new(), HashMap::from([("m".to_string(), None)]));
        let revised = revise_map_indexes(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            "00000000-0000-0000-0000-0000000000c1",
            &pass,
        )
        .await
        .expect("revise");
        assert!(!revised.changed);
        assert!(revised.removed.is_empty());
        assert!(revised.created.is_empty());
        let after: Vec<(i32, Option<String>)> = sqlx::query_as(
            "select region_index, state from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' order by region_index",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_all(&mut *tx)
        .await
        .expect("after");
        assert_eq!(before, after);
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn revise_continues_try_number_from_sentinel_archived_attempt() {
        let scratch = scratch().await;
        let pool = scratch.pool();
        seed_run(pool).await;
        // Current working index 0 in the real region.
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, state, working_set, hostname, region_id,
                                       region_index)
            values ($1::uuid, 'm', $2, $3, 0, 2, 'default_pool', 1, 'success', true,
                    'test', $4::uuid, 0)
            "#,
        )
        .bind("00000000-0000-0000-0000-0000000000e1")
        .bind(DB_DAG)
        .bind(DB_RUN)
        .bind(DB_REGION)
        .execute(pool)
        .await
        .expect("index 0");
        // Archived attempt for index 1 in the sentinel region.
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, state, working_set, hostname, region_id,
                                       region_index)
            values ($1::uuid, 'm', $2, $3, 1, 3, 'default_pool', 1, 'failed', null,
                    'test', $4::uuid, 1)
            "#,
        )
        .bind("00000000-0000-0000-0000-0000000000e2")
        .bind(DB_DAG)
        .bind(DB_RUN)
        .bind(airflow_dags::task_scope::SENTINEL.to_string())
        .execute(pool)
        .await
        .expect("sentinel archived");

        let mut tx = pool.begin().await.expect("transaction");
        let pass =
            MappedPass::with_counts(HashMap::new(), HashMap::from([("m".to_string(), Some(2))]));
        let revised = revise_map_indexes(
            &mut tx,
            DB_DAG,
            DB_RUN,
            "m",
            "00000000-0000-0000-0000-0000000000e1",
            &pass,
        )
        .await
        .expect("revise");
        assert!(revised.changed);
        let row: (i32, i32) = sqlx::query_as(
            "select try_number, max_tries from task_instance \
              where dag_id = $1 and run_id = $2 and task_id = 'm' and region_index = 1 and working_set",
        )
        .bind(DB_DAG)
        .bind(DB_RUN)
        .fetch_one(&mut *tx)
        .await
        .expect("new index");
        // Sentinel archived try 1 means next try is 2; max_tries = task.retries(2) + try_number(2).
        assert_eq!(row, (2, 4));
    }
}
