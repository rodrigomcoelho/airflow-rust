//! Pure mapping math of the scheduler's dependency evaluation.
//!
//! Sources: `models/expandinput.py:112,155` (`get_parse_time_mapped_ti_count`,
//! `get_total_map_length`), `serialization/definitions/mappedoperator.py:474-486,512-618`
//! (`get_mapped_ti_count`), `models/taskinstance.py:3558-3651` (`_get_relevant_map_indexes`) and
//! `sdk/definitions/_internal/expandinput.py` (`_find_index_for_this_field`: the map index is a
//! mixed-radix number whose last mapped key varies fastest, i.e. `itertools.product` order).

use std::collections::HashMap;

use sqlx::{Postgres, Row, Transaction};

/// Product of lengths, `1` for no inputs; `None` when any length is not known yet.
pub fn product(lengths: impl IntoIterator<Item = Option<usize>>) -> Option<usize> {
    lengths
        .into_iter()
        .try_fold(1usize, |count, length| count.checked_mul(length?))
}

/// The instance count of one expand input: the product of its mapped lengths, and 0 for an
/// empty input (`expandinput.py:113,163`: an empty `dict-of-lists` maps to nothing).
pub fn expand_input_length(lengths: impl IntoIterator<Item = Option<usize>>) -> Option<usize> {
    let lengths: Vec<Option<usize>> = lengths.into_iter().collect();
    if lengths.is_empty() {
        return Some(0);
    }
    product(lengths)
}

/// The map index of a mapped ancestor within its own expansion:
/// `map_index * ancestor_ti_count // ti_count` (`taskinstance.py:3638`). `None` when either
/// count is zero; the multiplication saturates instead of overflowing.
pub fn ancestor_map_index(
    map_index: i64,
    ancestor_ti_count: usize,
    ti_count: usize,
) -> Option<i64> {
    if ti_count == 0 || ancestor_ti_count == 0 {
        return None;
    }
    Some(map_index.saturating_mul(ancestor_ti_count as i64) / ti_count as i64)
}

/// The map indexes of an upstream task that one instance of a mapped task depends on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelevantIndexes {
    /// No common mapped ancestor: every instance of the upstream is a dependency.
    All,
    Index(i64),
    /// Half-open, `range(start, stop)` with step 1.
    Range(i64, i64),
}

/// `_get_relevant_map_indexes` (`taskinstance.py:3635-3651`): one index when the upstream is not
/// further mapped inside the common ancestor, the whole partial aggregation when it is.
/// `further_mapped_inside` is `_is_further_mapped_inside(relative, ancestor)`, which needs the Dag.
pub fn relevant_map_indexes(
    map_index: i64,
    ti_count: usize,
    ancestor_ti_count: usize,
    further_mapped_inside: bool,
) -> RelevantIndexes {
    let Some(ancestor_map_index) = ancestor_map_index(map_index, ancestor_ti_count, ti_count)
    else {
        return RelevantIndexes::All;
    };
    if !further_mapped_inside {
        return RelevantIndexes::Index(ancestor_map_index);
    }
    // further_count = ti_count // ancestor_ti_count (`taskinstance.py:3649-3651`).
    let further_count = ti_count / ancestor_ti_count;
    let start = ancestor_map_index * further_count as i64;
    RelevantIndexes::Range(start, start + further_count as i64)
}

impl RelevantIndexes {
    /// `relevant == upstream_map_index` or `upstream_map_index in relevant` (`:264-267`).
    pub fn contains(&self, upstream_map_index: i64) -> bool {
        match self {
            Self::All => true,
            Self::Index(index) => *index == upstream_map_index,
            Self::Range(start, stop) => *start <= upstream_map_index && upstream_map_index < *stop,
        }
    }
}

/// Split a linear map index into one index per mapped input, the last input varying fastest
/// (`_find_index_for_this_field`). `None` for a zero length or an index past the product.
pub fn unmap_index(mut index: usize, lengths: &[usize]) -> Option<Vec<usize>> {
    if lengths.contains(&0) {
        return None;
    }
    let total = product(lengths.iter().map(|length| Some(*length)))?;
    if index >= total {
        return None;
    }
    let mut digits = vec![0; lengths.len()];
    for (position, length) in lengths.iter().enumerate().rev() {
        digits[position] = index % length;
        index /= length;
    }
    Some(digits)
}

/// The inverse of [`unmap_index`].
pub fn flat_index(indexes: &[usize], lengths: &[usize]) -> Option<usize> {
    if indexes.len() != lengths.len() || indexes.iter().zip(lengths).any(|(i, l)| *i >= *l) {
        return None;
    }
    let mut flat = 0usize;
    for (index, length) in indexes.iter().zip(lengths) {
        flat = flat.checked_mul(*length)?.checked_add(*index)?;
    }
    Some(flat)
}

/// One task's expansion inputs, carried by `DagFacts`: its own serialized expand input
/// (`{"type", "value"}`) and those of the mapped task groups enclosing it, innermost first.
#[derive(Debug, Clone, Default)]
pub struct MappedFacts {
    pub expand_input: Option<serde_json::Value>,
    pub group_inputs: Vec<serde_json::Value>,
    /// Tasks inside a loop keep their sentinel placeholder (loop regions are SC5).
    pub in_loop: bool,
}

/// `get_mapped_ti_count` (`mappedoperator.py:512-618`): the instance count of a task, `None`
/// while an input is unknown. `xcom_len` returns the length of a producer's XCom.
pub fn map_length(
    facts: &MappedFacts,
    mut xcom_len: impl FnMut(&str, &str) -> Option<usize>,
) -> Option<usize> {
    let mut count = 1usize;
    if let Some(input) = &facts.expand_input {
        count = count.checked_mul(expand_len(input, &mut xcom_len)?)?;
    }
    for input in &facts.group_inputs {
        count = count.checked_mul(expand_len(input, &mut xcom_len)?)?;
    }
    Some(count)
}

/// `SchedulerExpandInput.get_parse_time_mapped_ti_count` with the XCom references resolved.
fn expand_len(
    input: &serde_json::Value,
    xcom_len: &mut impl FnMut(&str, &str) -> Option<usize>,
) -> Option<usize> {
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
        "list-of-dicts" => match plain(input.get("value")?)? {
            serde_json::Value::Array(items) => Some(items.len()),
            _ => None,
        },
        _ => None,
    }
}

/// `len()` of one expand argument: a XCom reference asks its producer's length, a mapped
/// argument is only known when the task runs, everything else has a parse-time length.
fn argument_len(
    value: &serde_json::Value,
    xcom_len: &mut impl FnMut(&str, &str) -> Option<usize>,
) -> Option<usize> {
    match value {
        serde_json::Value::Object(map) => {
            match map.get("__type").and_then(serde_json::Value::as_str) {
                Some("xcomref") => {
                    let var = map.get("__var")?;
                    xcom_len(var.get("task_id")?.as_str()?, var.get("key")?.as_str()?)
                }
                Some("mapped_argument") => None,
                Some("dict" | "list" | "tuple" | "set" | "str") => {
                    sized_len(map.get("__var").unwrap_or(&serde_json::Value::Null))
                }
                Some(_) => None,
                None => sized_len(value),
            }
        }
        other => sized_len(other),
    }
}

fn encoded_dict(value: &serde_json::Value) -> Option<&serde_json::Map<String, serde_json::Value>> {
    match value.get("__type").and_then(serde_json::Value::as_str) {
        Some("dict") => value.get("__var")?.as_object(),
        Some(_) => None,
        None => value.as_object(),
    }
}

fn plain(value: &serde_json::Value) -> Option<&serde_json::Value> {
    static NULL: serde_json::Value = serde_json::Value::Null;
    match value {
        serde_json::Value::Object(map) => {
            match map.get("__type").and_then(serde_json::Value::as_str) {
                Some("xcomref" | "mapped_argument") => None,
                Some("dict" | "list" | "tuple" | "set" | "str") => {
                    Some(map.get("__var").unwrap_or(&NULL))
                }
                Some(_) => None,
                None => Some(value),
            }
        }
        _ => Some(value),
    }
}

/// Python `len()` of a JSON value: arrays and objects count items, strings count characters,
/// everything else has no length.
pub fn sized_len(value: &serde_json::Value) -> Option<usize> {
    match value {
        serde_json::Value::Array(items) => Some(items.len()),
        serde_json::Value::Object(map) => Some(map.len()),
        serde_json::Value::String(text) => Some(text.chars().count()),
        _ => None,
    }
}

/// What one expansion attempt did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expanded {
    /// The placeholder was resolved (skipped or promoted into its indexes).
    Happened,
    /// The length is not resolvable yet; the placeholder is left for a later pass.
    Deferred,
}

/// The producer XCom lengths of a run, `(task_id, key) -> len(value)`. A key written by more
/// than one instance (a mapped producer) is dropped: its length needs the per-coordinate
/// resolution of `mapped.rs`'s index math, which this slice does not wire yet.
pub async fn xcom_lengths(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
) -> Result<HashMap<(String, String), usize>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select ti.task_id, x.key, x.value
          from xcom_v2 x
          join task_instance ti on ti.id = x.task_instance_id
         where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(&mut **tx)
    .await?;
    let mut lengths = HashMap::new();
    let mut ambiguous = Vec::new();
    for row in rows {
        let key: (String, String) = (row.get("task_id"), row.get("key"));
        let value: Option<serde_json::Value> = row.get("value");
        let Some(length) = value.as_ref().and_then(sized_len) else {
            continue;
        };
        if lengths.insert(key.clone(), length).is_some() {
            ambiguous.push(key);
        }
    }
    for key in ambiguous {
        lengths.remove(&key);
    }
    Ok(lengths)
}

/// `TaskInstance.expand_mapped_task` (`taskinstance.py:3245-3446`) on a `-1` placeholder:
/// resolve the mapped length, then skip it, or promote it into index 0 and create the rest.
///
/// A region is already born with the placeholder (`dags_write::ensure_original_regions`), so the
/// pre-region move into a freshly minted region is not repeated here; the creation-side
/// `reconcile_legacy_expansions` covers those rows.
pub async fn expand_placeholder(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    facts: &MappedFacts,
) -> Result<Expanded, sqlx::Error> {
    if facts.in_loop {
        // Loop regions are SC5: keep today's placeholder instead of guessing.
        return Ok(Expanded::Deferred);
    }
    let lengths = xcom_lengths(tx, dag_id, run_id).await?;
    // shortcut: a length unknown yet defers; the reference marks the placeholder upstream_failed.
    let Some(total) = map_length(facts, |task, key| {
        lengths.get(&(task.to_string(), key.to_string())).copied()
    }) else {
        return Ok(Expanded::Deferred);
    };
    let row = sqlx::query(
        r#"
        select id::text as id, state
          from task_instance
         where dag_id = $1 and run_id = $2 and task_id = $3
           and region_index = -1 and working_set
           and (state is null or state in ('scheduled', 'queued', 'running', 'up_for_retry',
                                           'up_for_reschedule', 'restarting', 'deferred',
                                           'awaiting_input'))
         for update
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(Expanded::Deferred);
    };
    let id: String = row.get("id");
    let state: Option<String> = row.get("state");

    if total < 1 {
        // A zero-length expansion simply marks the placeholder skipped.
        sqlx::query(
            "update task_instance set state = 'skipped' \
             where id = $1::uuid and state is not distinct from $2",
        )
        .bind(&id)
        .bind(&state)
        .execute(&mut **tx)
        .await?;
        return Ok(Expanded::Happened);
    }

    // Promote the placeholder to index 0, then copy it for the other indexes.
    // shortcut: try_number/max_tries are copied; a re-expansion after a clear needs
    // `get_last_try_numbers` per index.
    sqlx::query(
        "update task_instance set region_index = 0 where id = $1::uuid and region_index = -1",
    )
    .bind(&id)
    .execute(&mut **tx)
    .await?;
    let ids: Vec<String> = (1..total)
        .map(|_| uuid::Uuid::now_v7().to_string())
        .collect();
    let indexes: Vec<i32> = (1..total as i32).collect();
    sqlx::query(
        r#"
        insert into task_instance (
            id, task_id, dag_id, run_id, try_number, hostname, unixname, queue, pool, pool_slots,
            priority_weight, max_tries, executor, executor_config, operator,
            custom_operator_name, is_stub, region_index, region_id, state, working_set,
            task_display_name, dag_version_id, context_carrier)
        select slot.id::uuid, old.task_id, old.dag_id, old.run_id, old.try_number, old.hostname,
               old.unixname, old.queue, old.pool, old.pool_slots, old.priority_weight,
               old.max_tries, old.executor, old.executor_config, old.operator,
               old.custom_operator_name, old.is_stub, slot.idx, old.region_id, old.state, true,
               old.task_display_name, old.dag_version_id, old.context_carrier
          from unnest($2::text[], $3::int[]) as slot(id, idx)
         cross join task_instance old
         where old.id = $1::uuid
        "#,
    )
    .bind(&id)
    .bind(&ids)
    .bind(&indexes)
    .execute(&mut **tx)
    .await?;

    // Indexes past the new length are not applicable.
    sqlx::query(
        "update task_instance set state = 'removed' \
         where dag_id = $1 and run_id = $2 and task_id = $3 and region_index >= $4 and working_set",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(total as i32)
    .execute(&mut **tx)
    .await?;
    Ok(Expanded::Happened)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn products_keep_the_empty_input_apart() {
        assert_eq!(product([Some(2), Some(3)]), Some(6));
        assert_eq!(product([Some(2), None]), None);
        assert_eq!(product([]), Some(1));
        assert_eq!(expand_input_length([]), Some(0));
        assert_eq!(expand_input_length([Some(2), Some(3)]), Some(6));
        assert_eq!(expand_input_length([Some(2), None]), None);
        assert_eq!(product([Some(usize::MAX), Some(2)]), None);
    }

    #[test]
    fn map_indexes_follow_the_product_order() {
        let lengths = [2, 3];
        let expected = [[0, 0], [0, 1], [0, 2], [1, 0], [1, 1], [1, 2]];
        for (flat, digits) in expected.iter().enumerate() {
            assert_eq!(
                unmap_index(flat, &lengths).as_deref(),
                Some(digits.as_slice())
            );
            assert_eq!(flat_index(digits, &lengths), Some(flat));
        }
        assert_eq!(unmap_index(6, &lengths), None);
        assert_eq!(unmap_index(0, &[0, 3]), None);
        assert_eq!(flat_index(&[2, 0], &lengths), None);
    }

    #[test]
    fn ancestor_indexes_spread_the_inner_expansion() {
        // tg1 expands 3, tg2 expands 2: each of the 6 outer instances owns 2 inner indexes.
        assert_eq!(ancestor_map_index(0, 3, 6), Some(0));
        assert_eq!(ancestor_map_index(3, 3, 6), Some(1));
        assert_eq!(ancestor_map_index(5, 3, 6), Some(2));
        assert_eq!(ancestor_map_index(0, 2, 6), Some(0));
        assert_eq!(ancestor_map_index(1, 2, 6), Some(0));
        assert_eq!(ancestor_map_index(2, 2, 6), Some(0));
        assert_eq!(ancestor_map_index(0, 0, 6), None);
        assert_eq!(ancestor_map_index(0, 2, 0), None);
    }

    #[test]
    fn relevant_indexes_match_the_reference_examples() {
        assert_eq!(
            relevant_map_indexes(0, 6, 3, false),
            RelevantIndexes::Index(0)
        );
        assert_eq!(
            relevant_map_indexes(4, 6, 3, false),
            RelevantIndexes::Index(2)
        );
        assert_eq!(
            relevant_map_indexes(0, 6, 3, true),
            RelevantIndexes::Range(0, 2)
        );
        assert_eq!(
            relevant_map_indexes(1, 6, 3, true),
            RelevantIndexes::Range(0, 2)
        );
        assert_eq!(
            relevant_map_indexes(2, 6, 3, true),
            RelevantIndexes::Range(2, 4)
        );
        assert_eq!(relevant_map_indexes(0, 0, 3, true), RelevantIndexes::All);
        assert!(RelevantIndexes::All.contains(42));
        assert!(RelevantIndexes::Index(2).contains(2));
        assert!(!RelevantIndexes::Index(2).contains(3));
        assert!(RelevantIndexes::Range(2, 4).contains(2));
        assert!(RelevantIndexes::Range(2, 4).contains(3));
        assert!(!RelevantIndexes::Range(2, 4).contains(4));
    }

    fn xcom(value: &str) -> serde_json::Value {
        serde_json::json!({"__type": "xcomref", "__var": {"task_id": value, "key": "return_value"}})
    }

    #[test]
    fn map_lengths_resolve_xcoms_and_keep_unknowns() {
        let facts = MappedFacts {
            expand_input: Some(serde_json::json!({
                "type": "dict-of-lists",
                "value": {"__type": "dict", "__var": {
                    "a": [1, 2, 3],
                    "b": {"__type": "tuple", "__var": [1, 2]},
                    "c": xcom("source"),
                    "d": {"__type": "dict", "__var": {"x": 1, "y": 2, "z": 3}},
                }}
            })),
            group_inputs: vec![serde_json::json!({
                "type": "list-of-dicts", "value": [{"n": 1}, {"n": 2}]
            })],
            in_loop: false,
        };
        // 3 * 2 * len(source) * 3, times the group's 2.
        assert_eq!(
            map_length(&facts, |task, _| (task == "source").then_some(5)),
            Some(180)
        );
        assert_eq!(map_length(&facts, |_, _| None), None);
        let no_groups = MappedFacts {
            group_inputs: Vec::new(),
            ..facts
        };
        assert_eq!(map_length(&no_groups, |_, _| Some(1)), Some(18));
        let empty = MappedFacts {
            expand_input: Some(
                serde_json::json!({"type": "dict-of-lists", "value": {"__type": "dict", "__var": {}}}),
            ),
            ..MappedFacts::default()
        };
        assert_eq!(map_length(&empty, |_, _| None), Some(0));
    }
}
