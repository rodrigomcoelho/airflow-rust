//! Effective task settings from a serialized Dag (`serialized_dag.data`).
//!
//! `OperatorSerialization.populate_operator` folds `client_defaults.tasks`, the mapped
//! `partial_kwargs`, and the outer payload before `TaskInstance` creation and scheduling read
//! them. This module owns that fold once for every writer/reader of an instance's settings, plus
//! the effective priority-weight graph and retry deadline calculation.

use std::collections::{HashMap, VecDeque};

use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value};

use crate::dag_version_diff::partial_task_field;
use crate::executor_config::{self, UnsupportedExecutorConfig};

pub const DEFAULT_POOL: &str = "default_pool";
pub const DEFAULT_QUEUE: &str = "default";
pub const DEFAULT_TRIGGER_RULE: &str = "all_success";
pub const DEFAULT_RETRY_DELAY_SECONDS: f64 = 300.0;
pub const DEFAULT_MAX_TASK_RETRY_DELAY: f64 = 86_400.0;

/// `db_safe_priority`: the `task_instance.priority_weight` column is a Postgres `INTEGER`.
pub const DB_SAFE_MINIMUM: i64 = i32::MIN as i64;
pub const DB_SAFE_MAXIMUM: i64 = i32::MAX as i64;

pub(crate) fn db_safe_priority(total: i128) -> i64 {
    total.clamp(i128::from(DB_SAFE_MINIMUM), i128::from(DB_SAFE_MAXIMUM)) as i64
}

/// Encoded partial/default values (`{"__type": …, "__var": …}`) carry the value in `__var`.
fn unwrap_encoded(value: &Value) -> Value {
    value.get("__var").cloned().unwrap_or_else(|| value.clone())
}

/// `_upgrade_encoded_operator`: legacy field names map onto the v3 names, legacy wins.
fn rename_legacy_fields(fields: &mut Map<String, Value>) {
    for (old, new) in [
        ("task_display_name", "_task_display_name"),
        ("_downstream_task_ids", "downstream_task_ids"),
        ("_task_type", "task_type"),
        ("_outlets", "outlets"),
        ("_inlets", "inlets"),
    ] {
        if let Some(value) = fields.remove(old) {
            fields.insert(new.to_string(), value);
        }
    }
}

/// `OperatorSerialization._apply_defaults_to_encoded_op` and the mapped `partial_kwargs` fold.
///
/// Explicit task fields win over `client_defaults.tasks`; for a mapped task the stored partial
/// kwargs win and missing keys fall back to `client_defaults.tasks` before the outer payload.
pub fn effective_task(serialized: &Value, client_defaults: Option<&Value>) -> Value {
    let defaults = client_defaults
        .and_then(|defaults| defaults.get("tasks"))
        .and_then(Value::as_object);
    let mut merged = serialized.clone();
    let Some(fields) = merged.as_object_mut() else {
        return merged;
    };
    if let Some(defaults) = defaults {
        for (key, value) in defaults {
            fields
                .entry(key.clone())
                .or_insert_with(|| unwrap_encoded(value));
        }
    }
    rename_legacy_fields(fields);
    let is_mapped = fields
        .get("_is_mapped")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !is_mapped {
        return merged;
    }

    let mut partial = fields
        .get("partial_kwargs")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(defaults) = defaults {
        for (key, value) in defaults {
            partial
                .entry(key.clone())
                .or_insert_with(|| unwrap_encoded(value));
        }
    }
    let outer: Vec<(String, Value)> = fields
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    for (key, value) in outer {
        if partial_task_field(&key) {
            partial.entry(key).or_insert_with(|| unwrap_encoded(&value));
        }
    }
    let lifted: Vec<(String, Value)> = partial
        .iter()
        .filter(|(key, _)| key.as_str() == "task_display_name" || partial_task_field(key))
        .map(|(key, value)| (key.clone(), unwrap_encoded(value)))
        .collect();
    for (key, value) in lifted {
        fields.insert(key, value);
    }
    merged
}

fn raw_i64(value: &Value) -> Option<i64> {
    let Value::Number(number) = value else {
        return None;
    };
    if let Some(integer) = number.as_i64() {
        return Some(integer);
    }
    if let Some(integer) = number.as_u64() {
        return i64::try_from(integer).ok();
    }
    let float = number.as_f64()?;
    if !float.is_finite() {
        return None;
    }
    Some(float.round_ties_even() as i64)
}

/// A number field (`retries`, `pool_slots`, `priority_weight`): Python integers, plus JSON floats
/// (legacy/hand-written rows, which Postgres coerces into the integer column).
pub(crate) fn number_field(task: &Value, key: &str) -> Option<i64> {
    task.get(key).and_then(raw_i64)
}

/// A seconds field: a plain number or an encoded `timedelta` envelope.
fn seconds_field(task: &Value, key: &str) -> Option<f64> {
    let value = task.get(key)?;
    let value = unwrap_encoded(value);
    match value {
        Value::Number(number) => number.as_f64(),
        _ => None,
    }
}

fn date_field(value: &Value) -> Option<DateTime<Utc>> {
    let value = unwrap_encoded(value);
    let seconds = match value {
        Value::Number(number) => number.as_f64()?,
        _ => return None,
    };
    let micros = executor_config::seconds_to_micros(seconds)?;
    let micros = i64::try_from(micros).ok()?;
    DateTime::from_timestamp_micros(micros)
}

fn string_field(task: &Value, key: &str, default: &str) -> String {
    task.get(key)
        .and_then(Value::as_str)
        .unwrap_or(default)
        .to_string()
}

fn bool_field(task: &Value, key: &str, default: bool) -> bool {
    task.get(key).and_then(Value::as_bool).unwrap_or(default)
}

/// Effective string field with its reference default.
pub fn task_string(task: &Value, key: &str, default: &str) -> String {
    string_field(task, key, default)
}

/// Effective boolean field with its reference default.
pub fn task_bool(task: &Value, key: &str, default: bool) -> bool {
    bool_field(task, key, default)
}

/// Effective `retry_delay` in seconds.
pub fn task_retry_delay(task: &Value) -> f64 {
    seconds_field(task, "retry_delay").unwrap_or(DEFAULT_RETRY_DELAY_SECONDS)
}

/// Effective `retry_exponential_backoff` (including the legacy boolean encoding).
pub fn task_retry_backoff(task: &Value) -> f64 {
    retry_backoff_field(task)
}

/// Effective `max_retry_delay` in seconds, when set.
pub fn task_max_retry_delay(task: &Value) -> Option<f64> {
    seconds_field(task, "max_retry_delay")
}

fn retry_backoff_field(task: &Value) -> f64 {
    match task.get("retry_exponential_backoff") {
        Some(Value::Bool(true)) => 2.0,
        Some(Value::Bool(false)) => 0.0,
        Some(value) => unwrap_encoded(value).as_f64().unwrap_or(0.0),
        None => 0.0,
    }
}

#[derive(Debug, Clone)]
pub struct TaskInstanceSettings {
    pub task_id: String,
    pub start_date: Option<DateTime<Utc>>,
    pub end_date: Option<DateTime<Utc>>,
    pub max_tries: i64,
    pub pool: String,
    pub pool_slots: i64,
    pub queue: String,
    pub priority_weight: i64,
    pub executor: Option<String>,
    pub executor_config: Option<Vec<u8>>,
    pub operator: String,
    pub custom_operator_name: Option<String>,
    pub is_stub: bool,
    pub task_display_name: String,
    pub trigger_rule: String,
    pub depends_on_past: bool,
    pub wait_for_downstream: bool,
    pub retry_delay: f64,
    pub retry_exponential_backoff: f64,
    pub max_retry_delay: Option<f64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WeightRule {
    Absolute,
    Downstream,
    Upstream,
}

fn weight_rule(dag_id: &str, task_id: &str, task: &Value) -> WeightRule {
    match task.get("weight_rule") {
        None => WeightRule::Downstream,
        Some(Value::Null) => WeightRule::Absolute,
        Some(Value::String(rule)) if rule == "absolute" => WeightRule::Absolute,
        Some(Value::String(rule)) if rule == "downstream" => WeightRule::Downstream,
        Some(Value::String(rule)) if rule == "upstream" => WeightRule::Upstream,
        Some(value) => {
            eprintln!(
                "airflow: dag {dag_id} task {task_id}: custom priority weight rule {} is not supported natively; using downstream",
                value.as_str().unwrap_or("of non-string type")
            );
            WeightRule::Downstream
        }
    }
}

fn encoded_dict(value: &Value) -> Option<&Map<String, Value>> {
    if let Some(kind) = value.get("__type") {
        if kind.as_str() != Some("dict") {
            return None;
        }
        return value.get("__var").and_then(Value::as_object);
    }
    value.as_object()
}

fn plain_expand_sequence(value: &Value) -> Option<&Vec<Value>> {
    match value {
        Value::Array(items) => Some(items),
        Value::Object(map) => match map.get("__type").and_then(Value::as_str) {
            Some("list" | "tuple" | "set") => map.get("__var").and_then(Value::as_array),
            _ => None,
        },
        _ => None,
    }
}

/// `TaskInstance.get_parse_time_mapped_ti_count`: number of mapped slots when every expanded
/// argument is a literal, `None` when an upstream XCom is needed, and `None` for an unmapped task.
pub fn literal_mapped_count(task: &Value) -> Option<usize> {
    let mapped =
        bool_field(task, "_is_mapped", false) || bool_field(task, "_needs_expansion", false);
    if !mapped {
        return None;
    }
    let attr = task
        .get("_expand_input_attr")
        .and_then(Value::as_str)
        .unwrap_or("op_kwargs_expand_input");
    let input = task
        .get(attr)
        .or_else(|| task.get("op_kwargs_expand_input"))
        .or_else(|| task.get("expand_input"))?;
    let kind = input.get("type").and_then(Value::as_str)?;
    let value = input.get("value")?;
    match kind {
        "dict-of-lists" => {
            let map = encoded_dict(value)?;
            if map.is_empty() {
                return Some(0);
            }
            let mut count = 1_usize;
            for item in map.values() {
                let items = plain_expand_sequence(item)?;
                count = count.checked_mul(items.len())?;
            }
            Some(count)
        }
        "list-of-dicts" => plain_expand_sequence(value).map(Vec::len),
        _ => None,
    }
}

fn downstream_ids(task: &Value) -> Vec<String> {
    task.get("downstream_task_ids")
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

/// Effective tasks of one Dag version, in `dag.task_dict` order, with the priority-weight graph
/// precomputed once (bit-set transitive closures over one adjacency build).
pub struct DagTasks {
    dag_id: String,
    catchup: bool,
    dag_start: Option<DateTime<Utc>>,
    dag_end: Option<DateTime<Utc>>,
    tasks: Vec<(String, Value)>,
    by_id: HashMap<String, usize>,
    weights: Vec<i64>,
    depends_on_past: bool,
}

impl DagTasks {
    pub fn from_data(data: &Value) -> Self {
        let dag = data.get("dag").unwrap_or(&Value::Null);
        let defaults = data.get("client_defaults");
        let dag_id = dag
            .get("dag_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let catchup = dag.get("catchup").and_then(Value::as_bool).unwrap_or(false);
        let dag_start = dag.get("start_date").and_then(date_field);
        let dag_end = dag.get("end_date").and_then(date_field);
        let mut tasks = Vec::new();
        let mut by_id = HashMap::new();
        if let Some(items) = dag.get("tasks").and_then(Value::as_array) {
            for item in items {
                let Some(raw) = item.get("__var") else {
                    continue;
                };
                let Some(task_id) = raw.get("task_id").and_then(Value::as_str) else {
                    continue;
                };
                let effective = effective_task(raw, defaults);
                let index = tasks.len();
                by_id.insert(task_id.to_string(), index);
                tasks.push((task_id.to_string(), effective));
            }
        }
        let depends_on_past = tasks
            .iter()
            .any(|(_, task)| bool_field(task, "depends_on_past", false));
        let weights = compute_weights(&dag_id, &tasks, &by_id);
        Self {
            dag_id,
            catchup,
            dag_start,
            dag_end,
            tasks,
            by_id,
            weights,
            depends_on_past,
        }
    }

    pub fn dag_id(&self) -> &str {
        &self.dag_id
    }

    pub fn catchup(&self) -> bool {
        self.catchup
    }

    /// Whether any effective task has `depends_on_past` (only then does the scheduler look up
    /// the previous run).
    pub fn has_depends_on_past(&self) -> bool {
        self.depends_on_past
    }

    pub fn tasks(&self) -> &[(String, Value)] {
        &self.tasks
    }

    pub fn effective(&self, task_id: &str) -> Option<&Value> {
        self.by_id
            .get(task_id)
            .and_then(|index| self.tasks.get(*index))
            .map(|(_, task)| task)
    }

    pub fn priority_weight(&self, task_id: &str) -> Option<i64> {
        self.by_id
            .get(task_id)
            .and_then(|index| self.weights.get(*index).copied())
    }

    pub fn settings(
        &self,
        task_id: &str,
    ) -> Option<Result<TaskInstanceSettings, UnsupportedExecutorConfig>> {
        let index = *self.by_id.get(task_id)?;
        let task = &self.tasks[index].1;
        Some(self.build_settings(task_id, task, self.weights[index]))
    }

    /// Effective `(start_date, end_date)` including the Dag fallback.
    pub fn date_range(&self, task_id: &str) -> Option<DateRange> {
        let task = self.effective(task_id)?;
        Some((
            task.get("start_date")
                .and_then(date_field)
                .or(self.dag_start),
            task.get("end_date").and_then(date_field).or(self.dag_end),
        ))
    }

    fn build_settings(
        &self,
        task_id: &str,
        task: &Value,
        priority_weight: i64,
    ) -> Result<TaskInstanceSettings, UnsupportedExecutorConfig> {
        let mapped = bool_field(task, "_is_mapped", false);
        let display_key = if mapped {
            "task_display_name"
        } else {
            "_task_display_name"
        };
        let task_display_name = task
            .get(display_key)
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or(task_id)
            .to_string();
        let operator = string_field(task, "task_type", "BaseOperator");
        let custom_operator_name = task
            .get("_operator_name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or(&operator)
            .to_string();
        let executor_config = executor_config::encode(task.get("executor_config"), task_id)?;
        Ok(TaskInstanceSettings {
            task_id: task_id.to_string(),
            start_date: self.date_range(task_id).and_then(|range| range.0),
            end_date: self.date_range(task_id).and_then(|range| range.1),
            max_tries: number_field(task, "retries").unwrap_or(0),
            pool: string_field(task, "pool", DEFAULT_POOL),
            pool_slots: number_field(task, "pool_slots").unwrap_or(1),
            queue: string_field(task, "queue", DEFAULT_QUEUE),
            priority_weight,
            executor: task
                .get("executor")
                .and_then(Value::as_str)
                .map(str::to_string),
            executor_config,
            operator,
            custom_operator_name: Some(custom_operator_name),
            is_stub: matches!(task.get("is_stub"), Some(Value::Bool(true))),
            task_display_name,
            trigger_rule: string_field(task, "trigger_rule", DEFAULT_TRIGGER_RULE),
            depends_on_past: bool_field(task, "depends_on_past", false),
            wait_for_downstream: bool_field(task, "wait_for_downstream", false),
            retry_delay: task_retry_delay(task),
            retry_exponential_backoff: retry_backoff_field(task),
            max_retry_delay: task_max_retry_delay(task),
        })
    }

    /// First task whose `executor_config` cannot be pickled natively, if any.
    pub fn unsupported_executor_config(&self) -> Option<UnsupportedExecutorConfig> {
        self.tasks.iter().find_map(|(task_id, task)| {
            executor_config::encode(task.get("executor_config"), task_id).err()
        })
    }
}

/// First task in a serialized Dag root whose `executor_config` cannot be pickled natively. Does
/// not build the weight graph; returns `None` immediately when no task carries a config.
pub fn unsupported_executor_config(data: &Value) -> Option<UnsupportedExecutorConfig> {
    let dag = data.get("dag")?;
    let has_default = data
        .get("client_defaults")
        .and_then(|defaults| defaults.get("tasks"))
        .and_then(Value::as_object)
        .is_some_and(|tasks| tasks.contains_key("executor_config"));
    let items = dag.get("tasks").and_then(Value::as_array)?;
    let any_config = has_default
        || items.iter().any(|item| {
            item.get("__var").is_some_and(|task| {
                task.get("executor_config").is_some()
                    || task
                        .get("partial_kwargs")
                        .and_then(Value::as_object)
                        .is_some_and(|partial| partial.contains_key("executor_config"))
            })
        });
    if !any_config {
        return None;
    }
    let defaults = data.get("client_defaults");
    items
        .iter()
        .filter_map(|item| item.get("__var"))
        .filter_map(|raw| {
            let task_id = raw.get("task_id").and_then(Value::as_str)?;
            let effective = effective_task(raw, defaults);
            executor_config::encode(effective.get("executor_config"), task_id).err()
        })
        .next()
}

fn bitset_words(count: usize) -> usize {
    count.div_ceil(64).max(1)
}

fn set_bit(bits: &mut [u64], index: usize) {
    bits[index / 64] |= 1_u64 << (index % 64);
}

fn has_bit(bits: &[u64], index: usize) -> bool {
    bits[index / 64] & (1_u64 << (index % 64)) != 0
}

type DateRange = (Option<DateTime<Utc>>, Option<DateTime<Utc>>);
type Closures = (Vec<Vec<u64>>, Vec<Vec<u64>>);

fn transitive_closures(
    count: usize,
    children: &[Vec<usize>],
    parents: &[Vec<usize>],
) -> Option<Closures> {
    let words = bitset_words(count);
    let mut indegree: Vec<usize> = parents.iter().map(Vec::len).collect();
    let mut queue: VecDeque<usize> = (0..count).filter(|idx| indegree[*idx] == 0).collect();
    let mut order = Vec::with_capacity(count);
    while let Some(node) = queue.pop_front() {
        order.push(node);
        for &child in &children[node] {
            indegree[child] -= 1;
            if indegree[child] == 0 {
                queue.push_back(child);
            }
        }
    }
    if order.len() != count {
        return None;
    }
    let mut descendants = vec![vec![0_u64; words]; count];
    for &node in order.iter().rev() {
        for &child in &children[node] {
            let child_bits = descendants[child].clone();
            for (slot, bits) in descendants[node].iter_mut().zip(child_bits) {
                *slot |= bits;
            }
            set_bit(&mut descendants[node], child);
        }
    }
    let mut ancestors = vec![vec![0_u64; words]; count];
    for &node in &order {
        for &parent in &parents[node] {
            let parent_bits = ancestors[parent].clone();
            for (slot, bits) in ancestors[node].iter_mut().zip(parent_bits) {
                *slot |= bits;
            }
            set_bit(&mut ancestors[node], parent);
        }
    }
    Some((descendants, ancestors))
}

fn fallback_closure(start: usize, adjacency: &[Vec<usize>], visited: &mut [bool]) -> Vec<usize> {
    let mut out = Vec::new();
    let mut stack = adjacency[start].clone();
    while let Some(node) = stack.pop() {
        if visited[node] {
            continue;
        }
        visited[node] = true;
        out.push(node);
        stack.extend(adjacency[node].iter().copied());
    }
    out
}

fn compute_weights(
    dag_id: &str,
    tasks: &[(String, Value)],
    by_id: &HashMap<String, usize>,
) -> Vec<i64> {
    let count = tasks.len();
    let mut children = vec![Vec::new(); count];
    let mut parents = vec![Vec::new(); count];
    for (index, (_, task)) in tasks.iter().enumerate() {
        for child in downstream_ids(task) {
            let Some(&child_index) = by_id.get(&child) else {
                continue;
            };
            if !children[index].contains(&child_index) {
                children[index].push(child_index);
                parents[child_index].push(index);
            }
        }
    }
    let own: Vec<i64> = tasks
        .iter()
        .map(|(_, task)| {
            db_safe_priority(i128::from(
                number_field(task, "priority_weight").unwrap_or(1),
            ))
        })
        .collect();
    let rules: Vec<WeightRule> = tasks
        .iter()
        .map(|(task_id, task)| weight_rule(dag_id, task_id, task))
        .collect();
    let closures = transitive_closures(count, &children, &parents);
    let mut weights = vec![0_i64; count];
    for index in 0..count {
        let sum_relatives = |members: Vec<usize>| -> i128 {
            members
                .into_iter()
                .map(|relative| i128::from(own[relative]))
                .sum()
        };
        let total: i128 = match rules[index] {
            WeightRule::Absolute => i128::from(own[index]),
            rule => {
                let relatives: Vec<usize> = if let Some((descendants, ancestors)) = &closures {
                    let bits = if rule == WeightRule::Upstream {
                        &ancestors[index]
                    } else {
                        &descendants[index]
                    };
                    (0..count).filter(|member| has_bit(bits, *member)).collect()
                } else {
                    let adjacency = if rule == WeightRule::Upstream {
                        &parents
                    } else {
                        &children
                    };
                    let mut visited = vec![false; count];
                    fallback_closure(index, adjacency, &mut visited)
                };
                i128::from(own[index]) + sum_relatives(relatives)
            }
        };
        weights[index] = db_safe_priority(total);
    }
    weights
}

/// `TaskInstance._compute_retry_deadline` (`models/taskinstance.py:2119-2181`).
#[allow(clippy::too_many_arguments)]
pub fn retry_deadline(
    dag_id: &str,
    task_id: &str,
    logical_date: Option<DateTime<Utc>>,
    failed_try_number: i32,
    failed_end_date: Option<DateTime<Utc>>,
    retry_delay: f64,
    exponential_backoff: f64,
    max_retry_delay: Option<f64>,
    retry_delay_override: Option<f64>,
    max_task_retry_delay: f64,
) -> DateTime<Utc> {
    let base = failed_end_date.unwrap_or_else(Utc::now);
    if let Some(seconds) = retry_delay_override {
        let micros = executor_config::seconds_to_micros(seconds).unwrap_or(0);
        return add_micros(base, micros);
    }
    let mut delay_micros = executor_config::seconds_to_micros(retry_delay)
        .unwrap_or((DEFAULT_RETRY_DELAY_SECONDS * 1_000_000.0) as i128);
    let multiplier = if exponential_backoff != 0.0 {
        exponential_backoff
    } else {
        1.0
    };
    if multiplier != 1.0 && multiplier > 0.0 {
        let min_backoff = if retry_delay > 0.0 {
            let exponent = failed_try_number - 1;
            let value = retry_delay * multiplier.powi(exponent);
            if !value.is_finite() {
                max_task_retry_delay.ceil() as i128
            } else {
                (value.ceil() as i128).max(1)
            }
        } else {
            1
        };
        let max_delay = max_task_retry_delay.max(0.0).ceil() as i128;
        let delay_seconds = if min_backoff >= max_delay {
            max_delay
        } else {
            let logical = match logical_date {
                Some(date) => python_datetime_str(date),
                None => "None".to_string(),
            };
            let payload = format!("{dag_id}#{task_id}#{logical}#{failed_try_number}");
            use sha1::{Digest, Sha1};
            let digest = Sha1::digest(payload.as_bytes());
            let mut rem: u128 = 0;
            let modulus = min_backoff as u128;
            for byte in digest {
                rem = (rem * 256 + u128::from(byte)) % modulus;
            }
            (min_backoff + rem as i128).min(max_delay)
        };
        delay_micros = delay_seconds * 1_000_000;
        if let Some(cap) = max_retry_delay.filter(|value| *value != 0.0)
            && let Some(cap_micros) = executor_config::seconds_to_micros(cap)
        {
            delay_micros = delay_micros.min(cap_micros);
        }
    }
    add_micros(base, delay_micros)
}

fn add_micros(base: DateTime<Utc>, micros: i128) -> DateTime<Utc> {
    let micros = i64::try_from(micros).unwrap_or(if micros < 0 { i64::MIN } else { i64::MAX });
    base.checked_add_signed(Duration::microseconds(micros))
        .unwrap_or(if micros < 0 {
            DateTime::<Utc>::MIN_UTC
        } else {
            DateTime::<Utc>::MAX_UTC
        })
}

/// Python `str(pendulum.DateTime)` used in the exponential-backoff hash input.
fn python_datetime_str(date: DateTime<Utc>) -> String {
    let base = date.format("%Y-%m-%d %H:%M:%S").to_string();
    let micros = date.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!("{base}.{micros:06}+00:00")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn settings_fold_client_defaults_and_mapped_partial_kwargs() {
        let data = json!({
            "__version": 3,
            "client_defaults": {"tasks": {
                "queue": "cfg_queue", "retries": 3, "weight_rule": "upstream",
                "retry_delay": 77.0, "retry_exponential_backoff": 2.0
            }},
            "dag": {
                "dag_id": "d", "start_date": 1767225600.0,
                "tasks": [
                    {"__type": "operator", "__var": {"task_id": "plain", "task_type": "EmptyOperator"}},
                    {"__type": "operator", "__var": {
                        "task_id": "mapped", "task_type": "_PythonDecoratedOperator",
                        "_operator_name": "@task", "_is_mapped": true,
                        "is_stub": true, "pool": "outer_pool",
                        "partial_kwargs": {
                            "retries": 2, "pool": "mapped_pool", "pool_slots": 3,
                            "queue": "mapped_queue", "priority_weight": 7,
                            "weight_rule": "downstream", "executor": "CustomExecutor",
                            "executor_config": {"__type": "dict", "__var": {"k": "v"}},
                            "task_display_name": "Mapped Pretty",
                            "retry_delay": {"__type": "timedelta", "__var": 60.0}
                        }
                    }}
                ]
            }
        });
        let tasks = DagTasks::from_data(&data);
        let plain = tasks.settings("plain").unwrap().unwrap();
        assert_eq!(plain.max_tries, 3);
        assert_eq!(plain.queue, "cfg_queue");
        assert_eq!(plain.retry_delay, 77.0);
        assert_eq!(plain.retry_exponential_backoff, 2.0);
        assert_eq!(plain.custom_operator_name.as_deref(), Some("EmptyOperator"));
        assert_eq!(plain.task_display_name, "plain");
        assert!(!plain.is_stub);

        let mapped = tasks.settings("mapped").unwrap().unwrap();
        assert_eq!(mapped.max_tries, 2);
        assert_eq!(mapped.pool, "mapped_pool");
        assert_eq!(mapped.pool_slots, 3);
        assert_eq!(mapped.queue, "mapped_queue");
        assert_eq!(mapped.priority_weight, 7);
        assert_eq!(mapped.executor.as_deref(), Some("CustomExecutor"));
        assert_eq!(mapped.operator, "_PythonDecoratedOperator");
        assert_eq!(mapped.custom_operator_name.as_deref(), Some("@task"));
        assert!(mapped.is_stub);
        assert_eq!(mapped.task_display_name, "Mapped Pretty");
        assert_eq!(mapped.retry_delay, 60.0);
        assert_eq!(
            executor_config::str_from_pickle(mapped.executor_config.as_deref()),
            "{'k': 'v'}"
        );
    }

    #[test]
    fn literal_mapped_count_handles_literals_xcoms_and_plain_tasks() {
        let literal = json!({
            "_is_mapped": true,
            "_expand_input_attr": "expand_input",
            "expand_input": {"type": "dict-of-lists", "value": {
                "__type": "dict", "__var": {"op_args": [[1], [2]]}
            }}
        });
        assert_eq!(literal_mapped_count(&literal), Some(2));
        let list_of_dicts = json!({
            "_is_mapped": true,
            "op_kwargs_expand_input": {"type": "list-of-dicts", "value": [
                {"x": 1}, {"x": 2}, {"x": 3}
            ]}
        });
        assert_eq!(literal_mapped_count(&list_of_dicts), Some(3));
        let xcom = json!({
            "_is_mapped": true,
            "_expand_input_attr": "op_kwargs_expand_input",
            "op_kwargs_expand_input": {"type": "dict-of-lists", "value": {
                "__type": "dict", "__var": {"x": {"__type": "xcomref", "__var": {}}}
            }}
        });
        assert_eq!(literal_mapped_count(&xcom), None);
        assert_eq!(literal_mapped_count(&json!({"task_id": "plain"})), None);
    }

    #[test]
    fn priority_weight_clamps_to_the_integer_column_range() {
        let data = json!({
            "__version": 3,
            "dag": {"dag_id": "d", "start_date": 1767225600.0, "tasks": [
                {"__type": "operator", "__var": {
                    "task_id": "big", "task_type": "EmptyOperator",
                    "priority_weight": 2_000_000_000, "weight_rule": "downstream",
                    "downstream_task_ids": ["second"]
                }},
                {"__type": "operator", "__var": {
                    "task_id": "second", "task_type": "EmptyOperator",
                    "priority_weight": 2_000_000_000
                }},
                {"__type": "operator", "__var": {
                    "task_id": "huge", "task_type": "EmptyOperator",
                    "priority_weight": 9_000_000_000_i64
                }}
            ]}
        });
        let tasks = DagTasks::from_data(&data);
        assert_eq!(tasks.priority_weight("big"), Some(DB_SAFE_MAXIMUM));
        assert_eq!(tasks.priority_weight("huge"), Some(DB_SAFE_MAXIMUM));
    }

    #[test]
    fn priority_weight_sums_effective_relatives() {
        let data = json!({
            "__version": 3,
            "client_defaults": {"tasks": {"priority_weight": 2}},
            "dag": {"dag_id": "d", "start_date": 1767225600.0, "tasks": [
                {"__type": "operator", "__var": {
                    "task_id": "a", "task_type": "EmptyOperator",
                    "downstream_task_ids": ["b", "c"], "weight_rule": "downstream"
                }},
                {"__type": "operator", "__var": {
                    "task_id": "b", "task_type": "EmptyOperator",
                    "downstream_task_ids": ["d"], "priority_weight": 5
                }},
                {"__type": "operator", "__var": {
                    "task_id": "c", "task_type": "EmptyOperator",
                    "downstream_task_ids": ["d"]
                }},
                {"__type": "operator", "__var": {
                    "task_id": "d", "task_type": "EmptyOperator", "weight_rule": "upstream"
                }}
            ]}
        });
        let tasks = DagTasks::from_data(&data);
        assert_eq!(tasks.priority_weight("a"), Some(2 + 5 + 2 + 2));
        assert_eq!(tasks.priority_weight("b"), Some(5 + 2));
        assert_eq!(tasks.priority_weight("c"), Some(2 + 2));
        assert_eq!(tasks.priority_weight("d"), Some(2 + 2 + 5 + 2));
    }

    #[test]
    fn weight_rule_null_is_absolute_and_floats_are_coerced() {
        let data = json!({
            "__version": 3,
            "dag": {"dag_id": "d", "start_date": 1767225600.0, "tasks": [
                {"__type": "operator", "__var": {
                    "task_id": "a", "task_type": "EmptyOperator",
                    "weight_rule": null, "priority_weight": 5.0, "retries": 2.0,
                    "downstream_task_ids": ["b"]
                }},
                {"__type": "operator", "__var": {
                    "task_id": "b", "task_type": "EmptyOperator"
                }}
            ]}
        });
        let tasks = DagTasks::from_data(&data);
        assert_eq!(tasks.priority_weight("a"), Some(5));
        let a = tasks.settings("a").unwrap().unwrap();
        assert_eq!(a.max_tries, 2);
    }

    #[test]
    fn retry_deadline_matches_reference_vectors() {
        use chrono::TimeZone;
        let base = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let logical = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        // No backoff: end + retry_delay.
        assert_eq!(
            retry_deadline(
                "d",
                "t",
                Some(logical),
                1,
                Some(base),
                300.0,
                0.0,
                None,
                None,
                86_400.0
            ),
            base + Duration::seconds(300)
        );
        // Override wins.
        assert_eq!(
            retry_deadline(
                "d",
                "t",
                Some(logical),
                1,
                Some(base),
                300.0,
                2.0,
                None,
                Some(5.0),
                86_400.0
            ),
            base + Duration::seconds(5)
        );
        // max_retry_delay caps the backoff.
        let capped = retry_deadline(
            "d",
            "t",
            Some(logical),
            1,
            Some(base),
            100.0,
            5.0,
            Some(120.0),
            None,
            86_400.0,
        );
        assert_eq!(capped, base + Duration::seconds(120));
        // Huge exponent saturates at max_task_retry_delay.
        assert_eq!(
            retry_deadline(
                "d",
                "t",
                Some(logical),
                100,
                Some(base),
                300.0,
                5.0,
                None,
                None,
                86_400.0
            ),
            base + Duration::seconds(86_400)
        );
    }

    #[test]
    fn python_datetime_str_matches_pendulum() {
        use chrono::TimeZone;
        let whole = Utc.with_ymd_and_hms(2026, 11, 19, 0, 0, 0).unwrap();
        assert_eq!(python_datetime_str(whole), "2026-11-19 00:00:00+00:00");
        let with_micros = whole + Duration::microseconds(123_456);
        assert_eq!(
            python_datetime_str(with_micros),
            "2026-11-19 00:00:00.123456+00:00"
        );
    }
}
