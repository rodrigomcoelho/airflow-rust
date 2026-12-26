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

/// One enclosing mapped task group: its id and its serialized expand input.
#[derive(Debug, Clone, PartialEq)]
pub struct MappedGroup {
    pub group_id: String,
    pub input: Value,
}

/// One task's place in the mapping tree: the enclosing mapped task groups (innermost first) and
/// whether a loop encloses it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MappedContext {
    pub groups: Vec<MappedGroup>,
    pub in_loop: bool,
}

impl MappedContext {
    pub fn group_inputs(&self) -> impl Iterator<Item = &Value> {
        self.groups.iter().map(|group| &group.input)
    }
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
    mapped: HashMap<String, MappedContext>,
    has_loop: bool,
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
        let mut mapped = HashMap::new();
        let mut has_loop = false;
        if let Some(group) = dag.get("task_group") {
            collect_mapped_contexts(group, &mut Vec::new(), false, &mut mapped, &mut has_loop);
        }
        Self {
            dag_id,
            catchup,
            dag_start,
            dag_end,
            tasks,
            by_id,
            weights,
            depends_on_past,
            mapped,
            has_loop,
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

    /// The mapped task groups enclosing a task and whether a loop does.
    pub fn mapped_context(&self, task_id: &str) -> &MappedContext {
        static EMPTY: MappedContext = MappedContext {
            groups: Vec::new(),
            in_loop: false,
        };
        self.mapped.get(task_id).unwrap_or(&EMPTY)
    }

    /// `task.get_needs_expansion()`: a mapped operator or a task in a mapped task group.
    pub fn needs_expansion(&self, task_id: &str) -> bool {
        let Some(task) = self.effective(task_id) else {
            return false;
        };
        needs_expansion(task) || !self.mapped_context(task_id).groups.is_empty()
    }

    /// `task.get_parse_time_mapped_ti_count()` (`serialization/definitions/mappedoperator.py:474`):
    /// the count when every expansion input is a literal, else `None`. `None` also covers a task
    /// that is not mapped at all, like `_get_literal_expansion_count` (`models/dagrun.py:2115`).
    pub fn literal_expansion_count(&self, task_id: &str) -> Option<usize> {
        let task = self.effective(task_id)?;
        let context = self.mapped_context(task_id);
        let mut mapped = !context.groups.is_empty();
        let mut count = 1usize;
        if is_mapped_task(task) {
            mapped = true;
            let (kind, value) = expand_input(task)?;
            count = parse_time_count_parts(kind, value)?;
        }
        for input in context.group_inputs() {
            count = count.checked_mul(parse_time_count(input)?)?;
        }
        mapped.then_some(count)
    }

    /// Whether the Dag has anything that creates regions: a mapped task or a loop.
    pub fn has_dynamic_nodes(&self) -> bool {
        self.has_loop
            || self
                .mapped
                .values()
                .any(|context| !context.groups.is_empty())
            || self.tasks.iter().any(|(_, task)| is_mapped_task(task))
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

/// `SerializedMappedOperator._get_specified_expand_input` (`mappedoperator.py:437`) / a mapped
/// group's `expand_input`: the `(type, value)` of the serialized expand input.
pub fn expand_input(task: &Value) -> Option<(&str, &Value)> {
    let attr = task
        .get("_expand_input_attr")
        .and_then(Value::as_str)
        .unwrap_or("op_kwargs_expand_input");
    let input = task
        .get(attr)
        .or_else(|| task.get("op_kwargs_expand_input"))
        .or_else(|| task.get("expand_input"))?;
    Some((input.get("type")?.as_str()?, input.get("value")?))
}

/// `is_mapped(task)`: the serialized operator is a `SerializedMappedOperator`.
pub fn is_mapped_task(task: &Value) -> bool {
    task.get("_is_mapped").and_then(Value::as_bool) == Some(true)
}

/// `task.get_needs_expansion()` from the serialized flags: a mapped operator, or a task of a
/// mapped task group (which sets `_needs_expansion` on its members).
pub fn needs_expansion(task: &Value) -> bool {
    let flag = |key: &str| task.get(key).and_then(Value::as_bool) == Some(true);
    flag("_is_mapped") || flag("_needs_expansion")
}

/// `SchedulerExpandInput.get_parse_time_mapped_ti_count()` (`models/expandinput.py:112,188`).
fn parse_time_count(input: &Value) -> Option<usize> {
    parse_time_count_parts(input.get("type")?.as_str()?, input.get("value")?)
}

fn parse_time_count_parts(kind: &str, value: &Value) -> Option<usize> {
    match kind {
        "dict-of-lists" => {
            let map = encoded_dict(value)?;
            if map.is_empty() {
                return Some(0);
            }
            map.values().try_fold(1usize, |count, item| {
                count.checked_mul(parse_time_value_len(item)?)
            })
        }
        "list-of-dicts" => match plain_encoded(value)? {
            Value::Array(items) => Some(items.len()),
            _ => None,
        },
        _ => None,
    }
}

/// `len(v)` for a value known at parse time; an XComArg or a mapped argument is not.
fn parse_time_value_len(value: &Value) -> Option<usize> {
    match plain_encoded(value)? {
        Value::Array(items) => Some(items.len()),
        Value::Object(map) => Some(map.len()),
        Value::String(text) => Some(text.chars().count()),
        _ => None,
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

/// The plain value behind an envelope; a `xcomref` or `mapped_argument` envelope has no
/// parse-time value (it is resolved when the task runs).
fn plain_encoded(value: &Value) -> Option<&Value> {
    static NULL: Value = Value::Null;
    match value {
        Value::Object(map) => match map.get("__type").and_then(Value::as_str) {
            Some("xcomref" | "mapped_argument") => None,
            Some("dict" | "list" | "tuple" | "set" | "str") => {
                Some(map.get("__var").unwrap_or(&NULL))
            }
            Some(_) => None,
            None => Some(value),
        },
        other => Some(other),
    }
}

/// Walk the serialized task-group tree once, recording for each operator the mapped groups that
/// enclose it (innermost first) and whether a loop does.
fn collect_mapped_contexts(
    group: &Value,
    stack: &mut Vec<MappedGroup>,
    in_loop: bool,
    out: &mut HashMap<String, MappedContext>,
    has_loop: &mut bool,
) {
    let in_loop = in_loop || group.get("loop").is_some_and(|value| !value.is_null());
    *has_loop |= in_loop;
    let pushed = group
        .get("expand_input")
        .filter(|value| !value.is_null())
        .map(|input| MappedGroup {
            group_id: group
                .get("_group_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            input: input.clone(),
        });
    if let Some(input) = &pushed {
        stack.push(input.clone());
    }
    if let Some(children) = group.get("children").and_then(Value::as_object) {
        for child in children.values() {
            let (Some(kind), Some(value)) = (child.get(0).and_then(Value::as_str), child.get(1))
            else {
                continue;
            };
            match kind {
                "operator" => {
                    if let Some(task_id) = value.as_str() {
                        out.insert(
                            task_id.to_string(),
                            MappedContext {
                                groups: stack.iter().rev().cloned().collect(),
                                in_loop,
                            },
                        );
                    }
                }
                "taskgroup" => collect_mapped_contexts(value, stack, in_loop, out, has_loop),
                _ => {}
            }
        }
    }
    if pushed.is_some() {
        stack.pop();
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
    fn retry_deadline_exponential_backoff_matches_reference() {
        let logical = "2026-01-01T00:00:00Z".parse().unwrap();
        let end = "2026-01-01T00:10:00Z".parse().unwrap();
        let got = retry_deadline(
            "retry_dag",
            "backoff_task",
            Some(logical),
            2,
            Some(end),
            60.0,
            2.0,
            None,
            None,
            86_400.0,
        );
        assert_eq!(got.to_rfc3339(), "2026-01-01T00:13:30+00:00");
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

    fn mapped_task(task_id: &str, input: Value) -> Value {
        json!({
            "task_id": task_id, "task_type": "_PythonDecoratedOperator", "_is_mapped": true,
            "_expand_input_attr": "op_kwargs_expand_input", "op_kwargs_expand_input": input
        })
    }

    #[test]
    fn literal_expansion_counts_own_and_group_inputs() {
        let data = json!({
            "__version": 3,
            "dag": {
                "dag_id": "d",
                "tasks": [
                    {"__type": "operator", "__var": {"task_id": "plain", "task_type": "EmptyOperator"}},
                    {"__type": "operator", "__var": mapped_task("lit", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"a": [1, 2, 3], "b": ["x", "y"]}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("none", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"a": {"__type": "xcomref", "__var": {}}}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("zero", json!({
                        "type": "dict-of-lists", "value": {"__type": "dict", "__var": {}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("kwargs", json!({
                        "type": "list-of-dicts", "value": [{"x": 1}, {"x": 2}]
                    }))},
                    {"__type": "operator", "__var": mapped_task("dict", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"x": {"__type": "dict", "__var": {"a": 1, "b": 2}}}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("tuple", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"x": {"__type": "tuple", "__var": [1, 2, 3]}}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("set", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"x": {"__type": "set", "__var": [1, 2]}}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("string", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"x": "abcd"}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("mapped_argument", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"x": {"__type": "mapped_argument", "__var": {}}}}
                    }))},
                    {"__type": "operator", "__var": mapped_task("datetime", json!({
                        "type": "dict-of-lists",
                        "value": {"__type": "dict", "__var": {"x": {"__type": "datetime", "__var": 1.5}}}
                    }))},
                    {"__type": "operator", "__var": {"task_id": "op.member", "task_type": "EmptyOperator"}},
                    {"__type": "operator", "__var": mapped_task("op.nested", json!({
                        "type": "dict-of-lists", "value": {"__var": {"v": [1, 2]}, "__type": "dict"}
                    }))},
                    {"__type": "operator", "__var": {"task_id": "op.inner.task", "task_type": "EmptyOperator"}}
                ],
                "task_group": {"children": {
                    "plain": ["operator", "plain"], "lit": ["operator", "lit"],
                    "none": ["operator", "none"], "zero": ["operator", "zero"],
                    "kwargs": ["operator", "kwargs"],
                    "dict": ["operator", "dict"], "tuple": ["operator", "tuple"],
                    "set": ["operator", "set"], "string": ["operator", "string"],
                    "mapped_argument": ["operator", "mapped_argument"],
                    "datetime": ["operator", "datetime"],
                    "op": ["taskgroup", {"_group_id": "op", "is_mapped": true,
                        "expand_input": {"type": "dict-of-lists",
                            "value": {"__type": "dict", "__var": {"num": [1, 2, 3]}}},
                        "children": {
                            "op.member": ["operator", "op.member"],
                            "op.nested": ["operator", "op.nested"],
                            "inner": ["taskgroup", {"_group_id": "inner", "is_mapped": true,
                                "expand_input": {"type": "list-of-dicts", "value": [{"a": 1}, {"a": 2}]},
                                "children": {"op.inner.task": ["operator", "op.inner.task"]}}]
                        }}]
                }}
            }
        });
        let tasks = DagTasks::from_data(&data);
        assert_eq!(tasks.literal_expansion_count("plain"), None);
        assert_eq!(tasks.literal_expansion_count("lit"), Some(6));
        assert_eq!(tasks.literal_expansion_count("none"), None);
        assert_eq!(tasks.literal_expansion_count("zero"), Some(0));
        assert_eq!(tasks.literal_expansion_count("kwargs"), Some(2));
        // len() of the argument decides: a dict, tuple, set or string is known at parse time.
        assert_eq!(tasks.literal_expansion_count("dict"), Some(2));
        assert_eq!(tasks.literal_expansion_count("tuple"), Some(3));
        assert_eq!(tasks.literal_expansion_count("set"), Some(2));
        assert_eq!(tasks.literal_expansion_count("string"), Some(4));
        // Only a run-time reference (or a value with no len()) is unknown.
        assert_eq!(tasks.literal_expansion_count("mapped_argument"), None);
        assert_eq!(tasks.literal_expansion_count("datetime"), None);
        // A group member's count is the product of every mapped ancestor group.
        assert_eq!(tasks.literal_expansion_count("op.member"), Some(3));
        // op.nested is inside op (3) and expands 2 more; op.inner.task is inside op and inner.
        assert_eq!(tasks.literal_expansion_count("op.nested"), Some(6));
        assert_eq!(tasks.literal_expansion_count("op.inner.task"), Some(6));
        assert!(tasks.needs_expansion("op.member"));
        assert!(!tasks.needs_expansion("plain"));
        assert!(tasks.has_dynamic_nodes());
    }

    #[test]
    fn loops_are_recorded_around_their_tasks() {
        let data = json!({
            "__version": 3,
            "dag": {"dag_id": "d", "tasks": [
                {"__type": "operator", "__var": {"task_id": "inside", "task_type": "EmptyOperator"}},
                {"__type": "operator", "__var": {"task_id": "outside", "task_type": "EmptyOperator"}}
            ], "task_group": {"children": {
                "loop": ["taskgroup", {"_group_id": "loop", "loop": {"max_iterations": 2},
                    "children": {"inside": ["operator", "inside"]}}],
                "outside": ["operator", "outside"]
            }}}
        });
        let tasks = DagTasks::from_data(&data);
        assert!(tasks.mapped_context("inside").in_loop);
        assert!(!tasks.mapped_context("outside").in_loop);
        assert!(tasks.has_dynamic_nodes());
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
