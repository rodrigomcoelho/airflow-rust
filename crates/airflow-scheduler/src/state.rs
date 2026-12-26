//! Pure scheduler state decisions, shared by the loop in `port.rs`.
//!
//! Sources: `models/dagrun.py:1200-1528` (`_tis_for_dagrun_state`, `update_state`),
//! `:1506-1544` (`task_instance_scheduling_decisions`), `:1867-1884` (`_are_premature_tis`) and
//! `ti_deps/deps/not_previously_skipped_dep.py` (the `skipmixin_key` XCom). The database reads and
//! writes stay in `port.rs`; this module only turns rows and the serialized Dag into decisions so
//! they can be unit-tested.

use std::collections::{HashMap, HashSet};

use airflow_readiness::TriggerRule;
use chrono::{DateTime, Utc};
use serde_json::Value;

/// One task of the serialized Dag, reduced to the facts the scheduler reads.
#[derive(Debug, Clone)]
pub struct TaskFacts {
    pub task_id: String,
    pub task_type: String,
    pub upstream: Vec<String>,
    pub downstream: Vec<String>,
    pub is_setup: bool,
    pub is_teardown: bool,
    pub on_failure_fail_dagrun: bool,
    /// `inherits_from_skipmixin`, serialized as `_can_skip_downstream`.
    pub can_skip_downstream: bool,
    pub start_from_trigger: bool,
    /// `is_mapped(task)`: the operator itself is a mapped operator.
    pub is_mapped: bool,
    pub is_empty: bool,
    pub has_execute_callback: bool,
    pub has_success_callback: bool,
    pub has_inlets: bool,
    pub has_outlets: bool,
    pub depends_on_past: bool,
    pub wait_for_downstream: bool,
    pub ignore_first_depends_on_past: bool,
    pub trigger_rule: TriggerRule,
    pub retry_delay_secs: f64,
    pub retry_exponential_backoff: f64,
    pub max_retry_delay: Option<f64>,
    pub max_active_tis_per_dag: Option<i64>,
    pub max_active_tis_per_dagrun: Option<i64>,
    /// Effective task start date (Dag fallback included), used by `PrevDagrunDep`.
    pub start_date: Option<DateTime<Utc>>,
    /// `start_trigger_args`: the trigger the task starts from instead of a worker.
    pub start_trigger_args: Option<crate::start_from_trigger::StartTriggerArgs>,
    /// Present when `start_trigger_args` was set but could not be read.
    pub start_trigger_args_error: Option<String>,
    /// `execution_timeout` in seconds, which caps `trigger_timeout` too.
    pub execution_timeout_secs: Option<f64>,
}

impl TaskFacts {
    /// Build from the *effective* task payload (`DagTasks::effective`, defaults already folded)
    /// plus the typed settings the dags crate computes for it.
    pub fn from_effective(
        task_id: &str,
        task: &Value,
        settings: Option<&airflow_dags::task_settings::TaskInstanceSettings>,
    ) -> Option<Self> {
        let flag = |key: &str| task.get(key).and_then(Value::as_bool).unwrap_or(false);
        let list = |key: &str| {
            task.get(key)
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };
        let (start_trigger_args, start_trigger_args_error) = match task.get("start_trigger_args") {
            None | Some(Value::Null) => (None, None),
            Some(value) => {
                match crate::start_from_trigger::StartTriggerArgs::from_serialized(value) {
                    Ok(parsed) => (parsed, None),
                    Err(err) => (None, Some(err)),
                }
            }
        };
        Some(Self {
            task_id: task_id.to_string(),
            task_type: task
                .get("task_type")
                .and_then(Value::as_str)
                .unwrap_or("BaseOperator")
                .to_string(),
            upstream: Vec::new(),
            downstream: list("downstream_task_ids"),
            is_setup: flag("is_setup"),
            is_teardown: flag("is_teardown"),
            on_failure_fail_dagrun: flag("on_failure_fail_dagrun"),
            can_skip_downstream: flag("_can_skip_downstream"),
            start_from_trigger: flag("start_from_trigger"),
            start_trigger_args,
            start_trigger_args_error,
            execution_timeout_secs: task
                .get("execution_timeout")
                .and_then(|value| match value {
                    Value::Number(number) => number.as_f64(),
                    Value::Object(map) => map.get("__var").and_then(Value::as_f64),
                    _ => None,
                })
                .filter(|seconds| *seconds > 0.0),
            is_mapped: flag("_is_mapped"),
            is_empty: flag("_is_empty"),
            has_execute_callback: flag("has_on_execute_callback"),
            has_success_callback: flag("has_on_success_callback"),
            has_inlets: task
                .get("inlets")
                .and_then(Value::as_array)
                .is_some_and(|items| !items.is_empty()),
            has_outlets: task
                .get("outlets")
                .and_then(Value::as_array)
                .is_some_and(|items| !items.is_empty()),
            depends_on_past: settings
                .map(|settings| settings.depends_on_past)
                .unwrap_or_else(|| flag("depends_on_past")),
            wait_for_downstream: settings
                .map(|settings| settings.wait_for_downstream)
                .unwrap_or_else(|| flag("wait_for_downstream")),
            ignore_first_depends_on_past: flag("ignore_first_depends_on_past"),
            trigger_rule: settings
                .map(|settings| settings.trigger_rule.as_str())
                .and_then(airflow_readiness::parse_rule)
                .unwrap_or(TriggerRule::AllSuccess),
            retry_delay_secs: settings
                .map(|settings| settings.retry_delay)
                .unwrap_or(300.0),
            retry_exponential_backoff: settings
                .map(|settings| settings.retry_exponential_backoff)
                .unwrap_or(0.0),
            max_retry_delay: settings.and_then(|settings| settings.max_retry_delay),
            max_active_tis_per_dag: task.get("max_active_tis_per_dag").and_then(Value::as_i64),
            max_active_tis_per_dagrun: task
                .get("max_active_tis_per_dagrun")
                .and_then(Value::as_i64),
            start_date: None,
        })
    }

    /// `TaskInstance.is_task_schedulable`: a trivial `EmptyOperator` is short-circuited to
    /// success instead of being sent to a worker.
    pub fn runs_inline(&self) -> bool {
        self.is_empty
            && !self.has_execute_callback
            && !self.has_success_callback
            && !self.has_inlets
            && !self.has_outlets
    }
}

/// The serialized Dag reduced to parsed facts: no raw JSON is kept, so a cached entry stays
/// small.
#[derive(Debug, Clone, Default)]
pub struct DagFacts {
    pub order: Vec<String>,
    pub upstream: HashMap<String, Vec<String>>,
    pub tasks: HashMap<String, TaskFacts>,
    /// `_tis_for_dagrun_state` leaves: teardowns count only with `on_failure_fail_dagrun`.
    pub leaves: HashSet<String>,
    /// `get_upstreams_only_setups`: every setup task upstream of a task.
    pub setup_ancestors: HashMap<String, Vec<String>>,
    /// A setup's flat downstream ids (`get_flat_relative_ids(upstream=False)`).
    pub setup_scope: HashMap<String, HashSet<String>>,
    /// `dagrun_timeout`, in seconds (a timedelta in the serialized Dag).
    pub dagrun_timeout_secs: Option<f64>,
    pub catchup: bool,
    /// `fail_fast`: the reference stops the run at the first failed task (PR3 here).
    pub fail_fast: bool,
    /// The tasks that need expansion: own and ancestor mapped inputs, for the scheduler's
    /// run-time expansion (`mapped.rs`).
    pub mapped: HashMap<String, crate::mapped::MappedFacts>,
    /// `max_consecutive_failed_dag_runs`: auto-pause after this many failed runs in a row
    /// (0 = off). The serialized Dag carries it already filled from config when the Dag did
    /// not set it; the caller applies the config fallback for a document without the key.
    pub max_consecutive_failed_dag_runs: i64,
    /// Asset scheduling facts from the serialized timetable (triggered, gated, condition).
    pub assets: crate::assets::AssetSchedule,
}

impl DagFacts {
    /// Reduce the effective tasks (`DagTasks`, defaults already folded) plus the Dag payload
    /// to the facts the scheduler reads; no task JSON survives the call.
    pub fn from_tasks(tasks: &airflow_dags::task_settings::DagTasks, dag: &Value) -> Self {
        let mut order = Vec::with_capacity(tasks.tasks().len());
        let mut facts_by_id = HashMap::new();
        for (task_id, _) in tasks.tasks() {
            let Some(task) = tasks.effective(task_id) else {
                continue;
            };
            let settings = tasks.settings(task_id).and_then(Result::ok);
            if let Some(mut facts) = TaskFacts::from_effective(task_id, task, settings.as_ref()) {
                facts.start_date = tasks.date_range(task_id).and_then(|range| range.0);
                order.push(task_id.clone());
                facts_by_id.insert(task_id.clone(), facts);
            }
        }
        let mut upstream: HashMap<String, Vec<String>> = HashMap::new();
        for (task_id, task) in &facts_by_id {
            for child in &task.downstream {
                upstream
                    .entry(child.clone())
                    .or_default()
                    .push(task_id.clone());
            }
        }
        for task in facts_by_id.values_mut() {
            task.upstream = upstream.get(&task.task_id).cloned().unwrap_or_default();
        }

        let mut mapped = HashMap::new();
        for (task_id, _) in tasks.tasks() {
            if !tasks.needs_expansion(task_id) {
                continue;
            }
            let context = tasks.mapped_context(task_id);
            mapped.insert(
                task_id.clone(),
                crate::mapped::MappedFacts {
                    expand_input: tasks.effective(task_id).and_then(|task| {
                        airflow_dags::task_settings::expand_input(task)
                            .map(|(kind, value)| serde_json::json!({"type": kind, "value": value}))
                    }),
                    groups: context.groups.clone(),
                    in_loop: context.in_loop,
                },
            );
        }
        let mut facts = Self {
            order,
            upstream,
            tasks: facts_by_id,
            leaves: HashSet::new(),
            setup_ancestors: HashMap::new(),
            setup_scope: HashMap::new(),
            dagrun_timeout_secs: timedelta(dag.get("dagrun_timeout")),
            catchup: tasks.catchup(),
            fail_fast: dag
                .get("fail_fast")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            mapped,
            max_consecutive_failed_dag_runs: auto_pause_limit(dag, 0),
            assets: crate::assets::AssetSchedule::from_dag(dag),
        };
        facts.leaves = facts.effective_leaves();
        facts.setup_ancestors = facts
            .tasks
            .keys()
            .map(|task_id| (task_id.clone(), facts.upstream_setups(task_id)))
            .collect();
        for setup in facts.tasks.values().filter(|task| task.is_setup) {
            facts
                .setup_scope
                .insert(setup.task_id.clone(), facts.flat_downstream(&setup.task_id));
        }
        facts
    }

    /// `trigger_rule_dep._evaluate_setup_constraint` for one task: every indirect setup
    /// ancestor must have finished successfully. A failed one fails the task upstream and a
    /// skipped one skips it; an unfinished (or absent) one only waits.
    pub fn setup_verdict(
        &self,
        states: &HashMap<String, Vec<(i32, Option<String>)>>,
    ) -> SetupVerdict {
        let mut skipped = false;
        let mut unfinished = false;
        for (setup, rows) in states {
            if rows.is_empty() {
                // The reference counts selected rows: a mapped setup with no relevant row
                // contributes nothing, an unmapped one is still one expected upstream.
                if !self.mapped.contains_key(setup) {
                    unfinished = true;
                }
                continue;
            }
            for (_, state) in rows {
                match state.as_deref() {
                    Some("success") => {}
                    Some("failed" | "upstream_failed") => return SetupVerdict::UpstreamFailed,
                    Some("skipped") => skipped = true,
                    _ => unfinished = true,
                }
            }
        }
        if skipped {
            SetupVerdict::Skipped
        } else if unfinished {
            SetupVerdict::Wait
        } else {
            SetupVerdict::Pass
        }
    }

    pub fn task(&self, task_id: &str) -> Option<&TaskFacts> {
        self.tasks.get(task_id)
    }

    /// The setup states a task's trigger rule wants: the direct upstream setups and whether it
    /// has indirect setup ancestors (`task.get_upstreams_only_setups()`).
    pub fn setup_context(&self, task_id: &str) -> (Vec<String>, bool) {
        let direct: Vec<String> = self
            .upstream
            .get(task_id)
            .into_iter()
            .flatten()
            .filter(|id| self.tasks.get(*id).is_some_and(|task| task.is_setup))
            .cloned()
            .collect();
        let indirect = self
            .setup_ancestors
            .get(task_id)
            .is_some_and(|setups| setups.iter().any(|setup| !direct.contains(setup)));
        (direct, indirect)
    }

    /// Every task reachable downstream of `task_id`, excluding itself.
    pub fn flat_downstream(&self, task_id: &str) -> HashSet<String> {
        let mut seen = HashSet::new();
        let mut stack = vec![task_id.to_string()];
        while let Some(current) = stack.pop() {
            for child in self
                .tasks
                .get(&current)
                .map(|task| &task.downstream)
                .into_iter()
                .flatten()
            {
                if seen.insert(child.clone()) {
                    stack.push(child.clone());
                }
            }
        }
        seen
    }

    /// Every task reachable upstream of `task_id`, excluding itself.
    pub fn flat_upstream(&self, task_id: &str) -> HashSet<String> {
        let mut seen = HashSet::new();
        let mut stack = vec![task_id.to_string()];
        while let Some(current) = stack.pop() {
            for parent in self.upstream.get(&current).into_iter().flatten() {
                if seen.insert(parent.clone()) {
                    stack.push(parent.clone());
                }
            }
        }
        seen
    }

    /// `get_upstreams_only_setups`: the setup tasks among a task's (transitive) upstreams.
    pub fn upstream_setups(&self, task_id: &str) -> Vec<String> {
        let mut setups: Vec<String> = self
            .flat_upstream(task_id)
            .into_iter()
            .filter(|up| self.tasks.get(up).is_some_and(|task| task.is_setup))
            .collect();
        setups.sort();
        setups
    }

    /// `_tis_for_dagrun_state` leaf ids. A teardown is ignorable unless it is allowed to fail
    /// the run; if every task is an ignorable teardown, plain graph leaves are used.
    fn effective_leaves(&self) -> HashSet<String> {
        let is_effective_leaf = |task: &TaskFacts| {
            for down in &task.downstream {
                if let Some(down) = self.tasks.get(down)
                    && (!down.is_teardown || down.on_failure_fail_dagrun)
                {
                    return false;
                }
            }
            !task.is_teardown || task.on_failure_fail_dagrun
        };
        let leaves: HashSet<String> = self
            .tasks
            .values()
            .filter(|task| is_effective_leaf(task))
            .map(|task| task.task_id.clone())
            .collect();
        if leaves.is_empty() {
            self.tasks
                .values()
                .filter(|task| task.downstream.is_empty())
                .map(|task| task.task_id.clone())
                .collect()
        } else {
            leaves
        }
    }

    /// The indirect upstream tasks of a teardown that sit between it and one of its setups:
    /// they must finish before the teardown runs (`_evaluate_teardown_scope`).
    pub fn teardown_scope(&self, task_id: &str) -> HashSet<String> {
        let Some(task) = self.tasks.get(task_id) else {
            return HashSet::new();
        };
        if !task.is_teardown {
            return HashSet::new();
        }
        let direct: HashSet<&String> = task.upstream.iter().collect();
        let indirect: HashSet<String> = self
            .flat_upstream(task_id)
            .into_iter()
            .filter(|up| !direct.contains(up))
            .collect();
        let mut scope = HashSet::new();
        for setup in task
            .upstream
            .iter()
            .filter(|up| self.tasks.get(*up).is_some_and(|setup| setup.is_setup))
        {
            if let Some(tasks) = self.setup_scope.get(setup) {
                scope.extend(indirect.intersection(tasks).cloned());
            }
        }
        scope
    }
}

/// The setup constraint's outcome for one task (`_evaluate_setup_constraint`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupVerdict {
    /// Every setup finished successfully.
    Pass,
    /// A setup has not finished; the task waits.
    Wait,
    /// A setup was skipped: the task is skipped.
    Skipped,
    /// A setup failed: the task fails upstream.
    UpstreamFailed,
}

/// The `timedelta` serde form (seconds) or a plain number.
fn timedelta(value: Option<&Value>) -> Option<f64> {
    match value? {
        Value::Number(number) => number.as_f64(),
        Value::Object(map) => map.get("__var")?.as_f64(),
        _ => None,
    }
}

/// The auto-pause limit of a Dag: its serialized value, or `configured` when the document
/// does not carry the key. 3.4.1 fills the config in at parse time (`Dag.__init__`,
/// `fill_config_defaults`), so an unset Dag behaves as if it had the config value; an explicit
/// 0 turns the feature off even when the config sets a limit.
pub fn auto_pause_limit(dag: &Value, configured: i64) -> i64 {
    dag.get("max_consecutive_failed_dag_runs")
        .and_then(Value::as_i64)
        .unwrap_or(configured)
}

/// The reference's `_tis_for_dagrun_state` evaluation (`models/dagrun.py:1425-1480`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunVerdict {
    Running,
    Success,
    Failed,
    /// All unfinished task instances are stuck: no dependency can ever pass.
    Deadlocked,
}

/// `update_state`'s final state, from the leaf states and the unfinished bookkeeping.
///
/// `unfinished_should_schedule` is `_UnfinishedStates.should_schedule` and `runnable` is the
/// union of schedulable/changed TIs and `_are_premature_tis`.
pub fn run_verdict(
    leaf_states: &[Option<String>],
    unfinished: bool,
    unfinished_should_schedule: bool,
    runnable: bool,
) -> RunVerdict {
    let failed = leaf_states
        .iter()
        .any(|state| matches!(state.as_deref(), Some("failed") | Some("upstream_failed")));
    let success = leaf_states
        .iter()
        .all(|state| matches!(state.as_deref(), Some("success") | Some("skipped")));
    if !unfinished && failed {
        RunVerdict::Failed
    } else if !unfinished && success {
        RunVerdict::Success
    } else if unfinished && unfinished_should_schedule && !runnable {
        RunVerdict::Deadlocked
    } else {
        RunVerdict::Running
    }
}

/// `_UnfinishedStates.should_schedule` for one unfinished TI.
pub fn allows_deadlock_check(task: &TaskFacts, state: Option<&str>) -> bool {
    !task.depends_on_past
        && task.max_active_tis_per_dag.is_none()
        && task.max_active_tis_per_dagrun.is_none()
        && !matches!(state, Some("deferred") | Some("awaiting_input"))
}

/// A `SkipMixin` decision read from the `skipmixin_key` XCom.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkipDecision {
    pub skipped: Vec<String>,
    /// Only a branch operator writes it: its direct downstream tasks that were followed.
    pub followed: Option<Vec<String>>,
}

impl SkipDecision {
    /// Whether `task_id` is skipped by a direct parent.
    pub fn skips(&self, task_id: &str) -> bool {
        if let Some(followed) = &self.followed {
            return !followed.iter().any(|id| id == task_id);
        }
        self.skipped.iter().any(|id| id == task_id)
    }
}

/// `_task_id_list`: a plain JSON list of task ids, or the serde wrapper of a collection.
fn task_id_list(value: &Value) -> Option<Vec<String>> {
    let value = match value {
        Value::Object(map) => {
            let classname = map.get("__classname__")?.as_str()?;
            if !matches!(
                classname,
                "builtins.list" | "builtins.tuple" | "builtins.set" | "builtins.frozenset"
            ) {
                return None;
            }
            map.get("__data__")?
        }
        value => value,
    };
    value
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_string))
        .collect()
}

/// `_skip_decision`: parse a stored `skipmixin_key` value, `None` when malformed (callers then
/// treat the decision as absent, never as "waiting").
pub fn skip_decision(value: &Value) -> Option<SkipDecision> {
    let object = value.as_object()?;
    let mut decision = SkipDecision::default();
    if let Some(skipped) = object.get("skipped") {
        decision.skipped = task_id_list(skipped)?;
    }
    if let Some(followed) = object.get("followed") {
        decision.followed = Some(task_id_list(followed)?);
    }
    Some(decision)
}

/// Aggregate several attempts of one task (mapped instances) into the state the
/// readiness dependency sees: an unsuccessful attempt wins over a successful one.
pub fn aggregate_state<'a>(states: impl Iterator<Item = Option<&'a str>>) -> Option<&'a str> {
    let mut best: Option<&str> = None;
    let mut any = false;
    for state in states {
        any = true;
        let state = state.unwrap_or("failed");
        best = match (best, Some(state)) {
            (_, Some("failed" | "upstream_failed")) => Some("failed"),
            (Some("failed"), _) => Some("failed"),
            (_, Some("running" | "restarting" | "queued" | "deferred" | "awaiting_input"))
            | (Some("running" | "restarting" | "queued" | "deferred" | "awaiting_input"), _) => {
                Some("running")
            }
            (_, Some("success")) => Some("success"),
            (Some("success"), _) => Some("success"),
            (_, Some("skipped")) => Some("skipped"),
            (Some("skipped"), _) => Some("skipped"),
            (_, state) => state,
        };
    }
    if any { best } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dag() -> DagFacts {
        let data = json!({
            "dag": {
                "catchup": false,
                "dagrun_timeout": {"__type": "timedelta", "__var": 3600.0},
                "tasks": [
                    {"__var": {"task_id": "setup", "is_setup": true,
                        "downstream_task_ids": ["work"]}},
                    {"__var": {"task_id": "work", "downstream_task_ids": ["teardown"]}},
                    {"__var": {"task_id": "other"}},
                    {"__var": {"task_id": "teardown", "is_teardown": true}}
                ]
            }
        });
        let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
        DagFacts::from_tasks(&tasks, data.get("dag").unwrap())
    }

    #[test]
    fn serialized_values_become_dag_facts() {
        let facts = dag();
        assert_eq!(facts.order, ["setup", "work", "other", "teardown"]);
        assert_eq!(facts.upstream.get("work").unwrap(), &["setup"]);
        assert!(!facts.upstream.contains_key("setup"));
        assert_eq!(facts.dagrun_timeout_secs, Some(3600.0));
        assert!(!facts.catchup);
    }

    #[test]
    fn fail_fast_comes_from_the_dag_payload() {
        let data = json!({"dag": {"fail_fast": true, "tasks": []}});
        let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
        let facts = DagFacts::from_tasks(&tasks, data.get("dag").unwrap());
        assert!(facts.fail_fast);
    }

    #[test]
    fn auto_pause_limit_prefers_the_dag_and_falls_back_to_config() {
        assert_eq!(auto_pause_limit(&json!({}), 3), 3);
        assert_eq!(
            auto_pause_limit(&json!({"max_consecutive_failed_dag_runs": 5}), 3),
            5
        );
        // An explicit 0 turns it off even when the config sets a limit.
        assert_eq!(
            auto_pause_limit(&json!({"max_consecutive_failed_dag_runs": 0}), 3),
            0
        );
        let data = json!({"dag": {"max_consecutive_failed_dag_runs": 4, "tasks": []}});
        let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
        assert_eq!(
            DagFacts::from_tasks(&tasks, data.get("dag").unwrap()).max_consecutive_failed_dag_runs,
            4
        );
    }

    #[test]
    fn leaves_ignore_plain_teardowns() {
        let facts = dag();
        assert!(facts.leaves.contains("work"));
        assert!(facts.leaves.contains("other"));
        assert!(!facts.leaves.contains("teardown"));
    }

    #[test]
    fn setup_context_marks_direct_setups() {
        let facts = dag();
        assert_eq!(
            facts.setup_context("work"),
            (vec!["setup".to_string()], false)
        );
        assert_eq!(facts.setup_context("teardown"), (vec![], true));
        assert_eq!(facts.setup_context("other"), (vec![], false));
    }

    #[test]
    fn setup_constraint_waits_for_unstarted_setups() {
        let facts = dag();
        let states = |state: Option<&str>| {
            let mut map: HashMap<String, Vec<(i32, Option<String>)>> = HashMap::new();
            map.insert("setup".to_string(), vec![(0, state.map(str::to_string))]);
            map
        };
        // A setup with no state yet is unfinished: the downstream waits, never fails early.
        assert_eq!(facts.setup_verdict(&states(None)), SetupVerdict::Wait);
        // No indirect setup at all: no constraint.
        assert_eq!(facts.setup_verdict(&HashMap::new()), SetupVerdict::Pass);
        assert_eq!(
            facts.setup_verdict(&states(Some("running"))),
            SetupVerdict::Wait
        );
        assert_eq!(
            facts.setup_verdict(&states(Some("success"))),
            SetupVerdict::Pass
        );
        assert_eq!(
            facts.setup_verdict(&states(Some("failed"))),
            SetupVerdict::UpstreamFailed
        );
        assert_eq!(
            facts.setup_verdict(&states(Some("skipped"))),
            SetupVerdict::Skipped
        );
    }

    #[test]
    fn run_verdict_matches_update_state() {
        let succeed = vec![Some("success".to_string())];
        let skipped = vec![Some("skipped".to_string())];
        let failed = vec![Some("failed".to_string())];
        let upstream_failed = vec![Some("upstream_failed".to_string())];
        let running = vec![Some("running".to_string())];
        assert_eq!(
            run_verdict(&succeed, false, true, true),
            RunVerdict::Success
        );
        assert_eq!(
            run_verdict(&skipped, false, true, true),
            RunVerdict::Success
        );
        assert_eq!(run_verdict(&failed, false, true, true), RunVerdict::Failed);
        assert_eq!(
            run_verdict(&upstream_failed, false, true, true),
            RunVerdict::Failed
        );
        assert_eq!(run_verdict(&running, true, true, true), RunVerdict::Running);
        assert_eq!(
            run_verdict(&running, true, true, false),
            RunVerdict::Deadlocked
        );
        assert_eq!(
            run_verdict(&running, true, false, false),
            RunVerdict::Running
        );
    }

    #[test]
    fn deadlock_check_excludes_past_deps_limits_and_deferrals() {
        let mut task = TaskFacts::from_effective("t", &json!({}), None).unwrap();
        assert!(allows_deadlock_check(&task, None));
        assert!(!allows_deadlock_check(&task, Some("deferred")));
        task.depends_on_past = true;
        assert!(!allows_deadlock_check(&task, None));
    }

    #[test]
    fn skip_decisions_parse_plain_and_wrapped_lists() {
        let decision = skip_decision(&json!({"skipped": ["a", "b"]})).unwrap();
        assert!(decision.skips("a"));
        assert!(!decision.skips("c"));

        let branch = skip_decision(&json!({"followed": ["a"]})).unwrap();
        assert!(!branch.skips("a"));
        assert!(branch.skips("b"));

        let wrapped = json!({"skipped": {"__classname__": "builtins.set",
            "__version__": 1, "__data__": ["x"]}});
        assert!(skip_decision(&wrapped).unwrap().skips("x"));
        assert!(skip_decision(&json!("nope")).is_none());
        // A present but malformed field makes the whole decision absent.
        assert!(skip_decision(&json!({"skipped": 3})).is_none());
        assert!(
            skip_decision(&json!({"skipped": {"__classname__": "custom.X",
            "__data__": ["x"]}}))
            .is_none()
        );
        assert!(skip_decision(&json!({"skipped": [], "followed": "nope"})).is_none());
    }

    #[test]
    fn empty_operator_fast_path_needs_no_callback_or_io() {
        let task = |extra: Value| {
            let mut value = json!({"task_id": "e", "_is_empty": true});
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            TaskFacts::from_effective("e", &value, None).unwrap()
        };
        assert!(task(json!({})).runs_inline());
        assert!(!task(json!({"has_on_success_callback": true})).runs_inline());
        assert!(!task(json!({"outlets": [1]})).runs_inline());
        assert!(!task(json!({"_is_empty": false})).runs_inline());
    }

    #[test]
    fn invalid_start_trigger_args_are_reported_not_silently_dropped() {
        let task = json!({
            "task_type": "BaseOperator",
            "start_from_trigger": true,
            "start_trigger_args": {
                "trigger_cls": "a.b.Trigger",
                "next_method": "run",
                "timeout": "60"
            }
        });
        let facts = TaskFacts::from_effective("t", &task, None).unwrap();
        assert!(facts.start_trigger_args.is_none());
        assert!(facts.start_trigger_args_error.is_some());

        let non_object = json!({
            "task_type": "BaseOperator",
            "start_from_trigger": true,
            "start_trigger_args": "oops"
        });
        let facts = TaskFacts::from_effective("t", &non_object, None).unwrap();
        assert!(facts.start_trigger_args.is_none());
        assert!(facts.start_trigger_args_error.is_some());

        let absent = json!({"task_type": "BaseOperator", "start_from_trigger": true});
        let facts = TaskFacts::from_effective("t", &absent, None).unwrap();
        assert!(facts.start_trigger_args.is_none());
        assert!(facts.start_trigger_args_error.is_none());
    }

    #[test]
    fn attempted_states_aggregate_unsuccessful_first() {
        assert_eq!(
            aggregate_state([Some("success"), Some("failed")].into_iter()),
            Some("failed")
        );
        assert_eq!(
            aggregate_state([Some("success"), Some("skipped")].into_iter()),
            Some("success")
        );
        assert_eq!(
            aggregate_state([Some("skipped"), Some("running")].into_iter()),
            Some("running")
        );
        assert_eq!(aggregate_state([].into_iter()), None);
        assert_eq!(aggregate_state([None].into_iter()), Some("failed"));
    }
}
