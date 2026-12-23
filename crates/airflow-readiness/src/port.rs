use chrono::{DateTime, Utc};

/// A trigger rule from `airflow.task.trigger_rule.TriggerRule`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerRule {
    AllSuccess,
    AllFailed,
    AllDone,
    AllDoneMinOneSuccess,
    AllDoneSetupSuccess,
    OneSuccess,
    OneFailed,
    OneDone,
    NoneFailed,
    NoneSkipped,
    Always,
    NoneFailedMinOneSuccess,
    AllSkipped,
}

/// Every rule the reference defines, in the enum's order.
pub const ALL_RULES: [TriggerRule; 13] = [
    TriggerRule::AllSuccess,
    TriggerRule::AllFailed,
    TriggerRule::AllDone,
    TriggerRule::AllDoneMinOneSuccess,
    TriggerRule::AllDoneSetupSuccess,
    TriggerRule::OneSuccess,
    TriggerRule::OneFailed,
    TriggerRule::OneDone,
    TriggerRule::NoneFailed,
    TriggerRule::NoneSkipped,
    TriggerRule::Always,
    TriggerRule::NoneFailedMinOneSuccess,
    TriggerRule::AllSkipped,
];

impl TriggerRule {
    /// The serialized value, as stored in `serialized_dag`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AllSuccess => "all_success",
            Self::AllFailed => "all_failed",
            Self::AllDone => "all_done",
            Self::AllDoneMinOneSuccess => "all_done_min_one_success",
            Self::AllDoneSetupSuccess => "all_done_setup_success",
            Self::OneSuccess => "one_success",
            Self::OneFailed => "one_failed",
            Self::OneDone => "one_done",
            Self::NoneFailed => "none_failed",
            Self::NoneSkipped => "none_skipped",
            Self::Always => "always",
            Self::NoneFailedMinOneSuccess => "none_failed_min_one_success",
            Self::AllSkipped => "all_skipped",
        }
    }
}

impl std::fmt::Display for TriggerRule {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Parse a serialized trigger rule. Unknown values return `None`, mirroring
/// `TriggerRule.is_valid` (the values are case-sensitive).
#[must_use]
pub fn parse_rule(value: &str) -> Option<TriggerRule> {
    ALL_RULES
        .iter()
        .copied()
        .find(|rule| rule.as_str() == value)
}

/// The outcome of the trigger rule matrix, including the state the scheduler
/// must write when `flag_upstream_failed` is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The rule is met; the task instance may be queued.
    Ready,
    /// The rule is not met and the reference writes no state; retry next pass.
    Waiting,
    /// The reference writes `upstream_failed`.
    UpstreamFailed,
    /// The reference writes `skipped`.
    Skipped,
}

#[derive(Debug, Default, Clone, Copy)]
struct Counts {
    success: usize,
    failed: usize,
    skipped: usize,
    upstream_failed: usize,
    removed: usize,
}

impl Counts {
    fn new(states: &[Option<&str>]) -> Self {
        let mut counts = Self::default();
        for state in states {
            match *state {
                Some("success") => counts.success += 1,
                Some("failed") => counts.failed += 1,
                Some("skipped") => counts.skipped += 1,
                Some("upstream_failed") => counts.upstream_failed += 1,
                Some("removed") => counts.removed += 1,
                // `running`, `restarting`, `queued`, `deferred`, unknown values and
                // `None` are all unfinished: they count toward the upstream total
                // but not toward `done`.
                _ => {}
            }
        }
        counts
    }

    fn done(self) -> usize {
        self.success + self.failed + self.skipped + self.upstream_failed + self.removed
    }
}

/// Apply a trigger rule to the states of the task's direct upstreams.
///
/// This is [`evaluate_with_setups`] with no setup upstreams, which is the
/// common case. An empty upstream slice is always ready (the reference returns
/// before evaluating the rule).
#[must_use]
pub fn evaluate(rule: TriggerRule, upstream: &[Option<&str>]) -> Verdict {
    evaluate_with_setups(rule, upstream, &[])
}

/// Apply a trigger rule, including the setup counters of
/// `all_done_setup_success`.
///
/// `setups` carries the states of the direct upstream tasks that are setups; it
/// is only consulted by [`TriggerRule::AllDoneSetupSuccess`], which requires at
/// least one successful setup once all upstreams are done. Pass states in any
/// order.
///
/// The matrix is the reference's `_evaluate_direct_relatives` for non-mapped,
/// non-regional task instances (`map_index < 0`), so a removed upstream never
/// causes the `removed` state write.
#[must_use]
pub fn evaluate_with_setups(
    rule: TriggerRule,
    upstream: &[Option<&str>],
    setups: &[Option<&str>],
) -> Verdict {
    if upstream.is_empty() || rule == TriggerRule::Always {
        return Verdict::Ready;
    }

    let total = upstream.len();
    let counts = Counts::new(upstream);
    let done = counts.done();
    let upstream_done = done >= total;
    let setup_total = setups.len();
    let setup_success = setups
        .iter()
        .filter(|state| **state == Some("success"))
        .count();
    let setup_skipped = setups
        .iter()
        .filter(|state| **state == Some("skipped"))
        .count();

    let met = match rule {
        TriggerRule::Always => true,
        TriggerRule::AllSuccess => counts.success + counts.removed == total,
        TriggerRule::AllFailed => counts.failed + counts.upstream_failed + counts.removed == total,
        TriggerRule::AllDone => upstream_done,
        TriggerRule::AllDoneMinOneSuccess => {
            counts.skipped == 0
                && counts.success + counts.failed + counts.upstream_failed >= total - counts.removed
                && counts.success > 0
        }
        TriggerRule::AllDoneSetupSuccess => {
            upstream_done && (setup_total == 0 || setup_success > 0)
        }
        TriggerRule::OneSuccess => counts.success > 0,
        TriggerRule::OneFailed => counts.failed + counts.upstream_failed > 0,
        TriggerRule::OneDone => counts.success + counts.failed > 0,
        TriggerRule::NoneFailed => counts.success + counts.skipped + counts.removed == total,
        TriggerRule::NoneSkipped => upstream_done && counts.skipped == 0,
        TriggerRule::NoneFailedMinOneSuccess => {
            counts.success + counts.skipped + counts.removed == total && counts.success > 0
        }
        TriggerRule::AllSkipped => counts.skipped == total,
    };

    if met {
        return Verdict::Ready;
    }

    match rule {
        TriggerRule::Always => Verdict::Ready,
        TriggerRule::AllSuccess => {
            if counts.failed + counts.upstream_failed > 0 {
                Verdict::UpstreamFailed
            } else if counts.skipped > 0 {
                Verdict::Skipped
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::AllFailed => {
            if counts.success > 0 || counts.skipped > 0 {
                Verdict::Skipped
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::AllDone => Verdict::Waiting,
        TriggerRule::AllDoneMinOneSuccess => {
            // The write branch counts removed as done; the pass check above does not.
            let non_skipped_done =
                counts.success + counts.failed + counts.upstream_failed + counts.removed;
            let non_skipped_upstream = total - counts.skipped;
            if counts.skipped > 0 {
                Verdict::Skipped
            } else if non_skipped_done >= non_skipped_upstream && counts.success == 0 {
                Verdict::UpstreamFailed
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::AllDoneSetupSuccess => {
            if upstream_done && setup_total > 0 && setup_skipped >= setup_total {
                Verdict::Skipped
            } else if upstream_done && setup_total > 0 && setup_success == 0 {
                Verdict::UpstreamFailed
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::OneSuccess => {
            if upstream_done && done == counts.skipped {
                Verdict::Skipped
            } else if upstream_done && counts.success == 0 {
                Verdict::UpstreamFailed
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::OneFailed => {
            if upstream_done && counts.failed + counts.upstream_failed == 0 {
                Verdict::Skipped
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::OneDone => {
            if upstream_done && counts.failed + counts.success == 0 {
                Verdict::Skipped
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::NoneFailed => {
            if counts.failed + counts.upstream_failed > 0 {
                Verdict::UpstreamFailed
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::NoneSkipped => {
            if counts.skipped > 0 {
                Verdict::Skipped
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::NoneFailedMinOneSuccess => {
            if counts.failed + counts.upstream_failed > 0 {
                Verdict::UpstreamFailed
            } else if counts.skipped == total {
                Verdict::Skipped
            } else if upstream_done && counts.success == 0 {
                Verdict::UpstreamFailed
            } else {
                Verdict::Waiting
            }
        }
        TriggerRule::AllSkipped => {
            if counts.success > 0 || counts.failed > 0 || counts.upstream_failed > 0 {
                Verdict::Skipped
            } else {
                Verdict::Waiting
            }
        }
    }
}

/// Whether the trigger rule is met, ignoring the setup counters.
///
/// `true` exactly when [`evaluate`] returns [`Verdict::Ready`]. Use
/// [`evaluate_with_setups`] when the task has setup upstreams and the rule is
/// [`TriggerRule::AllDoneSetupSuccess`].
#[must_use]
pub fn is_met(rule: TriggerRule, upstream: &[Option<&str>]) -> bool {
    evaluate(rule, upstream) == Verdict::Ready
}

/// The task instance of the previous Dag run, as read by `PrevDagrunDep`.
#[derive(Debug, Clone, Copy, Default)]
pub struct PreviousRun<'a> {
    /// State of this task's instance in the previous run; `None` when the task
    /// had no instance there (the reference fails unless
    /// `ignore_first_depends_on_past` applies).
    pub task_state: Option<&'a str>,
    /// State of any downstream task instance in the previous run; `None` when
    /// the task has no downstream. Only consulted with `wait_for_downstream`,
    /// where any state other than `success`/`skipped` means "not finished", so
    /// pass an unsuccessful state when one of them has it.
    pub downstream_state: Option<&'a str>,
}

/// What the caller knows about the `skipmixin_key` XCom of the task's
/// `SkipMixin` ancestors.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SkipDecision<'a> {
    /// The XCom was read and does not skip this task.
    #[default]
    NotSkipped,
    /// A parent's XCom skips this task; the reference writes `skipped`.
    Skip {
        /// Task id of the parent that recorded the decision.
        parent: &'a str,
    },
    /// The XCom was not read (or the branch semantics are not modelled); the
    /// dependency cannot be decided.
    Unknown,
}

/// Why a task instance is not ready yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// `retry_at` has not arrived; the scheduler re-checks next pass.
    RetryPeriod,
    /// The latest reschedule date has not arrived (`ReadyToRescheduleDep`).
    ReschedulePeriod,
    /// The previous Dag run's instance (or its downstream) is not successful.
    PreviousRun,
    /// The trigger rule is not met and the reference writes no state.
    TriggerRule,
    /// A teardown still has unfinished tasks in its setup scope.
    TeardownScope,
}

/// A dependency this port cannot decide from its inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gap {
    /// [`SkipDecision::Unknown`] was passed.
    SkipXcom,
    /// `up_for_retry` without `retry_at`.
    RetryDeadline,
    /// `ignore_first_depends_on_past` with no instance in the previous run; the
    /// answer depends on whether any earlier instance exists.
    FirstDependsOnPast,
    /// The task has indirect setups; their states are needed.
    IndirectSetups,
}

/// The scheduler's decision for one task instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ready {
    /// Queue it (the scheduler then applies its own state/pool checks).
    Ready,
    /// Leave it for a later pass.
    Waiting(Wait),
    /// Write `upstream_failed`.
    UpstreamFailed,
    /// Write `skipped`; do not queue.
    Skipped,
    /// The inputs do not carry enough to decide; do not guess.
    Undecidable(Gap),
}

/// Everything `is_ready` needs about the task instance; graph facts such as the
/// upstream setups are supplied by the caller because this crate has no DAG.
#[derive(Debug, Clone)]
pub struct TiState<'a> {
    /// `task_instance.state` as stored (`None` when the row never started).
    pub state: Option<&'a str>,
    /// Persisted retry deadline (`task_instance.retry_at`), required for
    /// `up_for_retry`.
    pub retry_at: Option<DateTime<Utc>>,
    /// Latest `task_reschedule.reschedule_date` of an `up_for_reschedule` attempt
    /// (`ReadyToRescheduleDep`).
    pub reschedule_at: Option<DateTime<Utc>>,
    /// `task.depends_on_past`.
    pub depends_on_past: bool,
    /// `task.wait_for_downstream`; only meaningful with `depends_on_past`.
    pub wait_for_downstream: bool,
    /// `task.trigger_rule`.
    pub trigger_rule: TriggerRule,
    /// Task ids among the `upstream` slice passed to [`is_ready`] that are
    /// setups. Used by [`TriggerRule::AllDoneSetupSuccess`].
    pub upstream_setups: &'a [&'a str],
    /// The task has a setup ancestor that is not a direct upstream. The
    /// reference checks those states before the trigger rule; this port cannot.
    /// Teardowns must pass `false`: the reference skips the setup constraint for
    /// them.
    pub indirect_setups: bool,
    /// The task is a teardown with unfinished tasks between it and its setup
    /// that are not direct upstreams. The reference fails the dependency (and
    /// writes nothing) after the direct relatives pass.
    pub teardown_scope_pending: bool,
    /// The summary instance of a task in a mapped task group, for
    /// `ALL_DONE_MIN_ONE_SUCCESS`/`NONE_FAILED_MIN_ONE_SUCCESS` once an in-group
    /// upstream has expanded: the expanded instances decide and the trigger rule
    /// is not evaluated (`trigger_rule_dep.py:460-472`).
    pub trigger_rule_deferred: bool,
    /// The previous run, already selected the way the reference would (the
    /// scheduled-only previous run when the Dag has catchup, the previous
    /// non-manual run otherwise; `None` when the task has no relevant past).
    pub previous_run: Option<&'a PreviousRun<'a>>,
    /// `task.ignore_first_depends_on_past`; see [`Gap::FirstDependsOnPast`].
    pub ignore_first_depends_on_past: bool,
    /// What the caller's XCom read says about the task's `SkipMixin` ancestors.
    pub skip: SkipDecision<'a>,
    /// Now, as the scheduler's pass sees it.
    pub now: DateTime<Utc>,
}

impl<'a> TiState<'a> {
    /// A task instance with no past, no retry and no skip decision. Fill the
    /// remaining fields with struct-update syntax.
    #[must_use]
    pub fn new(state: Option<&'a str>, trigger_rule: TriggerRule, now: DateTime<Utc>) -> Self {
        Self {
            state,
            retry_at: None,
            reschedule_at: None,
            depends_on_past: false,
            wait_for_downstream: false,
            trigger_rule,
            upstream_setups: &[],
            indirect_setups: false,
            teardown_scope_pending: false,
            trigger_rule_deferred: false,
            previous_run: None,
            ignore_first_depends_on_past: false,
            skip: SkipDecision::NotSkipped,
            now,
        }
    }
}

enum Dep {
    Pass,
    Wait,
    Undecidable(Gap),
}

fn previous_dep(ti: &TiState<'_>) -> Dep {
    if !ti.depends_on_past {
        return Dep::Pass;
    }
    let Some(previous) = ti.previous_run else {
        // First run of the task (or the previous run predates its start date).
        return Dep::Pass;
    };
    match previous.task_state {
        None => {
            if ti.ignore_first_depends_on_past {
                Dep::Undecidable(Gap::FirstDependsOnPast)
            } else {
                Dep::Wait
            }
        }
        Some("success") | Some("skipped") => {
            let downstream_unfinished = previous
                .downstream_state
                .is_some_and(|state| state != "success" && state != "skipped");
            if ti.wait_for_downstream && downstream_unfinished {
                Dep::Wait
            } else {
                Dep::Pass
            }
        }
        Some(_) => Dep::Wait,
    }
}

/// Decide one task instance from the states of its direct upstreams.
///
/// `upstream` is `(task_id, state)` in any order. The caller is expected to
/// have filtered the row through `SCHEDULEABLE_STATES` (see
/// [`is_scheduleable`]) and to have skipped the other dependency classes
/// (pools, concurrency, deadlock detection, ...).
#[must_use]
pub fn is_ready(ti: &TiState<'_>, upstream: &[(String, Option<&str>)]) -> Ready {
    // `_get_ready_tis` short-circuits UP_FOR_RETRY rows before any dependency.
    if ti.state == Some("up_for_retry") {
        match ti.retry_at {
            Some(at) if at >= ti.now => return Ready::Waiting(Wait::RetryPeriod),
            Some(_) => {}
            None => return Ready::Undecidable(Gap::RetryDeadline),
        }
    }

    // `ReadyToRescheduleDep`: a rescheduled attempt waits for its latest `reschedule_date`.
    if ti.state == Some("up_for_reschedule")
        && let Some(at) = ti.reschedule_at
        && at > ti.now
    {
        return Ready::Waiting(Wait::ReschedulePeriod);
    }

    match ti.skip {
        SkipDecision::NotSkipped => {}
        // The reference's dependency set is unordered, so a skip decision and a
        // trigger-rule state write can race; this port gives the skip decision
        // precedence and documents the choice.
        SkipDecision::Skip { .. } => return Ready::Skipped,
        SkipDecision::Unknown => return Ready::Undecidable(Gap::SkipXcom),
    }

    if ti.indirect_setups {
        return Ready::Undecidable(Gap::IndirectSetups);
    }

    let states: Vec<Option<&str>> = upstream.iter().map(|(_, state)| *state).collect();
    let setups: Vec<Option<&str>> = upstream
        .iter()
        .filter(|(task_id, _)| ti.upstream_setups.contains(&task_id.as_str()))
        .map(|(_, state)| *state)
        .collect();

    // The reference runs every dependency, so a state write from the trigger
    // rule lands even when `PrevDagrunDep` also fails.
    let verdict = if ti.trigger_rule_deferred {
        Verdict::Ready
    } else {
        evaluate_with_setups(ti.trigger_rule, &states, &setups)
    };
    match verdict {
        Verdict::UpstreamFailed => return Ready::UpstreamFailed,
        Verdict::Skipped => return Ready::Skipped,
        Verdict::Ready | Verdict::Waiting => {}
    }

    match previous_dep(ti) {
        Dep::Pass => {}
        Dep::Wait => return Ready::Waiting(Wait::PreviousRun),
        Dep::Undecidable(gap) => return Ready::Undecidable(gap),
    }

    match verdict {
        Verdict::Ready if ti.teardown_scope_pending => Ready::Waiting(Wait::TeardownScope),
        Verdict::Ready => Ready::Ready,
        Verdict::Waiting => Ready::Waiting(Wait::TriggerRule),
        Verdict::UpstreamFailed => Ready::UpstreamFailed,
        Verdict::Skipped => Ready::Skipped,
    }
}

/// The reference's `SCHEDULEABLE_STATES`: the rows `_get_ready_tis` evaluates.
#[must_use]
pub fn is_scheduleable(state: Option<&str>) -> bool {
    matches!(state, None | Some("up_for_retry" | "up_for_reschedule"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .expect("valid date")
            .with_timezone(&Utc)
    }

    #[test]
    fn every_rule_round_trips_through_its_serialized_value() {
        for rule in ALL_RULES {
            assert_eq!(parse_rule(rule.as_str()), Some(rule));
        }
        assert_eq!(parse_rule("ALL_SUCCESS"), None);
        assert_eq!(parse_rule(""), None);
        assert_eq!(parse_rule("not_a_rule"), None);
    }

    #[test]
    fn no_upstream_is_ready_for_every_rule() {
        for rule in ALL_RULES {
            assert_eq!(evaluate(rule, &[]), Verdict::Ready, "{rule}");
            assert!(is_met(rule, &[]), "{rule}");
        }
    }

    #[test]
    fn matrix_matches_the_reference() {
        use TriggerRule as R;
        use Verdict::{Ready as Y, Skipped as S, UpstreamFailed as U, Waiting as W};

        let cases: &[(TriggerRule, &[Option<&str>], Verdict)] = &[
            // all_success: removed counts as success, skipped does not.
            (R::AllSuccess, &[Some("success")], Y),
            (R::AllSuccess, &[Some("success"), Some("removed")], Y),
            (R::AllSuccess, &[Some("removed"), Some("removed")], Y),
            (R::AllSuccess, &[Some("skipped"), Some("running")], S),
            (R::AllSuccess, &[Some("failed"), Some("skipped")], U),
            (
                R::AllSuccess,
                &[Some("upstream_failed"), Some("success")],
                U,
            ),
            (R::AllSuccess, &[Some("running"), Some("restarting")], W),
            (R::AllSuccess, &[Some("queued"), Some("success")], W),
            // all_failed: removed counts as failure.
            (R::AllFailed, &[Some("failed"), Some("removed")], Y),
            (R::AllFailed, &[Some("upstream_failed")], Y),
            (R::AllFailed, &[Some("skipped")], S),
            (R::AllFailed, &[Some("success"), Some("failed")], S),
            (R::AllFailed, &[Some("failed"), Some("running")], W),
            // all_done: every terminal state, including removed.
            (R::AllDone, &[Some("success"), Some("failed")], Y),
            (R::AllDone, &[Some("removed"), Some("skipped")], Y),
            (
                R::AllDone,
                &[Some("upstream_failed"), Some("restarting")],
                W,
            ),
            // one_success.
            (R::OneSuccess, &[Some("success"), Some("failed")], Y),
            (R::OneSuccess, &[Some("skipped")], S),
            (R::OneSuccess, &[Some("upstream_failed")], U),
            (R::OneSuccess, &[Some("removed")], U),
            (R::OneSuccess, &[Some("running")], W),
            // one_failed: upstream_failed counts as a failure.
            (R::OneFailed, &[Some("failed"), Some("running")], Y),
            (R::OneFailed, &[Some("upstream_failed"), Some("running")], Y),
            (R::OneFailed, &[Some("success"), Some("skipped")], S),
            (R::OneFailed, &[Some("success"), Some("running")], W),
            // one_done: only success/failed count as done here.
            (R::OneDone, &[Some("failed"), Some("skipped")], Y),
            (R::OneDone, &[Some("upstream_failed"), Some("skipped")], S),
            (R::OneDone, &[Some("skipped"), Some("running")], W),
            // none_failed: success, skipped and removed all pass.
            (
                R::NoneFailed,
                &[Some("success"), Some("skipped"), Some("removed")],
                Y,
            ),
            (R::NoneFailed, &[Some("failed")], U),
            (R::NoneFailed, &[Some("running")], W),
            // none_failed_min_one_success.
            (
                R::NoneFailedMinOneSuccess,
                &[Some("success"), Some("skipped")],
                Y,
            ),
            (R::NoneFailedMinOneSuccess, &[Some("failed")], U),
            (R::NoneFailedMinOneSuccess, &[Some("skipped")], S),
            (
                R::NoneFailedMinOneSuccess,
                &[Some("skipped"), Some("running")],
                W,
            ),
            // none_skipped.
            (R::NoneSkipped, &[Some("success"), Some("failed")], Y),
            (R::NoneSkipped, &[Some("skipped")], S),
            (R::NoneSkipped, &[Some("success"), Some("running")], W),
            // all_skipped: removed is not skipped.
            (R::AllSkipped, &[Some("skipped"), Some("skipped")], Y),
            (R::AllSkipped, &[Some("skipped"), Some("removed")], W),
            (R::AllSkipped, &[Some("skipped"), Some("success")], S),
            // all_done_min_one_success: the write branch counts removed as done.
            (
                R::AllDoneMinOneSuccess,
                &[Some("success"), Some("failed")],
                Y,
            ),
            (
                R::AllDoneMinOneSuccess,
                &[Some("success"), Some("removed")],
                Y,
            ),
            (
                R::AllDoneMinOneSuccess,
                &[Some("removed"), Some("removed")],
                U,
            ),
            (
                R::AllDoneMinOneSuccess,
                &[Some("failed"), Some("removed")],
                U,
            ),
            (
                R::AllDoneMinOneSuccess,
                &[Some("skipped"), Some("success")],
                S,
            ),
            (
                R::AllDoneMinOneSuccess,
                &[Some("success"), Some("running")],
                W,
            ),
            // all_done_setup_success without setups is all_done.
            (
                R::AllDoneSetupSuccess,
                &[Some("success"), Some("failed")],
                Y,
            ),
            (
                R::AllDoneSetupSuccess,
                &[Some("success"), Some("running")],
                W,
            ),
            // always.
            (R::Always, &[Some("running")], Y),
            (R::Always, &[Some("failed"), Some("skipped")], Y),
        ];

        for (rule, upstream, expected) in cases {
            assert_eq!(evaluate(*rule, upstream), *expected, "{rule} {upstream:?}");
        }
    }

    #[test]
    fn all_done_setup_success_uses_setup_states() {
        let upstream = [Some("success"), Some("skipped")];
        let setups = [Some("skipped")];
        assert_eq!(
            evaluate_with_setups(TriggerRule::AllDoneSetupSuccess, &upstream, &setups),
            Verdict::Skipped
        );

        let upstream = [Some("success"), Some("failed")];
        let setups = [Some("success")];
        assert_eq!(
            evaluate_with_setups(TriggerRule::AllDoneSetupSuccess, &upstream, &setups),
            Verdict::Ready
        );

        let upstream = [Some("failed"), Some("failed")];
        let setups = [Some("failed")];
        assert_eq!(
            evaluate_with_setups(TriggerRule::AllDoneSetupSuccess, &upstream, &setups),
            Verdict::UpstreamFailed
        );
    }

    #[test]
    fn scheduleable_states_match_the_reference() {
        assert!(is_scheduleable(None));
        assert!(is_scheduleable(Some("up_for_retry")));
        assert!(is_scheduleable(Some("up_for_reschedule")));
        assert!(!is_scheduleable(Some("queued")));
        assert!(!is_scheduleable(Some("running")));
        assert!(!is_scheduleable(Some("success")));
    }

    #[test]
    fn retry_period_waits_until_the_deadline() {
        let mut ti = TiState::new(Some("up_for_retry"), TriggerRule::AllSuccess, now());
        ti.retry_at = Some(now() + chrono::Duration::hours(1));
        assert_eq!(is_ready(&ti, &[]), Ready::Waiting(Wait::RetryPeriod));

        ti.retry_at = Some(now() - chrono::Duration::seconds(1));
        assert_eq!(is_ready(&ti, &[]), Ready::Ready);

        ti.retry_at = Some(now());
        assert_eq!(is_ready(&ti, &[]), Ready::Waiting(Wait::RetryPeriod));

        ti.retry_at = None;
        assert_eq!(is_ready(&ti, &[]), Ready::Undecidable(Gap::RetryDeadline));

        let ti = TiState::new(Some("failed"), TriggerRule::AllSuccess, now());
        assert_eq!(is_ready(&ti, &[]), Ready::Ready);
    }

    #[test]
    fn previous_run_follows_depends_on_past() {
        fn ready_with(
            depends_on_past: bool,
            ignore_first: bool,
            previous: Option<&PreviousRun<'_>>,
        ) -> Ready {
            let mut ti = TiState::new(None, TriggerRule::AllSuccess, now());
            ti.depends_on_past = depends_on_past;
            ti.ignore_first_depends_on_past = ignore_first;
            ti.previous_run = previous;
            is_ready(&ti, &[])
        }

        assert_eq!(ready_with(false, false, None), Ready::Ready);

        let success = PreviousRun {
            task_state: Some("success"),
            downstream_state: None,
        };
        assert_eq!(ready_with(true, false, Some(&success)), Ready::Ready);

        for state in ["failed", "running", "removed"] {
            let previous = PreviousRun {
                task_state: Some(state),
                downstream_state: None,
            };
            assert_eq!(
                ready_with(true, false, Some(&previous)),
                Ready::Waiting(Wait::PreviousRun),
                "{state}"
            );
        }

        let skipped = PreviousRun {
            task_state: Some("skipped"),
            downstream_state: None,
        };
        assert_eq!(ready_with(true, false, Some(&skipped)), Ready::Ready);

        let no_instance = PreviousRun {
            task_state: None,
            downstream_state: None,
        };
        assert_eq!(
            ready_with(true, false, Some(&no_instance)),
            Ready::Waiting(Wait::PreviousRun)
        );
        assert_eq!(
            ready_with(true, true, Some(&no_instance)),
            Ready::Undecidable(Gap::FirstDependsOnPast)
        );

        assert_eq!(ready_with(true, false, None), Ready::Ready);
    }

    #[test]
    fn wait_for_downstream_checks_the_previous_downstream() {
        fn ready_with(previous: &PreviousRun<'_>) -> Ready {
            let mut ti = TiState::new(None, TriggerRule::AllSuccess, now());
            ti.depends_on_past = true;
            ti.wait_for_downstream = true;
            ti.previous_run = Some(previous);
            is_ready(&ti, &[])
        }

        let success = PreviousRun {
            task_state: Some("success"),
            downstream_state: Some("success"),
        };
        assert_eq!(ready_with(&success), Ready::Ready);

        let skipped = PreviousRun {
            task_state: Some("success"),
            downstream_state: Some("skipped"),
        };
        assert_eq!(ready_with(&skipped), Ready::Ready);

        let failed = PreviousRun {
            task_state: Some("success"),
            downstream_state: Some("failed"),
        };
        assert_eq!(ready_with(&failed), Ready::Waiting(Wait::PreviousRun));
    }

    #[test]
    fn skip_decision_and_gaps() {
        let mut ti = TiState::new(None, TriggerRule::AllSuccess, now());
        ti.skip = SkipDecision::Skip { parent: "branch" };
        assert_eq!(is_ready(&ti, &[]), Ready::Skipped);

        ti.skip = SkipDecision::Unknown;
        assert_eq!(is_ready(&ti, &[]), Ready::Undecidable(Gap::SkipXcom));

        let mut ti = TiState::new(None, TriggerRule::AllSuccess, now());
        ti.skip = SkipDecision::NotSkipped;
        ti.indirect_setups = true;
        assert_eq!(is_ready(&ti, &[]), Ready::Undecidable(Gap::IndirectSetups));
    }

    #[test]
    fn teardown_scope_only_waits_after_the_rule_passes() {
        let mut ti = TiState::new(None, TriggerRule::AllSuccess, now());
        ti.teardown_scope_pending = true;
        let upstream = vec![("a".to_string(), Some("success"))];
        assert_eq!(
            is_ready(&ti, &upstream),
            Ready::Waiting(Wait::TeardownScope)
        );

        let upstream = vec![("a".to_string(), Some("running"))];
        assert_eq!(is_ready(&ti, &upstream), Ready::Waiting(Wait::TriggerRule));
    }

    #[test]
    fn setup_states_are_read_from_the_upstream_slice() {
        let mut ti = TiState::new(None, TriggerRule::AllDoneSetupSuccess, now());
        ti.upstream_setups = &["setup"];
        let upstream = vec![
            ("work".to_string(), Some("success")),
            ("setup".to_string(), Some("skipped")),
        ];
        assert_eq!(is_ready(&ti, &upstream), Ready::Skipped);

        let upstream = vec![
            ("work".to_string(), Some("failed")),
            ("setup".to_string(), Some("success")),
        ];
        assert_eq!(is_ready(&ti, &upstream), Ready::Ready);
    }

    #[test]
    fn trigger_rule_writes_win_over_a_waiting_previous_run() {
        let mut ti = TiState::new(None, TriggerRule::AllSuccess, now());
        ti.depends_on_past = true;
        let previous = PreviousRun {
            task_state: Some("failed"),
            downstream_state: None,
        };
        ti.previous_run = Some(&previous);

        let upstream = vec![("a".to_string(), Some("failed"))];
        assert_eq!(is_ready(&ti, &upstream), Ready::UpstreamFailed);

        let upstream = vec![("a".to_string(), Some("running"))];
        assert_eq!(is_ready(&ti, &upstream), Ready::Waiting(Wait::PreviousRun));
    }

    #[test]
    fn trigger_rule_verdicts_map_to_ready() {
        let ti = TiState::new(None, TriggerRule::AllSuccess, now());
        let upstream = vec![("a".to_string(), Some("failed"))];
        assert_eq!(is_ready(&ti, &upstream), Ready::UpstreamFailed);

        let upstream = vec![("a".to_string(), Some("skipped"))];
        assert_eq!(is_ready(&ti, &upstream), Ready::Skipped);
    }
}
