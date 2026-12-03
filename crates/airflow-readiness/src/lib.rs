//! Task-instance readiness, ported from Airflow 3.4.0.
//!
//! The scheduler calls these functions per task instance, in one scheduling
//! pass, to decide whether a row may be queued or must be written as
//! `upstream_failed`/`skipped`. The port keeps the reference's decision order
//! for the dependencies the scheduler evaluates with `flag_upstream_failed`:
//!
//! 1. `NotInRetryPeriodDep` (and the scheduler's early `retry_at` gate),
//! 2. `NotPreviouslySkippedDep`,
//! 3. `PrevDagrunDep`,
//! 4. the setup constraint of `TriggerRuleDep`,
//! 5. `TriggerRuleDep`'s direct relatives,
//! 6. the teardown-scope check.
//!
//! No database or session is involved: everything the reference reads from the
//! run is passed in. The reference evaluates the dependency set in an unordered
//! `frozenset`, so when two dependencies would write different states for the
//! same task instance the reference is nondeterministic; this port gives the
//! skip decision precedence over the trigger rule and documents that choice.
//! State writes from the trigger rule are reported even when `PrevDagrunDep`
//! also fails, because the reference runs every dependency.
//!
//! # Named gaps (v1)
//!
//! * `NotPreviouslySkippedDep` reads the `skipmixin_key` XCom payload written by
//!   branch/short-circuit/latest-only operators. The payload parser and its
//!   branch semantics are not ported: the caller must pass [`SkipDecision`], and
//!   [`SkipDecision::Unknown`] yields [`Ready::Undecidable`] instead of guessing.
//! * Indirect setups (a setup that is not a direct upstream) need the states of
//!   tasks outside the upstream set; [`TiState::indirect_setups`] yields
//!   [`Gap::IndirectSetups`]. The corpus has none.
//! * `UP_FOR_RETRY` without `retry_at` needs `end_date + retry_delay` to compute
//!   the deadline; the scheduler persists `retry_at` before evaluating deps, so
//!   a missing value yields [`Gap::RetryDeadline`].
//! * `ignore_first_depends_on_past` needs the existence of any earlier task
//!   instance; without that history it yields [`Gap::FirstDependsOnPast`].
//! * `ReadyToRescheduleDep` needs `task_reschedule` rows and is not modelled;
//!   an `up_for_reschedule` task instance passes these dependencies.
//! * Mapped tasks and regions are out of scope (ADR-031/032). `MappedTaskUpstreamDep`
//!   passes for every non-mapped task, so it needs no input here.

#![deny(unsafe_code)]

pub mod port;

pub use port::{
    ALL_RULES, Gap, PreviousRun, Ready, SkipDecision, TiState, TriggerRule, Verdict, Wait,
    evaluate, evaluate_with_setups, is_met, is_ready, is_scheduleable, parse_rule,
};
