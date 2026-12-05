//! The auto-refresh state machine.
//!
//! The React UI has one primitive, `useAutoRefresh` (`utils/query.ts:22-57`), and each page
//! scales it with a query-specific predicate. This module ports the arithmetic without the
//! DAG-fetching hooks: a page already owns its DAG/run data, so it passes the booleans the
//! upstream predicate reads.
//!
//! Upstream rules, in the order they are applied:
//! - `[api] auto_refresh_interval` is in seconds; `undefined` or `0` turns polling off.
//! - A paused DAG turns polling off (`utils/query.ts:61-65`).
//! - While no run is pending the interval is multiplied by 10 (`utils/query.ts:52-56`,
//!   `queries/useDags.tsx:102-111`, `queries/useDagRunStateCounts.tsx:44`).
//! - Grid, logs and loop summaries poll only while a run is pending
//!   (`queries/useGridRuns.ts:85-87`, `queries/useLogs.tsx:365-369`,
//!   `queries/useLoopSummary.ts:46`).
//! - `refreshOnNewDagRuns` falls back to 5 s when the config value is falsy
//!   (`queries/useRefreshOnNewDagRuns.ts:37-50`).
//! - Dag bundle pages floor the interval at 10 s (`queries/useDagBundleRefetchInterval.ts:23-38`).
//! - Deadlines stop polling only when every deadline in the result set is missed
//!   (`queries/useDeadlines.ts:44-51`).

use std::rc::Rc;
use std::time::Duration;

type IntervalPredicate<T> = Rc<dyn Fn(Option<&T>) -> Option<Duration>>;

/// A `refetchInterval` option: a fixed interval or a function of the query's data, mirroring
/// TanStack's `number | false | ((query) => number | false)`.
pub enum RefetchInterval<T> {
    Fixed(Duration),
    Dynamic(IntervalPredicate<T>),
}

impl<T> RefetchInterval<T> {
    /// A predicate over the current data, like the upstream arrow function.
    pub fn dynamic(predicate: impl Fn(Option<&T>) -> Option<Duration> + 'static) -> Self {
        Self::Dynamic(Rc::new(predicate))
    }

    /// Applies the predicate; `None` disables polling for this state.
    pub fn resolve(&self, data: Option<&T>) -> Option<Duration> {
        match self {
            Self::Fixed(interval) => Some(*interval),
            Self::Dynamic(predicate) => predicate(data),
        }
    }
}

/// `[api] auto_refresh_interval` as the UI sees it.
///
/// `None` is the config query's `undefined` (not loaded yet) and disables polling exactly like
/// the upstream hook; `Some(0)` is the operator's explicit "off".
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AutoRefresh {
    seconds: Option<u32>,
}

impl AutoRefresh {
    pub fn from_seconds(seconds: i64) -> Self {
        Self {
            seconds: u32::try_from(seconds).ok().filter(|seconds| *seconds > 0),
        }
    }

    pub fn seconds(self) -> Option<u32> {
        self.seconds
    }

    /// The base interval, or `None` when polling is off.
    pub fn base(self) -> Option<Duration> {
        self.seconds
            .map(|seconds| Duration::from_secs(seconds.into()))
    }

    /// `useAutoRefresh({})`: the base interval, unless the DAG is paused.
    pub fn while_running(self, paused: bool) -> Option<Duration> {
        if paused { None } else { self.base() }
    }

    /// `useAutoRefresh({ checkPendingRuns })`: ×10 when there is nothing pending.
    ///
    /// Used by the Dags list, the dashboard state counts and the deadline list.
    pub fn check_pending(
        self,
        check_pending_runs: bool,
        paused: bool,
        pending: bool,
    ) -> Option<Duration> {
        if paused {
            return None;
        }
        self.base().map(|base| {
            if !check_pending_runs || pending {
                base
            } else {
                base * 10
            }
        })
    }

    /// The Dags list/state-count predicate: fast while a run is pending or a Dag is draining,
    /// ten times slower otherwise.
    pub fn pending_or_slow(self, has_pending_or_draining: bool) -> Option<Duration> {
        self.base().map(|base| {
            if has_pending_or_draining {
                base
            } else {
                base * 10
            }
        })
    }

    /// Grid/logs/loop summaries: only poll while the run is pending.
    pub fn only_while_pending(self, pending: bool) -> Option<Duration> {
        pending.then(|| self.base()).flatten()
    }

    /// `useRefreshOnNewDagRuns`: 5 s when `auto_refresh_interval` is falsy or unset.
    pub fn new_dag_runs(self, paused: bool, has_pending_runs: bool) -> Option<Duration> {
        if paused || has_pending_runs {
            return None;
        }
        Some(self.base().unwrap_or(Duration::from_secs(5)))
    }

    /// `useDagBundleRefetchInterval`: a 10 s floor, still off when the operator turned polling
    /// off.
    pub fn dag_bundles(self) -> Option<Duration> {
        self.base().map(|base| base.max(Duration::from_secs(10)))
    }

    /// `useDeadlines`: polling continues until every deadline in the result set is missed.
    pub fn deadlines(self, all_missed: bool) -> Option<Duration> {
        if all_missed { None } else { self.base() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auto(seconds: i64) -> AutoRefresh {
        AutoRefresh::from_seconds(seconds)
    }

    #[test]
    fn unset_and_zero_disable_polling() {
        assert_eq!(AutoRefresh::default().base(), None);
        assert_eq!(auto(0).base(), None);
        assert_eq!(auto(-3).base(), None);
        assert_eq!(auto(3).base(), Some(Duration::from_secs(3)));
    }

    #[test]
    fn a_paused_dag_stops_polling() {
        assert_eq!(auto(3).while_running(true), None);
        assert_eq!(auto(3).while_running(false), Some(Duration::from_secs(3)));
    }

    #[test]
    fn pending_runs_use_the_base_interval_and_quiet_periods_are_ten_times_slower() {
        assert_eq!(
            auto(3).check_pending(true, false, true),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            auto(3).check_pending(true, false, false),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            auto(3).check_pending(false, false, false),
            Some(Duration::from_secs(3))
        );
        assert_eq!(auto(3).check_pending(true, true, true), None);
    }

    #[test]
    fn the_dags_list_slows_down_when_nothing_is_moving() {
        assert_eq!(auto(3).pending_or_slow(true), Some(Duration::from_secs(3)));
        assert_eq!(
            auto(3).pending_or_slow(false),
            Some(Duration::from_secs(30))
        );
        assert_eq!(auto(0).pending_or_slow(true), None);
    }

    #[test]
    fn grid_logs_and_loop_summaries_poll_only_while_pending() {
        assert_eq!(
            auto(3).only_while_pending(true),
            Some(Duration::from_secs(3))
        );
        assert_eq!(auto(3).only_while_pending(false), None);
    }

    #[test]
    fn refresh_on_new_dag_runs_defaults_to_five_seconds() {
        assert_eq!(
            AutoRefresh::default().new_dag_runs(false, false),
            Some(Duration::from_secs(5))
        );
        assert_eq!(
            auto(3).new_dag_runs(false, false),
            Some(Duration::from_secs(3))
        );
        assert_eq!(auto(3).new_dag_runs(true, false), None);
        assert_eq!(auto(3).new_dag_runs(false, true), None);
    }

    #[test]
    fn bundle_pages_never_poll_faster_than_ten_seconds() {
        assert_eq!(auto(3).dag_bundles(), Some(Duration::from_secs(10)));
        assert_eq!(auto(30).dag_bundles(), Some(Duration::from_secs(30)));
        assert_eq!(auto(0).dag_bundles(), None);
    }

    #[test]
    fn deadlines_stop_when_everything_is_missed() {
        assert_eq!(auto(3).deadlines(false), Some(Duration::from_secs(3)));
        assert_eq!(auto(3).deadlines(true), None);
    }

    #[test]
    fn a_dynamic_interval_reads_the_query_data() {
        let interval = RefetchInterval::dynamic(|data: Option<&u32>| {
            data.is_some_and(|value| *value > 0)
                .then_some(Duration::from_secs(3))
        });
        assert_eq!(interval.resolve(Some(&1)), Some(Duration::from_secs(3)));
        assert_eq!(interval.resolve(Some(&0)), None);
        assert_eq!(interval.resolve(None), None);
    }
}
