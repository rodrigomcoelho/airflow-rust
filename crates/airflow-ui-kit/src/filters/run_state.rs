//! The unified Run state pill's composite value and its URL projection.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/runStateParams.ts`.
//! One pill writes up to three pre-existing params:
//!
//! - `latest` → `last_dag_run_state` (match the latest run only);
//! - a time lookback (24/168/720) → `dag_run_state` + `dag_run_state_within_hours`;
//! - `any` → `dag_run_state` with no time bound.
//!
//! The latest-run param wins when both state params are present, matching the
//! list endpoint.

use airflow_ui_api::{QueryKey, QueryParams};

use super::types::{FilterOption, FilterValue};

/// How far back a run-state match looks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RunStateLookback {
    /// The Dag's latest run only.
    #[default]
    Latest,
    /// Any run in the last 24 hours.
    Last24Hours,
    /// Any run in the last 7 days.
    Last7Days,
    /// Any run in the last 30 days.
    Last30Days,
    /// The whole run history.
    AnyTime,
}

impl RunStateLookback {
    /// Time-bounded choices, in the order upstream declares them.
    pub const TIME_LOOKBACKS: &'static [RunStateLookback] = &[
        RunStateLookback::Last24Hours,
        RunStateLookback::Last7Days,
        RunStateLookback::Last30Days,
    ];

    /// Every choice, in the order the lookback select renders.
    pub const ALL: &'static [RunStateLookback] = &[
        RunStateLookback::Latest,
        RunStateLookback::Last24Hours,
        RunStateLookback::Last7Days,
        RunStateLookback::Last30Days,
        RunStateLookback::AnyTime,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Latest => "latest",
            Self::Last24Hours => "24",
            Self::Last7Days => "168",
            Self::Last30Days => "720",
            Self::AnyTime => "any",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "latest" => Some(Self::Latest),
            "24" => Some(Self::Last24Hours),
            "168" => Some(Self::Last7Days),
            "720" => Some(Self::Last30Days),
            "any" => Some(Self::AnyTime),
            _ => None,
        }
    }

    pub const fn is_time_bounded(self) -> bool {
        matches!(self, Self::Last24Hours | Self::Last7Days | Self::Last30Days)
    }

    /// English fallback label; the app passes translated lookbacks through
    /// [`super::FilterConfig::with_lookbacks`].
    pub const fn label(self) -> &'static str {
        match self {
            Self::Latest => "Latest run",
            Self::Last24Hours => "Last 24 hours",
            Self::Last7Days => "Last 7 days",
            Self::Last30Days => "Last 30 days",
            Self::AnyTime => "Any time",
        }
    }

    pub fn all_options() -> Vec<FilterOption> {
        Self::ALL
            .iter()
            .map(|lookback| FilterOption::new(lookback.label(), lookback.as_str()))
            .collect()
    }
}

/// The pill value behind [`FilterValue::Composite`]: one state and one lookback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunStateValue {
    pub state: String,
    pub lookback: RunStateLookback,
}

impl RunStateValue {
    pub fn new(state: impl Into<String>, lookback: RunStateLookback) -> Self {
        Self {
            state: state.into(),
            lookback,
        }
    }
}

impl From<RunStateValue> for FilterValue {
    fn from(value: RunStateValue) -> Self {
        let mut composite = super::types::CompositeValue::new();
        composite.insert("state".to_string(), value.state);
        composite.insert("lookback".to_string(), value.lookback.as_str().to_string());
        FilterValue::Composite(composite)
    }
}

impl TryFrom<&FilterValue> for RunStateValue {
    type Error = ();

    fn try_from(value: &FilterValue) -> Result<Self, Self::Error> {
        let composite = value.as_composite().ok_or(())?;
        let state = composite
            .get("state")
            .filter(|state| !state.is_empty())
            .ok_or(())?;
        let lookback = composite
            .get("lookback")
            .and_then(|lookback| RunStateLookback::parse(lookback))
            .unwrap_or_default();
        Ok(Self::new(state.clone(), lookback))
    }
}

/// The display half of a run-state value: the state text without a lookback.
pub fn run_state_parts(value: Option<&FilterValue>) -> Option<(String, RunStateLookback)> {
    let value = value.and_then(|value| RunStateValue::try_from(value).ok())?;
    Some((value.state, value.lookback))
}

/// `runStateToSearchParams`: every managed param is enumerated so removing the
/// pill clears all three.
pub fn run_state_to_search_params(value: Option<&FilterValue>) -> Vec<(QueryKey, Option<String>)> {
    let selection = value.and_then(|value| RunStateValue::try_from(value).ok());
    let latest = selection
        .as_ref()
        .is_some_and(|value| value.lookback == RunStateLookback::Latest);
    let time_bounded = selection
        .as_ref()
        .is_some_and(|value| value.lookback.is_time_bounded());

    vec![
        (
            QueryKey::DagRunState,
            selection
                .as_ref()
                .filter(|_| !latest)
                .map(|value| value.state.clone()),
        ),
        (
            QueryKey::DagRunStateWithinHours,
            selection
                .as_ref()
                .filter(|_| time_bounded)
                .map(|value| value.lookback.as_str().to_string()),
        ),
        (
            QueryKey::LastDagRunState,
            selection
                .as_ref()
                .filter(|_| latest)
                .map(|value| value.state.clone()),
        ),
    ]
}

/// `runStateFromSearchParams`: latest-run wins, an unknown `within_hours`
/// falls back to `any`, and no state means no pill.
pub fn run_state_from_search_params(params: &QueryParams) -> Option<FilterValue> {
    let last_run_state = params
        .get(QueryKey::LastDagRunState)
        .filter(|value| !value.is_empty());
    let any_run_state = params
        .get(QueryKey::DagRunState)
        .filter(|value| !value.is_empty());
    let within_hours = params.get(QueryKey::DagRunStateWithinHours);

    if let Some(state) = last_run_state {
        return Some(RunStateValue::new(state, RunStateLookback::Latest).into());
    }

    let state = any_run_state?;
    let lookback = within_hours
        .and_then(RunStateLookback::parse)
        .filter(|lookback| lookback.is_time_bounded())
        .unwrap_or(RunStateLookback::AnyTime);

    Some(RunStateValue::new(state, lookback).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(raw: &str) -> QueryParams {
        QueryParams::parse(raw)
    }

    #[test]
    fn latest_writes_only_the_latest_run_param() {
        let value: FilterValue = RunStateValue::new("failed", RunStateLookback::Latest).into();
        assert_eq!(
            run_state_to_search_params(Some(&value)),
            vec![
                (QueryKey::DagRunState, None),
                (QueryKey::DagRunStateWithinHours, None),
                (QueryKey::LastDagRunState, Some("failed".to_string())),
            ]
        );
    }

    #[test]
    fn any_writes_only_the_any_run_param() {
        let value: FilterValue = RunStateValue::new("failed", RunStateLookback::AnyTime).into();
        assert_eq!(
            run_state_to_search_params(Some(&value)),
            vec![
                (QueryKey::DagRunState, Some("failed".to_string())),
                (QueryKey::DagRunStateWithinHours, None),
                (QueryKey::LastDagRunState, None),
            ]
        );
    }

    #[test]
    fn time_lookbacks_write_the_bound() {
        let value: FilterValue = RunStateValue::new("failed", RunStateLookback::Last7Days).into();
        assert_eq!(
            run_state_to_search_params(Some(&value)),
            vec![
                (QueryKey::DagRunState, Some("failed".to_string())),
                (QueryKey::DagRunStateWithinHours, Some("168".to_string())),
                (QueryKey::LastDagRunState, None),
            ]
        );
    }

    #[test]
    fn removing_the_pill_clears_every_param() {
        assert_eq!(
            run_state_to_search_params(None),
            vec![
                (QueryKey::DagRunState, None),
                (QueryKey::DagRunStateWithinHours, None),
                (QueryKey::LastDagRunState, None),
            ]
        );
    }

    #[test]
    fn reads_latest_and_any() {
        assert_eq!(
            run_state_from_search_params(&params("last_dag_run_state=failed")),
            Some(RunStateValue::new("failed", RunStateLookback::Latest).into())
        );
        assert_eq!(
            run_state_from_search_params(&params("dag_run_state=failed")),
            Some(RunStateValue::new("failed", RunStateLookback::AnyTime).into())
        );
    }

    #[test]
    fn reads_known_time_bounds_and_falls_back_for_unknown_ones() {
        for (bound, lookback) in [
            ("24", RunStateLookback::Last24Hours),
            ("168", RunStateLookback::Last7Days),
            ("720", RunStateLookback::Last30Days),
        ] {
            assert_eq!(
                run_state_from_search_params(&params(&format!(
                    "dag_run_state=failed&dag_run_state_within_hours={bound}"
                ))),
                Some(RunStateValue::new("failed", lookback).into())
            );
        }
        for bound in ["48", "-5", "abc", ""] {
            assert_eq!(
                run_state_from_search_params(&params(&format!(
                    "dag_run_state=failed&dag_run_state_within_hours={bound}"
                ))),
                Some(RunStateValue::new("failed", RunStateLookback::AnyTime).into())
            );
        }
    }

    #[test]
    fn latest_param_wins_when_both_states_are_present() {
        assert_eq!(
            run_state_from_search_params(&params(
                "last_dag_run_state=success&dag_run_state=failed"
            )),
            Some(RunStateValue::new("success", RunStateLookback::Latest).into())
        );
    }

    #[test]
    fn a_bound_without_a_state_is_not_a_pill() {
        assert_eq!(
            run_state_from_search_params(&params("dag_run_state_within_hours=24")),
            None
        );
    }
}
