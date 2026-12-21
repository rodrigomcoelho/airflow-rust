//! Filter configs for the Dags list (`pages/DagsList/DagsFilters/DagsFilters.tsx`).
//!
//! The page exposes the filters the native BFF applies: paused state, run state, tags with the
//! match mode, owners, timetable type, favorite state and import-error state. `needs_review` is
//! left out until the HITL data lands: the BFF rejects it instead of silently dropping the choice,
//! and the capability gate keeps multi-team deployments on React (ADR-117).

use airflow_ui_api::{QueryKey, QueryParams};
#[cfg(test)]
use airflow_ui_kit::RunStateValue;
use airflow_ui_kit::{FilterConfig, FilterIcon, FilterOption, FilterValue, RunStateLookback};

use crate::shell::context::ShellContext;

use super::query::ADVANCED_SEARCH_KEY;

/// `pausedStateFromSearchParams` (`filters/pausedStateParams.ts`).
pub(crate) fn paused_from_params(params: &QueryParams) -> Option<FilterValue> {
    let scheduling = params.get(QueryKey::SchedulingState);
    if matches!(scheduling, Some("draining" | "active")) {
        return scheduling.map(FilterValue::text);
    }
    if scheduling == Some("paused") {
        return Some(FilterValue::text("paused"));
    }
    match params.get(QueryKey::Paused) {
        Some("true") => Some(FilterValue::text("paused")),
        Some("false") => Some(FilterValue::text("not_paused")),
        _ => None,
    }
}

/// `pausedStateToSearchParams`: the two URL params the pill owns.
pub(crate) fn paused_to_params(value: Option<&FilterValue>) -> Vec<(QueryKey, Option<String>)> {
    let value = value.and_then(FilterValue::as_text);
    let paused = match value {
        Some("paused") => Some("true".to_string()),
        Some("not_paused") => Some("false".to_string()),
        _ => None,
    };
    let scheduling = match value {
        Some("draining" | "active") => value.map(str::to_string),
        _ => None,
    };
    vec![
        (QueryKey::Paused, paused),
        (QueryKey::SchedulingState, scheduling),
    ]
}

/// The seven filter configs, in the order the Add Filter menu lists them.
pub(crate) fn filter_configs(shell: &ShellContext) -> Vec<FilterConfig> {
    let states: Vec<FilterOption> = ["success", "failed", "running", "queued"]
        .into_iter()
        .map(|state| {
            FilterOption::new(
                shell.t("common", &format!("states.{state}")),
                state.to_string(),
            )
        })
        .collect();

    vec![
        FilterConfig::select(
            QueryKey::Paused,
            shell.t("dags", "filters.pausedState"),
            vec![
                FilterOption::new(
                    shell.t("dags", "filters.paused.active"),
                    "not_paused".to_string(),
                ),
                FilterOption::new(
                    shell.t("dashboard", "stats.activeDags"),
                    "active".to_string(),
                ),
                FilterOption::new(shell.t("dags", "draining.label"), "draining".to_string()),
                FilterOption::new(
                    shell.t("dags", "filters.paused.paused"),
                    "paused".to_string(),
                ),
            ],
        )
        .with_icon(FilterIcon::Pause)
        .with_placeholder(shell.t("dags", "filters.pausedPlaceholder"))
        .with_search_params(paused_from_params, paused_to_params),
        FilterConfig::run_state(
            QueryKey::RunState,
            shell.t("dags", "filters.runState"),
            states,
        )
        .with_placeholder(shell.t("dags", "filters.runStatePlaceholder"))
        .with_lookbacks(lookbacks(shell)),
        FilterConfig::tags(QueryKey::Tags, shell.t("common", "dagDetails.tags"))
            .with_placeholder(shell.t("common", "table.tagPlaceholder")),
        FilterConfig::multi_select(
            QueryKey::Owners,
            shell.t("common", "dagDetails.owner"),
            Vec::new(),
        )
        .creatable()
        .with_icon(FilterIcon::User)
        .with_placeholder(shell.t("common", "table.ownerPlaceholder")),
        FilterConfig::multi_select(
            QueryKey::TimetableType,
            shell.t("dags", "filters.timetableType"),
            Vec::new(),
        )
        .creatable()
        .with_icon(FilterIcon::CalendarToday),
        FilterConfig::select(
            QueryKey::Favorite,
            shell.t("dags", "filters.favoriteState"),
            vec![
                FilterOption::new(
                    shell.t("dags", "filters.favorite.favorite"),
                    "true".to_string(),
                ),
                FilterOption::new(
                    shell.t("dags", "filters.favorite.unfavorite"),
                    "false".to_string(),
                ),
            ],
        )
        .with_icon(FilterIcon::Star)
        .with_placeholder(shell.t("dags", "filters.favoriteStatePlaceholder")),
        FilterConfig::select(
            QueryKey::HasImportErrors,
            shell.t("dags", "filters.hasImportErrors"),
            vec![
                FilterOption::new(shell.t("common", "yes"), "true"),
                FilterOption::new(shell.t("common", "no"), "false"),
            ],
        )
        .with_icon(FilterIcon::ErrorOutline),
    ]
}

fn lookbacks(shell: &ShellContext) -> Vec<FilterOption> {
    let key = |lookback: RunStateLookback| match lookback {
        RunStateLookback::Latest => "latestRun",
        RunStateLookback::Last24Hours => "last24Hours",
        RunStateLookback::Last7Days => "last7Days",
        RunStateLookback::Last30Days => "last30Days",
        RunStateLookback::AnyTime => "anyTime",
    };
    RunStateLookback::ALL
        .iter()
        .map(|lookback| {
            FilterOption::new(
                shell.t("common", &format!("timeRange.{}", key(*lookback))),
                lookback.as_str().to_string(),
            )
        })
        .collect()
}

/// `RunStateValue` from the URL, used by the projection tests.
#[cfg(test)]
pub(crate) fn run_state_value(params: &QueryParams) -> Option<RunStateValue> {
    let last = params
        .get(QueryKey::LastDagRunState)
        .filter(|value| !value.is_empty());
    if let Some(state) = last {
        return Some(RunStateValue::new(state, RunStateLookback::Latest));
    }
    let state = params
        .get(QueryKey::DagRunState)
        .filter(|value| !value.is_empty())?;
    let lookback = params
        .get(QueryKey::DagRunStateWithinHours)
        .and_then(RunStateLookback::parse)
        .filter(|lookback| lookback.is_time_bounded())
        .unwrap_or(RunStateLookback::AnyTime);
    Some(RunStateValue::new(state, lookback))
}

/// Whether the advanced-search toggle is explicitly on for the Dags search bar.
pub(crate) fn advanced_search_enabled(params: &QueryParams) -> bool {
    params.advanced_search(ADVANCED_SEARCH_KEY).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paused_pill_round_trips_every_choice() {
        for (url, value) in [
            ("paused=true", "paused"),
            ("paused=false", "not_paused"),
            ("scheduling_state=active", "active"),
            ("scheduling_state=draining", "draining"),
            ("scheduling_state=paused", "paused"),
        ] {
            let params = QueryParams::parse(url);
            let parsed = paused_from_params(&params).expect(url);
            assert_eq!(parsed.as_text(), Some(value));
        }
        let params = QueryParams::parse("paused=true&scheduling_state=draining");
        assert_eq!(
            paused_from_params(&params).unwrap().as_text(),
            Some("draining")
        );

        let writes = paused_to_params(Some(&FilterValue::text("not_paused")));
        assert_eq!(
            writes,
            [
                (QueryKey::Paused, Some("false".to_string())),
                (QueryKey::SchedulingState, None)
            ]
        );
    }

    #[test]
    fn run_state_reads_all_three_params() {
        let params = QueryParams::parse("last_dag_run_state=failed");
        assert_eq!(
            run_state_value(&params),
            Some(RunStateValue::new("failed", RunStateLookback::Latest))
        );
        let params = QueryParams::parse("dag_run_state=failed&dag_run_state_within_hours=168");
        assert_eq!(
            run_state_value(&params),
            Some(RunStateValue::new("failed", RunStateLookback::Last7Days))
        );
        let params = QueryParams::parse("dag_run_state=failed&dag_run_state_within_hours=nope");
        assert_eq!(
            run_state_value(&params),
            Some(RunStateValue::new("failed", RunStateLookback::AnyTime))
        );
        assert_eq!(run_state_value(&QueryParams::new()), None);
    }

    #[test]
    fn advanced_search_is_per_search_bar() {
        assert!(!advanced_search_enabled(&QueryParams::parse(
            "advanced_search=-dags"
        )));
        assert!(advanced_search_enabled(&QueryParams::parse(
            "advanced_search=dags"
        )));
        assert!(!advanced_search_enabled(&QueryParams::new()));
    }
}
