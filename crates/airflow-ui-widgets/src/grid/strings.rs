//! Grid labels resolved once per render with the FND-03 i18n resolver.
//!
//! Creating an [`I18n`] per cell would rebuild the plural rules and number formatter for every
//! run bar and task cell, so the grid resolves all labels once and passes them down as strings.

use std::collections::BTreeMap;

use airflow_ui_i18n::{I18n, TranslateArgs};

/// Every run state and task state the grid can render.
const STATES: [&str; 16] = [
    "queued",
    "running",
    "success",
    "failed",
    "skipped",
    "upstream_failed",
    "up_for_retry",
    "up_for_reschedule",
    "restarting",
    "deferred",
    "awaiting_input",
    "scheduled",
    "removed",
    "active",
    "none",
    "no_status",
];

/// The run types of the legend (`RunTypeLegend.tsx:28-34`).
pub const LEGEND_RUN_TYPES: [&str; 6] = [
    "scheduled",
    "manual",
    "operator_triggered",
    "backfill",
    "asset_triggered",
    "asset_materialization",
];

/// Translated grid labels, built from one locale.
#[derive(Debug, Clone, PartialEq)]
pub struct GridStrings {
    /// The normalized locale.
    pub language: String,
    state_labels: BTreeMap<String, String>,
    run_type_labels: BTreeMap<String, String>,
    /// "Newer runs".
    pub newer_runs: String,
    /// "Older runs".
    pub older_runs: String,
    /// "Reset to latest".
    pub reset_to_latest: String,
    /// "Toggle group".
    pub toggle_group: String,
    /// "Run Type Legend".
    pub run_type_legend: String,
    /// "Task ID".
    pub task_id: String,
    /// "Run ID".
    pub run_id: String,
    /// "State".
    pub state: String,
    /// "Duration".
    pub duration: String,
    /// "Start Date".
    pub start_date: String,
    /// "End Date".
    pub end_date: String,
    /// "No Status".
    pub no_status: String,
    /// "Iterations run".
    pub loop_iterations: String,
    /// "Retry At".
    pub retry_at: String,
    /// "Bundle Version".
    pub bundle_version: String,
}

impl GridStrings {
    /// Resolves every label for `language` (an unsupported tag falls back to English).
    pub fn new(language: &str) -> Self {
        let i18n = I18n::new(language);
        let mut state_labels = BTreeMap::new();
        for state in STATES {
            let key = if state == "no_status" {
                "states.no_status".to_string()
            } else {
                format!("states.{state}")
            };
            state_labels.insert(
                state.to_string(),
                i18n.t("common", &key, &TranslateArgs::new()),
            );
        }
        let mut run_type_labels = BTreeMap::new();
        for run_type in LEGEND_RUN_TYPES {
            run_type_labels.insert(
                run_type.to_string(),
                i18n.t(
                    "common",
                    &format!("runTypes.{run_type}"),
                    &TranslateArgs::new(),
                ),
            );
        }
        Self {
            language: i18n.language().to_string(),
            state_labels,
            run_type_labels,
            newer_runs: i18n.t("dag", "grid.buttons.newerRuns", &TranslateArgs::new()),
            older_runs: i18n.t("dag", "grid.buttons.olderRuns", &TranslateArgs::new()),
            reset_to_latest: i18n.t("dag", "grid.buttons.resetToLatest", &TranslateArgs::new()),
            toggle_group: i18n.t("dag", "grid.buttons.toggleGroup", &TranslateArgs::new()),
            run_type_legend: i18n.t("dag", "grid.runTypeLegend", &TranslateArgs::new()),
            task_id: i18n.t("common", "taskId", &TranslateArgs::new()),
            run_id: i18n.t("common", "runId", &TranslateArgs::new()),
            state: i18n.t("common", "state", &TranslateArgs::new()),
            duration: i18n.t("common", "duration", &TranslateArgs::new()),
            start_date: i18n.t("common", "startDate", &TranslateArgs::new()),
            end_date: i18n.t("common", "endDate", &TranslateArgs::new()),
            no_status: i18n.t("common", "states.no_status", &TranslateArgs::new()),
            loop_iterations: i18n.t(
                "common",
                "taskInstance.loopIterations",
                &TranslateArgs::new(),
            ),
            retry_at: i18n.t("common", "taskInstance.retryAt", &TranslateArgs::new()),
            bundle_version: i18n.t(
                "components",
                "versionDetails.bundleVersion",
                &TranslateArgs::new(),
            ),
        }
    }

    /// The label for a state, with `None` and `none` both reading "No Status".
    pub fn state(&self, state: Option<&str>) -> String {
        match state {
            None | Some("") | Some("none") => self.no_status.clone(),
            Some(state) => self
                .state_labels
                .get(state)
                .cloned()
                .unwrap_or_else(|| state.to_string()),
        }
    }

    /// The label for a run type.
    pub fn run_type(&self, run_type: &str) -> String {
        self.run_type_labels
            .get(run_type)
            .cloned()
            .unwrap_or_else(|| run_type.to_string())
    }

    /// The legend entries in declaration order.
    pub fn legend(&self) -> Vec<(String, String)> {
        LEGEND_RUN_TYPES
            .iter()
            .map(|run_type| (run_type.to_string(), self.run_type(run_type)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_the_grid_labels_and_states() {
        let strings = GridStrings::new("en");
        assert_eq!(strings.newer_runs, "Newer runs");
        assert_eq!(strings.older_runs, "Older runs");
        assert_eq!(strings.reset_to_latest, "Reset to latest");
        assert_eq!(strings.toggle_group, "Toggle group");
        assert_eq!(strings.run_type_legend, "Run Type Legend");
        assert_eq!(strings.state(Some("failed")), "Failed");
        assert_eq!(strings.state(None), "No Status");
        assert_eq!(strings.state(Some("none")), "No Status");
        assert_eq!(strings.run_type("manual"), "Manual");
        assert_eq!(strings.run_type("operator_triggered"), "Operator Triggered");
        assert_eq!(strings.legend().len(), 6);
        let legend_ids: Vec<String> = strings
            .legend()
            .into_iter()
            .map(|(run_type, _)| run_type)
            .collect();
        assert_eq!(
            legend_ids,
            LEGEND_RUN_TYPES
                .iter()
                .map(|run_type| (*run_type).to_string())
                .collect::<Vec<_>>()
        );
        for run_type in airflow_ui_kit::RunType::ALL {
            assert!(
                LEGEND_RUN_TYPES.contains(&run_type.as_str()),
                "legend is missing {}",
                run_type.as_str()
            );
        }
    }

    #[test]
    fn unsupported_locale_falls_back_to_english() {
        let strings = GridStrings::new("xx");
        assert_eq!(strings.language, "en");
        assert_eq!(strings.newer_runs, "Newer runs");
    }

    #[test]
    fn translates_a_supported_locale() {
        let strings = GridStrings::new("pt");
        assert_eq!(strings.state(Some("success")), "Sucesso");
    }
}
