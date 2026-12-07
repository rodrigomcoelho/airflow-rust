//! Task-instance state merged into the graph after layout.
//!
//! Upstream merges the Grid TI summaries into the React Flow nodes after ELK runs, so streaming
//! state updates never re-layout the graph (`layouts/Details/Graph/Graph.tsx:142-155`). This
//! module is that merge for the SVG renderer: the panel reads the buffered `ti_summaries` and
//! maps each node id to its state and child-state counts. The server layout stays state-free.

use std::collections::BTreeMap;

use airflow_ui_api::dto::grid::GridTaskInstanceSummary;

/// Task-instance state of one graph node for the selected Dag run.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NodeState {
    /// Dominant state (`LightGridTaskInstanceSummary.state`); `None` without a task instance.
    pub state: Option<String>,
    /// Per-state task-instance counts of a mapped task or a collapsed group.
    pub child_states: BTreeMap<String, i64>,
}

impl NodeState {
    /// Maps the summaries of one run by node id.
    ///
    /// The Grid stream already aggregates task groups, so a group node keeps the counts of its
    /// subtree without walking the structure again.
    pub fn by_task_id(summaries: &[GridTaskInstanceSummary]) -> BTreeMap<String, Self> {
        summaries
            .iter()
            .map(|summary| {
                (
                    summary.task_id.clone(),
                    Self {
                        state: summary.state.clone(),
                        child_states: summary.child_states.clone().unwrap_or_default(),
                    },
                )
            })
            .collect()
    }

    /// The node border/minimap color of the dominant state.
    pub fn color(&self) -> Option<String> {
        self.state.as_deref().map(state_color)
    }

    /// Child states with a positive count, highest display priority first
    /// (`utils/stateUtils.ts:STATE_PRIORITY`).
    pub fn sorted_child_states(&self) -> Vec<(&str, i64)> {
        let mut entries: Vec<(&str, i64)> = self
            .child_states
            .iter()
            .filter(|(_, count)| **count > 0)
            .map(|(state, count)| (state.as_str(), *count))
            .collect();
        entries.sort_by_key(|(state, _)| {
            STATE_PRIORITY
                .iter()
                .position(|candidate| candidate == state)
                .unwrap_or(STATE_PRIORITY.len())
        });
        entries
    }
}

/// `STATE_PRIORITY` from `utils/stateUtils.ts`: failures, active, pending, terminal.
pub const STATE_PRIORITY: [&str; 13] = [
    "failed",
    "upstream_failed",
    "up_for_retry",
    "up_for_reschedule",
    "running",
    "restarting",
    "deferred",
    "awaiting_input",
    "queued",
    "scheduled",
    "success",
    "skipped",
    "removed",
];

/// The Chakra state token as a CSS variable (`StateBadge`/`SegmentedStateBar`).
pub fn state_color(state: &str) -> String {
    format!("var(--chakra-colors-{state}-solid)")
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::dto::grid::GridTaskInstanceSummary;

    fn summary(task_id: &str, state: Option<&str>) -> GridTaskInstanceSummary {
        GridTaskInstanceSummary {
            task_id: task_id.into(),
            task_display_name: task_id.into(),
            state: state.map(str::to_string),
            child_states: None,
            min_start_date: None,
            max_end_date: None,
            dag_version_number: None,
            has_note: false,
            loop_iterations_count: None,
            latest_region_id: None,
            latest_region_index: None,
            retry_at: None,
        }
    }

    #[test]
    fn summaries_keep_the_group_counts_and_skip_missing_states() {
        let states = NodeState::by_task_id(&[
            GridTaskInstanceSummary {
                child_states: Some(BTreeMap::from([
                    ("success".to_string(), 2),
                    ("failed".to_string(), 1),
                ])),
                ..summary("group", Some("failed"))
            },
            summary("plain", None),
        ]);

        let group = states.get("group").unwrap();
        assert_eq!(group.state.as_deref(), Some("failed"));
        assert_eq!(group.sorted_child_states(), [("failed", 1), ("success", 2)]);
        assert_eq!(
            group.color().as_deref(),
            Some("var(--chakra-colors-failed-solid)")
        );
        assert_eq!(states.get("plain").unwrap().color(), None);
    }

    #[test]
    fn zero_counts_are_hidden_and_states_sort_by_priority() {
        let state = NodeState {
            state: Some("running".into()),
            child_states: BTreeMap::from([
                ("success".to_string(), 3),
                ("queued".to_string(), 0),
                ("running".to_string(), 2),
                ("upstream_failed".to_string(), 1),
            ]),
        };
        assert_eq!(
            state.sorted_child_states(),
            [("upstream_failed", 1), ("running", 2), ("success", 3)]
        );
    }
}
