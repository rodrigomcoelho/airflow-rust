//! Grid model helpers: tree flattening, run bars, pagination and version flags.
//!
//! Ports the pure parts of `layouts/Details/Grid/utils.ts` and
//! `useGridRunsWithVersionFlags.ts` from Apache Airflow 3.4.0, plus the pagination helpers of
//! `useGridPagination.ts` and the trigger for `DetailsLayout`'s run ceiling.

use std::collections::{BTreeMap, BTreeSet};

use airflow_ui_api::dto::grid::GridNode;
use airflow_ui_api::dto::grid::GridRun;

use super::constants::{BAR_HEIGHT, ROOT_FONT_SIZE_PX, TASK_NAME_COLUMN_MIN_WIDTH_PX, indent_px};

/// Which version changes the header renders (`VersionIndicatorOptions`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VersionIndicatorMode {
    /// No version indicator.
    None,
    /// Only Dag-version changes.
    DagVersion,
    /// Only bundle-version changes.
    BundleVersion,
    /// Both (`showVersionIndicatorOptions` default).
    #[default]
    All,
}

impl VersionIndicatorMode {
    /// Parse the value stored in the `showVersionIndicatorMode` setting.
    pub fn from_setting(value: &str) -> Self {
        match value {
            "none" => Self::None,
            "dag_version" => Self::DagVersion,
            "bundle_version" => Self::BundleVersion,
            _ => Self::All,
        }
    }

    /// Whether a Dag-version change is rendered.
    pub fn shows_dag_version(self) -> bool {
        matches!(self, Self::DagVersion | Self::All)
    }

    /// Whether a bundle-version change is rendered.
    pub fn shows_bundle_version(self) -> bool {
        matches!(self, Self::BundleVersion | Self::All)
    }
}

/// One flattened row of the grid. Mirrors `GridTask` in `utils.ts`.
#[derive(Debug, Clone, PartialEq)]
pub struct GridTask {
    /// The node this row renders.
    pub node: GridNode,
    /// Depth inside the task-group tree (root tasks are 0).
    pub depth: usize,
    /// A group row, whose children can be collapsed.
    pub is_group: bool,
    /// Whether this group is expanded (always false for a task).
    pub is_open: bool,
}

impl GridTask {
    /// The task or group id.
    pub fn id(&self) -> &str {
        &self.node.id
    }

    /// The display label.
    pub fn label(&self) -> &str {
        &self.node.label
    }

    /// Whether the node is mapped (including inherited mapped groups).
    pub fn is_mapped(&self) -> bool {
        self.node.is_mapped.unwrap_or(false)
    }
}

/// The result of [`flatten_nodes`]: rows plus every group id in the tree.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FlattenedGrid {
    /// Visible rows in render order.
    pub nodes: Vec<GridTask>,
    /// Every group id, open or closed (`allGroupIds`).
    pub all_group_ids: Vec<String>,
}

/// Flatten the task tree for the open groups, as `flattenNodes` does.
///
/// A group row is always emitted; its children follow only when the group id is in
/// `open_group_ids`. Group ids not present in the tree are ignored.
pub fn flatten_nodes(nodes: &[GridNode], open_group_ids: &[String]) -> FlattenedGrid {
    let open: BTreeSet<&str> = open_group_ids.iter().map(String::as_str).collect();
    let mut flat = FlattenedGrid::default();
    flatten_into(nodes, &open, 0, &mut flat);
    flat
}

fn flatten_into(nodes: &[GridNode], open: &BTreeSet<&str>, depth: usize, flat: &mut FlattenedGrid) {
    for node in nodes {
        let is_group = node.children.is_some();
        let is_open = is_group && open.contains(node.id.as_str());
        flat.nodes.push(GridTask {
            node: node.clone(),
            depth,
            is_group,
            is_open,
        });
        if let Some(children) = &node.children {
            flat.all_group_ids.push(node.id.clone());
            if is_open {
                flatten_into(children, open, depth + 1, flat);
            }
        }
    }
}

/// Width of the virtualized task-name column when the Gantt is shown.
///
/// Ports `estimateTaskNameColumnWidthPx` (`utils.ts`): the minimum is 200 px, the indent is
/// `(depth * 0.75 + 0.5)rem`, the grid uses a 14 px label (~8 px average glyph), mapped tasks add
/// six characters, setup/teardown four, and a group adds 28 px for the chevron.
pub fn estimate_task_name_column_width_px(nodes: &[GridTask]) -> f64 {
    let mut max = TASK_NAME_COLUMN_MIN_WIDTH_PX;
    for node in nodes {
        let label_chars = node.label().chars().count()
            + if node.is_mapped() { 6 } else { 0 }
            + if node.node.setup_teardown_type.is_some() {
                4
            } else {
                0
            };
        let text_px = label_chars as f64 * 8.0;
        let chevron_px = if node.is_group { 28.0 } else { 0.0 };
        let width = (indent_px(node.depth) + text_px + chevron_px + 16.0).ceil();
        max = max.max(width);
    }
    max
}

/// The largest run duration; 0 when no run has one (`Math.max` over the filtered durations).
pub fn max_run_duration(runs: &[GridRun]) -> f64 {
    runs.iter()
        .map(|run| run.duration)
        .filter(|duration| duration.is_finite())
        .fold(0.0, f64::max)
}

/// Height of one run bar in the header, `(duration / max) * BAR_HEIGHT` with the 14 px floor.
///
/// Upstream computes `(run.duration / max) * BAR_HEIGHT` and sets `minHeight="14px"`; a zero
/// maximum therefore falls back to the floor instead of `NaN`.
pub fn run_bar_height(duration: f64, max: f64) -> f64 {
    let raw = if max > 0.0 {
        (duration / max) * BAR_HEIGHT
    } else {
        0.0
    };
    raw.clamp(14.0, BAR_HEIGHT)
}

/// Pagination flags derived from the over-fetched page (`computePaginationState`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PaginationState {
    /// Offset is past zero.
    pub has_newer_runs: bool,
    /// The page was over-fetched, so at least one older run exists.
    pub has_older_runs: bool,
    /// The single latest run is not in the current page, so "reset to latest" is offered.
    pub latest_not_visible: bool,
}

/// Ports `computePaginationState`: `gridRuns` still contains the over-fetch (`limit + 1`).
pub fn compute_pagination_state(
    runs: Option<&[GridRun]>,
    latest_run_id: Option<&str>,
    limit: usize,
    offset: usize,
) -> PaginationState {
    PaginationState {
        has_newer_runs: offset > 0,
        has_older_runs: runs.is_some_and(|runs| runs.len() > limit),
        latest_not_visible: latest_run_id.is_some_and(|latest| {
            runs.is_some_and(|runs| !runs.iter().any(|run| run.run_id == latest))
        }),
    }
}

/// The "newer" handler's next offset (`Math.max(0, offset - limit)`).
pub fn newer_offset(offset: usize, limit: usize) -> usize {
    offset.saturating_sub(limit)
}

/// The "older" handler's next offset (`offset + limit`).
pub fn older_offset(offset: usize, limit: usize) -> usize {
    offset.saturating_add(limit)
}

/// Width of the right-edge spacer: 32 px while the newer/reset pager is visible.
pub fn scrollbar_spacer_width(has_newer_runs: bool, latest_not_visible: bool) -> f64 {
    if has_newer_runs || latest_not_visible {
        super::constants::SCROLLBAR_SPACER_WITH_PAGER_PX
    } else {
        super::constants::SCROLLBAR_SPACER_PX
    }
}

/// Whether the selected run is missing from the first page, so `DetailsLayout` must fetch it and
/// set the `run_after_lte` ceiling (`DetailsLayout.tsx:180-207`).
pub fn selected_run_missing_from_grid(
    selected_run_id: Option<&str>,
    has_date_filters: bool,
    ceiling_already_set: bool,
    initial_runs: Option<&[GridRun]>,
) -> bool {
    let (Some(selected), false, false, Some(runs)) = (
        selected_run_id,
        has_date_filters,
        ceiling_already_set,
        initial_runs,
    ) else {
        return false;
    };
    !runs.is_empty() && !runs.iter().any(|run| run.run_id == selected)
}

/// The ceiling value when the missing run resolved: its `run_after`.
pub fn run_ceiling(run: Option<&GridRun>) -> Option<String> {
    run.map(|run| run.run_after.clone())
}

/// A run plus its version-change flags (`GridRunWithVersionFlags`).
#[derive(Debug, Clone, PartialEq)]
pub struct GridRunWithVersionFlags {
    /// The run column.
    pub run: GridRun,
    /// The bundle version differs from the next (older) run.
    pub is_bundle_version_change: bool,
    /// The highest Dag version differs from the next (older) run.
    pub is_dag_version_change: bool,
}

/// The highest version number among a run's Dag versions (`getMaxVersionNumber`).
pub fn max_version_number(run: &GridRun) -> Option<i32> {
    run.dag_versions
        .last()
        .map(|version| version.version_number)
}

/// The bundle version of the highest Dag version (`getBundleVersion`).
pub fn bundle_version(run: &GridRun) -> Option<&str> {
    run.dag_versions
        .last()
        .and_then(|version| version.bundle_version.as_deref())
}

/// Ports `useGridRunsWithVersionFlags`.
///
/// A run and its next (older) entry both need a version for a change to be flagged; the newest
/// row therefore never carries a flag. Disabled modes flag nothing.
pub fn runs_with_version_flags(
    runs: &[GridRun],
    mode: VersionIndicatorMode,
) -> Vec<GridRunWithVersionFlags> {
    runs.iter()
        .enumerate()
        .map(|(index, run)| {
            if mode == VersionIndicatorMode::None {
                return GridRunWithVersionFlags {
                    run: run.clone(),
                    is_bundle_version_change: false,
                    is_dag_version_change: false,
                };
            }
            let next = runs.get(index + 1);
            let current_bundle = bundle_version(run);
            let next_bundle = next.and_then(bundle_version);
            let current_version = max_version_number(run);
            let next_version = next.and_then(max_version_number);
            GridRunWithVersionFlags {
                run: run.clone(),
                is_bundle_version_change: current_bundle.is_some()
                    && next_bundle.is_some()
                    && current_bundle != next_bundle,
                is_dag_version_change: current_version.is_some()
                    && next_version.is_some()
                    && current_version != next_version,
            }
        })
        .collect()
}

/// Task states ordered by `state_priority` (`common/parameters/misc.py:164-179`).
pub const STATE_PRIORITY: [&str; 15] = [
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
    "none",
    "success",
    "skipped",
    "removed",
    // A state outside the enum sorts last, like pydantic would reject it.
    "",
];

/// The aggregate state of a set of child states (`agg_state`).
pub fn aggregate_state(child_states: &BTreeMap<String, i64>) -> Option<String> {
    STATE_PRIORITY
        .iter()
        .find(|state| child_states.contains_key(**state))
        .map(|state| (*state).to_string())
        .or_else(|| child_states.keys().next().cloned())
}

/// Sorted child-state entries for the tooltip and the stacked back card.
pub fn sorted_state_entries(child_states: Option<&BTreeMap<String, i64>>) -> Vec<(String, i64)> {
    let Some(child_states) = child_states else {
        return Vec::new();
    };
    let mut entries: Vec<(String, i64)> = child_states
        .iter()
        .map(|(state, count)| (state.clone(), *count))
        .collect();
    entries.sort_by_key(|(state, _)| {
        STATE_PRIORITY
            .iter()
            .position(|candidate| candidate == state)
            .unwrap_or(STATE_PRIORITY.len())
    });
    entries
}

/// The back card state of a mapped/stacked cell: the first child state different from the front.
pub fn back_card_state(
    front_state: Option<&str>,
    child_states: Option<&BTreeMap<String, i64>>,
) -> Option<String> {
    sorted_state_entries(child_states)
        .into_iter()
        .find(|(state, _)| Some(state.as_str()) != front_state)
        .map(|(state, _)| state)
}

/// Whether a run has an unfinished state, which starts the NDJSON auto-refresh
/// (`isStatePending`: queued, running, scheduled, up_for_retry, up_for_reschedule, restarting,
/// deferred, awaiting_input).
pub fn is_state_pending(state: Option<&str>) -> bool {
    matches!(
        state,
        Some(
            "queued"
                | "running"
                | "scheduled"
                | "up_for_retry"
                | "up_for_reschedule"
                | "restarting"
                | "deferred"
                | "awaiting_input"
        )
    )
}

/// The note gradient used by both the run bar and the task cell when a note exists.
///
/// Upstream writes it with Chakra's `--chakra-colors-color-palette-*` aliases (`NOTE_GRADIENT`),
/// which the element's `colorPalette` prop resolves at runtime. The kit has no Chakra style
/// system, so the alias is spelled with the state palette the badge/bar already uses.
pub fn note_background(has_note: bool, palette: &str) -> Option<String> {
    has_note.then(|| {
        format!(
            "linear-gradient(45deg, var(--chakra-colors-{palette}-solid) calc(100% - 8px), \
             var(--chakra-colors-{palette}-emphasized) calc(100% - 8px))"
        )
    })
}

/// The indent in pixels for one row, exposed for the renderer.
pub fn row_indent_px(depth: usize) -> f64 {
    indent_px(depth)
}

/// Root font size in rem units, kept for callers computing label widths.
pub const ROOT_FONT_SIZE: f64 = ROOT_FONT_SIZE_PX;

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::dto::grid::GridRunVersion;

    fn run(id: &str, version: i32, bundle: &str, duration: f64) -> GridRun {
        GridRun {
            dag_id: "canary".into(),
            run_id: id.into(),
            queued_at: None,
            start_date: None,
            end_date: None,
            run_after: "2026-09-22T00:00:00Z".into(),
            state: Some("success".into()),
            run_type: "manual".into(),
            dag_versions: vec![GridRunVersion {
                id: format!("v{version}"),
                version_number: version,
                dag_id: "canary".into(),
                bundle_name: Some("bundle".into()),
                bundle_version: Some(bundle.into()),
                created_at: "2026-09-22T00:00:00Z".into(),
                dag_display_name: "canary".into(),
                bundle_url: None,
            }],
            has_missed_deadline: false,
            has_note: false,
            duration,
        }
    }

    fn node(id: &str, children: Option<Vec<GridNode>>) -> GridNode {
        GridNode {
            id: id.into(),
            label: id.rsplit('.').next().unwrap_or(id).into(),
            children,
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        }
    }

    #[test]
    fn flatten_keeps_group_rows_and_expands_only_open_groups() {
        let tree = vec![node(
            "section",
            Some(vec![node("section.a", None), node("section.b", None)]),
        )];
        let closed = flatten_nodes(&tree, &[]);
        assert_eq!(
            closed.nodes.iter().map(GridTask::id).collect::<Vec<_>>(),
            ["section"]
        );
        assert_eq!(closed.all_group_ids, ["section"]);

        let open = flatten_nodes(&tree, &["section".to_string()]);
        assert_eq!(
            open.nodes.iter().map(GridTask::id).collect::<Vec<_>>(),
            ["section", "section.a", "section.b"]
        );
        assert_eq!(open.nodes[1].depth, 1);
        assert!(open.nodes[0].is_open);
    }

    #[test]
    fn nested_groups_collapse_independently() {
        let tree = vec![node(
            "outer",
            Some(vec![node(
                "outer.inner",
                Some(vec![node("outer.inner.t", None)]),
            )]),
        )];
        let open = flatten_nodes(&tree, &["outer".to_string()]);
        assert_eq!(
            open.nodes.iter().map(GridTask::id).collect::<Vec<_>>(),
            ["outer", "outer.inner"]
        );
        assert_eq!(open.all_group_ids, ["outer", "outer.inner"]);
    }

    #[test]
    fn task_name_width_matches_the_upstream_formula() {
        let empty = flatten_nodes(&[], &[]);
        assert_eq!(estimate_task_name_column_width_px(&empty.nodes), 200.0);

        let tree = vec![node("a", None)];
        let short = flatten_nodes(&tree, &[]);
        assert_eq!(estimate_task_name_column_width_px(&short.nodes), 200.0);

        let long = GridNode {
            label: "x".repeat(40),
            ..node("b", None)
        };
        let width = estimate_task_name_column_width_px(&flatten_nodes(&[long], &[]).nodes);
        assert_eq!(width, 8.0 + 40.0 * 8.0 + 16.0);
    }

    #[test]
    fn bar_height_uses_the_header_scale_and_floor() {
        assert_eq!(run_bar_height(5.0, 10.0), 50.0);
        assert_eq!(run_bar_height(0.0, 0.0), 14.0);
        assert_eq!(run_bar_height(1.0, 0.0), 14.0);
        assert_eq!(run_bar_height(0.0, 10.0), 14.0);
    }

    #[test]
    fn pagination_state_matches_the_over_fetch_contract() {
        let ten: Vec<GridRun> = (0..10)
            .map(|index| run(&format!("run_{index}"), 1, "b", 1.0))
            .collect();
        let state = compute_pagination_state(Some(&ten), Some("run_9"), 10, 0);
        assert!(!state.has_newer_runs);
        assert!(!state.has_older_runs);
        assert!(!state.latest_not_visible);

        let eleven: Vec<GridRun> = (0..11)
            .map(|index| run(&format!("run_{index}"), 1, "b", 1.0))
            .collect();
        let state = compute_pagination_state(Some(&eleven), Some("latest"), 10, 10);
        assert!(state.has_newer_runs);
        assert!(state.has_older_runs);
        assert!(state.latest_not_visible);
        assert_eq!(newer_offset(10, 10), 0);
        assert_eq!(older_offset(10, 10), 20);
    }

    #[test]
    fn pagination_treats_loading_and_unknown_latest_as_not_visible_false() {
        assert!(!compute_pagination_state(None, Some("x"), 10, 0).latest_not_visible);
        let runs = vec![run("a", 1, "b", 1.0)];
        assert!(!compute_pagination_state(Some(&runs), None, 10, 0).latest_not_visible);
    }

    #[test]
    fn version_flags_compare_each_run_with_the_next_one() {
        let runs = vec![
            run("new", 3, "b2", 1.0),
            run("older", 2, "b2", 1.0),
            run("oldest", 2, "b1", 1.0),
        ];
        let flags = runs_with_version_flags(&runs, VersionIndicatorMode::All);
        assert!(flags[0].is_dag_version_change);
        assert!(!flags[0].is_bundle_version_change);
        assert!(!flags[1].is_dag_version_change);
        assert!(flags[1].is_bundle_version_change);
        assert!(!flags[2].is_dag_version_change);
        assert!(!flags[2].is_bundle_version_change);

        let disabled = runs_with_version_flags(&runs, VersionIndicatorMode::None);
        assert!(
            disabled
                .iter()
                .all(|flag| !flag.is_dag_version_change && !flag.is_bundle_version_change)
        );
    }

    #[test]
    fn missing_selected_run_arms_the_ceiling_once() {
        let runs = vec![run("a", 1, "b", 1.0)];
        assert!(selected_run_missing_from_grid(
            Some("missing"),
            false,
            false,
            Some(&runs)
        ));
        assert!(!selected_run_missing_from_grid(
            Some("a"),
            false,
            false,
            Some(&runs)
        ));
        assert!(!selected_run_missing_from_grid(
            Some("missing"),
            true,
            false,
            Some(&runs)
        ));
        assert!(!selected_run_missing_from_grid(
            Some("missing"),
            false,
            true,
            Some(&runs)
        ));
        assert!(!selected_run_missing_from_grid(
            Some("missing"),
            false,
            false,
            None
        ));
    }

    #[test]
    fn state_aggregation_uses_the_upstream_priority() {
        let mut states = BTreeMap::new();
        states.insert("success".to_string(), 2);
        states.insert("failed".to_string(), 1);
        states.insert("none".to_string(), 1);
        assert_eq!(aggregate_state(&states).as_deref(), Some("failed"));
        assert_eq!(
            sorted_state_entries(Some(&states)),
            vec![
                ("failed".to_string(), 1),
                ("none".to_string(), 1),
                ("success".to_string(), 2)
            ]
        );
        assert_eq!(
            back_card_state(Some("failed"), Some(&states)).as_deref(),
            Some("none")
        );
    }

    #[test]
    fn pending_states_match_the_upstream_list() {
        for state in [
            "queued",
            "running",
            "scheduled",
            "up_for_retry",
            "up_for_reschedule",
            "restarting",
            "deferred",
            "awaiting_input",
        ] {
            assert!(is_state_pending(Some(state)), "{state}");
        }
        for state in ["success", "failed", "skipped", "removed", "none"] {
            assert!(!is_state_pending(Some(state)), "{state}");
        }
        assert!(!is_state_pending(None));
    }

    #[test]
    fn mode_parsing_and_flags() {
        assert_eq!(
            VersionIndicatorMode::from_setting("none"),
            VersionIndicatorMode::None
        );
        assert!(VersionIndicatorMode::from_setting("all").shows_dag_version());
        assert!(!VersionIndicatorMode::from_setting("bundle_version").shows_dag_version());
        assert!(VersionIndicatorMode::from_setting("bundle_version").shows_bundle_version());
    }

    #[test]
    fn note_gradient_uses_the_concrete_state_palette() {
        assert!(note_background(false, "success").is_none());
        let gradient = note_background(true, "failed").unwrap();
        assert!(gradient.contains("--chakra-colors-failed-solid"));
        assert!(gradient.contains("--chakra-colors-failed-emphasized"));
    }
}
