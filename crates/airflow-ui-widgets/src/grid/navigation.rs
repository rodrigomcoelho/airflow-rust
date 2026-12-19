//! Keyboard navigation and link construction for the grid.
//!
//! Ports `hooks/navigation/useNavigation.ts` and `useKeyboardNavigation.ts` from Apache Airflow
//! 3.4.0. The reference binds `Shift+Arrow*` to move between the selected run/task/task instance
//! and `Space` to toggle the selected group. The mode comes from the current URL: a run-only URL
//! navigates columns, a task-only URL navigates rows, and a task-instance URL moves both.
//!
//! The widget emits the target row/column through a callback; the detail shell owns the router.
//! [`build_path`] returns the same path the React hook navigates to, so the shell can hand it to
//! `dioxus-router` without re-deriving the rules.

use airflow_ui_api::dto::grid::{GridNode, GridRun, GridTISummaries};

use super::model::GridTask;

/// `NavigationModes` from `hooks/navigation/types.ts`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NavigationMode {
    /// A run-only route: ArrowLeft/ArrowRight move between runs.
    Run,
    /// A task-only route: ArrowUp/ArrowDown move between tasks.
    Task,
    /// A task-instance route: all four arrows move.
    #[default]
    TaskInstance,
}

impl NavigationMode {
    /// Parses the mode from a router pathname (`detectModeFromUrl`).
    pub fn detect(pathname: &str) -> Self {
        let has_run = pathname.contains("/runs/");
        let has_task = pathname.contains("/tasks/");
        match (has_run, has_task) {
            (true, true) => Self::TaskInstance,
            (true, false) => Self::Run,
            (false, true) => Self::Task,
            (false, false) => Self::TaskInstance,
        }
    }

    /// Whether a direction can move in this mode (`isValidDirection`).
    pub fn allows(self, direction: NavigationDirection) -> bool {
        match self {
            Self::Run => matches!(
                direction,
                NavigationDirection::Left | NavigationDirection::Right
            ),
            Self::Task => matches!(
                direction,
                NavigationDirection::Up | NavigationDirection::Down
            ),
            Self::TaskInstance => true,
        }
    }
}

/// `ArrowKey` and its logical direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NavigationDirection {
    Up,
    Down,
    Left,
    Right,
}

impl NavigationDirection {
    /// The mode-independent step: `down`/`left` move to the next index, `up`/`right` to the
    /// previous one (`navigationMap` in `useNavigation.ts`).
    pub fn step(self) -> i64 {
        match self {
            Self::Down | Self::Left => 1,
            Self::Up | Self::Right => -1,
        }
    }

    /// Which index the direction moves.
    pub fn axis(self) -> NavigationAxis {
        match self {
            Self::Up | Self::Down => NavigationAxis::Task,
            Self::Left | Self::Right => NavigationAxis::Run,
        }
    }
}

/// The index a direction moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NavigationAxis {
    Run,
    Task,
}

/// The current run/task indices (`NavigationIndices`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NavigationIndices {
    /// Index into the run columns.
    pub run_index: usize,
    /// Index into the flattened task rows.
    pub task_index: usize,
}

/// The target of one keyboard navigation.
#[derive(Debug, Clone, PartialEq)]
pub struct GridNavigation {
    /// Target run id.
    pub run_id: String,
    /// Target task/group id.
    pub task_id: String,
    /// Whether the target is a group.
    pub is_group: bool,
    /// Whether the target is mapped.
    pub is_mapped: bool,
    /// The target mode (unchanged from the current mode).
    pub mode: NavigationMode,
    /// The same path the reference navigates to.
    pub path: String,
}

/// Maps a key event to a direction when Shift is held (`Shift+Arrow*`).
pub fn shortcut_direction(key: &str, shift: bool) -> Option<NavigationDirection> {
    if !shift {
        return None;
    }
    match key {
        "ArrowUp" => Some(NavigationDirection::Up),
        "ArrowDown" => Some(NavigationDirection::Down),
        "ArrowLeft" => Some(NavigationDirection::Left),
        "ArrowRight" => Some(NavigationDirection::Right),
        _ => None,
    }
}

/// The clamped next index (`getNextIndex`).
pub fn next_index(current: usize, direction: i64, length: usize) -> usize {
    if length == 0 {
        return 0;
    }
    (current as i64 + direction).clamp(0, length as i64 - 1) as usize
}

/// Computes the target indices for an arrow, or `None` at a boundary or in an invalid mode.
///
/// Mirrors `handleNavigation`: the boundary check runs before the move, so a direction that is
/// valid for the mode but points at an edge produces no navigation.
pub fn next_indices(
    mode: NavigationMode,
    indices: NavigationIndices,
    direction: NavigationDirection,
    runs: usize,
    tasks: usize,
) -> Option<NavigationIndices> {
    if !mode.allows(direction) || runs == 0 || tasks == 0 {
        return None;
    }
    match direction.axis() {
        NavigationAxis::Task => {
            let at_edge = match direction {
                NavigationDirection::Down => indices.task_index >= tasks - 1,
                NavigationDirection::Up => indices.task_index == 0,
                _ => true,
            };
            if at_edge {
                return None;
            }
            let mut next = indices;
            next.task_index = next_index(indices.task_index, direction.step(), tasks);
            (next != indices).then_some(next)
        }
        NavigationAxis::Run => {
            let at_edge = match direction {
                // The runs render newest on the right: ArrowLeft advances to the next (older)
                // column, ArrowRight goes back towards the newest.
                NavigationDirection::Left => indices.run_index >= runs - 1,
                NavigationDirection::Right => indices.run_index == 0,
                _ => true,
            };
            if at_edge {
                return None;
            }
            let mut next = indices;
            next.run_index = next_index(indices.run_index, direction.step(), runs);
            (next != indices).then_some(next)
        }
    }
}

/// Resolves the current indices from the selected ids (`useNavigation.ts:118-128`).
pub fn indices_for(
    runs: &[GridRun],
    tasks: &[GridTask],
    run_id: Option<&str>,
    task_id: Option<&str>,
    group_id: Option<&str>,
) -> NavigationIndices {
    NavigationIndices {
        run_index: run_id
            .and_then(|id| runs.iter().position(|run| run.run_id == id))
            .unwrap_or(0),
        task_index: group_id
            .or(task_id)
            .and_then(|id| tasks.iter().position(|task| task.id() == id))
            .unwrap_or(0),
    }
}

/// Builds the navigation target from the indices.
pub fn navigation_target(
    dag_id: &str,
    mode: NavigationMode,
    runs: &[GridRun],
    tasks: &[GridTask],
    indices: NavigationIndices,
    current_pathname: &str,
    map_index: Option<&str>,
) -> Option<GridNavigation> {
    let run = runs.get(indices.run_index)?;
    let task = tasks.get(indices.task_index)?;
    let path = build_path(
        dag_id,
        mode,
        run,
        task,
        current_pathname,
        map_index.unwrap_or("-1"),
    );
    Some(GridNavigation {
        run_id: run.run_id.clone(),
        task_id: task.id().to_owned(),
        is_group: task.is_group,
        is_mapped: task.is_mapped(),
        mode,
        path,
    })
}

/// `buildPath` from `useNavigation.ts:76-99`.
///
/// A run route is `/dags/{dag}/runs/{run}`; a task route is `/dags/{dag}/tasks/[{group}/]{task}`;
/// a task-instance route is `/dags/{dag}/runs/{run}/tasks/[{group}/]{task}[/mapped/{index}]`.
pub fn build_path(
    dag_id: &str,
    mode: NavigationMode,
    run: &GridRun,
    task: &GridTask,
    current_pathname: &str,
    map_index: &str,
) -> String {
    let group = if task.is_group { "group/" } else { "" };
    match mode {
        NavigationMode::Run => format!("/dags/{dag_id}/runs/{}", run.run_id),
        NavigationMode::Task => format!("/dags/{dag_id}/tasks/{group}{}", task.id()),
        NavigationMode::TaskInstance => task_instance_path(
            current_pathname,
            dag_id,
            &run.run_id,
            task.id(),
            task.is_group,
            task.is_mapped(),
            map_index,
        ),
    }
}

/// `buildTaskInstanceUrl` from `utils/links.ts:170-197`.
///
/// A task-instance URL keeps the current tab (`/logs`, `/details`, ...) when the target is a task
/// (not a group) and is not a mapped task without a concrete `map_index`; the mapped segment is
/// inserted before the tab.
pub fn task_instance_path(
    current_pathname: &str,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    is_group: bool,
    is_mapped: bool,
    map_index: &str,
) -> String {
    let group = if is_group { "group/" } else { "" };
    let mut path = format!("/dags/{dag_id}/runs/{run_id}/tasks/{group}{task_id}");
    if is_mapped && !is_group {
        path.push_str("/mapped");
        if map_index != "-1" && !map_index.is_empty() {
            path.push('/');
            path.push_str(map_index);
        }
    }
    let mapped_without_index = is_mapped && (map_index == "-1" || map_index.is_empty());
    if !is_group
        && !mapped_without_index
        && let Some(additional) = task_instance_additional_path(current_pathname)
    {
        path.push('/');
        path.push_str(&additional);
    }
    path
}

/// The known sub-route of the current task-instance URL (`getTaskInstanceAdditionalPath`).
pub fn task_instance_additional_path(pathname: &str) -> Option<String> {
    const TABS: [&str; 5] = ["logs", "details", "xcom", "task-state-store", "iterations"];
    let (_, rest) = pathname.split_once("/tasks/")?;
    let mut segments = rest.split('/');
    // `group/{id}` consumes two segments; a task id consumes one.
    if segments.next()? == "group" {
        segments.next()?;
    }
    let rest: Vec<&str> = segments.collect();
    let rest = if rest.first() == Some(&"mapped") {
        rest.get(2..)?
    } else {
        &rest[..]
    };
    let tab = *rest.first()?;
    (TABS.contains(&tab) || tab == "plugin" || tab == "rendered").then(|| rest.join("/"))
}

/// `stripExecutionParams`: removes the try/region parameters and table cursor a link must not
/// inherit.
pub fn strip_execution_params(search: &str) -> String {
    search
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter(|pair| {
            let key = pair.split_once('=').map_or(*pair, |(key, _)| key);
            !matches!(key, "try_number" | "region_id" | "region_index" | "cursor")
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// `setExecutionCoordinates`: points a link at the newest loop pass when one exists.
pub fn set_execution_coordinates(
    search: &str,
    region_id: Option<&str>,
    region_index: Option<i32>,
) -> String {
    let mut pairs: Vec<String> = search
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter(|pair| {
            let key = pair.split_once('=').map_or(*pair, |(key, _)| key);
            !matches!(key, "region_id" | "region_index" | "iteration" | "loop_id")
        })
        .map(str::to_owned)
        .collect();
    if let (Some(region_id), Some(region_index)) = (region_id, region_index) {
        pairs.push(format!("region_id={region_id}"));
        pairs.push(format!("region_index={region_index}"));
    }
    pairs.join("&")
}

/// The `search` of a task-name link: strip execution params, add the latest loop coordinate.
///
/// `TaskNames.searchFor` does this with `tiSummaries.task_instances.find(task_id == node)`.
pub fn task_link_search(
    base_search: &str,
    node_id: &str,
    summaries: Option<&GridTISummaries>,
) -> String {
    let stripped = strip_execution_params(base_search);
    let latest = summaries.and_then(|summary| {
        summary
            .task_instances
            .iter()
            .find(|ti| ti.task_id == node_id)
    });
    match latest {
        Some(ti) => set_execution_coordinates(
            &stripped,
            ti.latest_region_id.as_deref(),
            ti.latest_region_index,
        ),
        None => stripped,
    }
}

/// The DOM id focus returns to after keyboard navigation (`grid-{run}-{task}`).
pub fn grid_cell_id(run_id: &str, task_id: &str) -> String {
    format!("grid-{run_id}-{task_id}")
}

/// The DOM id/testid of a task-name row (`task-{id with dots}`).
pub fn task_row_id(task_id: &str) -> String {
    format!("task-{}", task_id.replace('.', "-"))
}

/// A flat list of every task id under a node, including the node itself.
pub fn node_task_ids(node: &GridNode) -> Vec<&str> {
    let mut ids = vec![node.id.as_str()];
    if let Some(children) = &node.children {
        for child in children {
            ids.extend(node_task_ids(child));
        }
    }
    ids
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::dto::grid::GridNode;

    fn run(id: &str) -> GridRun {
        GridRun {
            dag_id: "canary".into(),
            run_id: id.into(),
            queued_at: None,
            start_date: None,
            end_date: None,
            run_after: "2026-09-22T00:00:00Z".into(),
            state: Some("success".into()),
            run_type: "manual".into(),
            dag_versions: Vec::new(),
            has_missed_deadline: false,
            has_note: false,
            duration: 1.0,
        }
    }

    fn task(id: &str) -> GridTask {
        GridTask {
            node: GridNode {
                id: id.into(),
                label: id.into(),
                children: None,
                is_mapped: None,
                is_loop: None,
                loop_max_iterations: None,
                loop_exit_task_id: None,
                loop_exit_criteria_doc: None,
                setup_teardown_type: None,
                doc_md: None,
            },
            depth: 0,
            is_group: false,
            is_open: false,
        }
    }

    #[test]
    fn detects_the_mode_from_the_route_shape() {
        assert_eq!(
            NavigationMode::detect("/dags/canary/runs/manual__1/tasks/extract"),
            NavigationMode::TaskInstance
        );
        assert_eq!(
            NavigationMode::detect("/dags/canary/runs/manual__1"),
            NavigationMode::Run
        );
        assert_eq!(
            NavigationMode::detect("/dags/canary/tasks/extract"),
            NavigationMode::Task
        );
        assert_eq!(
            NavigationMode::detect("/dags/canary/tasks/group/g/task"),
            NavigationMode::Task
        );
        assert_eq!(
            NavigationMode::detect("/dags/canary"),
            NavigationMode::TaskInstance
        );
    }

    #[test]
    fn only_shift_arrow_keys_map_to_a_direction() {
        assert_eq!(
            shortcut_direction("ArrowDown", true),
            Some(NavigationDirection::Down)
        );
        assert_eq!(shortcut_direction("ArrowDown", false), None);
        assert_eq!(shortcut_direction("a", true), None);
        assert_eq!(shortcut_direction("Space", true), None);
    }

    #[test]
    fn run_mode_only_moves_columns_and_task_mode_only_rows() {
        let indices = NavigationIndices {
            run_index: 1,
            task_index: 1,
        };
        assert_eq!(
            next_indices(
                NavigationMode::Run,
                indices,
                NavigationDirection::Left,
                3,
                3
            ),
            Some(NavigationIndices {
                run_index: 2,
                task_index: 1
            })
        );
        assert_eq!(
            next_indices(
                NavigationMode::Run,
                indices,
                NavigationDirection::Down,
                3,
                3
            ),
            None
        );
        assert_eq!(
            next_indices(
                NavigationMode::Task,
                indices,
                NavigationDirection::Down,
                3,
                3
            ),
            Some(NavigationIndices {
                run_index: 1,
                task_index: 2
            })
        );
        assert_eq!(
            next_indices(
                NavigationMode::Task,
                indices,
                NavigationDirection::Left,
                3,
                3
            ),
            None
        );
    }

    #[test]
    fn boundaries_produce_no_navigation() {
        let left_edge = NavigationIndices {
            run_index: 2,
            task_index: 0,
        };
        assert_eq!(
            next_indices(
                NavigationMode::TaskInstance,
                left_edge,
                NavigationDirection::Left,
                3,
                3
            ),
            None
        );
        let top = NavigationIndices::default();
        assert_eq!(
            next_indices(
                NavigationMode::TaskInstance,
                top,
                NavigationDirection::Up,
                3,
                3
            ),
            None
        );
        let right_edge = NavigationIndices {
            run_index: 0,
            task_index: 0,
        };
        assert_eq!(
            next_indices(
                NavigationMode::TaskInstance,
                right_edge,
                NavigationDirection::Right,
                3,
                3
            ),
            None
        );
    }

    #[test]
    fn task_instance_mode_moves_both_axes() {
        let indices = NavigationIndices {
            run_index: 1,
            task_index: 1,
        };
        assert_eq!(
            next_indices(
                NavigationMode::TaskInstance,
                indices,
                NavigationDirection::Right,
                3,
                3
            ),
            Some(NavigationIndices {
                run_index: 0,
                task_index: 1
            })
        );
        assert_eq!(
            next_indices(
                NavigationMode::TaskInstance,
                indices,
                NavigationDirection::Down,
                3,
                3
            ),
            Some(NavigationIndices {
                run_index: 1,
                task_index: 2
            })
        );
    }

    #[test]
    fn navigation_target_rebuilds_the_reference_paths() {
        let runs = vec![run("r0"), run("r1")];
        let tasks = vec![task("extract")];
        let target = navigation_target(
            "canary",
            NavigationMode::TaskInstance,
            &runs,
            &tasks,
            NavigationIndices {
                run_index: 0,
                task_index: 0,
            },
            "/dags/canary/runs/r0/tasks/extract/logs",
            None,
        )
        .unwrap();
        assert_eq!(target.run_id, "r0");
        assert_eq!(target.path, "/dags/canary/runs/r0/tasks/extract/logs");
        assert_eq!(target.mode, NavigationMode::TaskInstance);

        let run_target = navigation_target(
            "canary",
            NavigationMode::Run,
            &runs,
            &tasks,
            NavigationIndices {
                run_index: 1,
                task_index: 0,
            },
            "/dags/canary/runs/r0",
            None,
        )
        .unwrap();
        assert_eq!(run_target.path, "/dags/canary/runs/r1");
    }

    #[test]
    fn mapped_targets_carry_the_map_index() {
        let mut mapped = task("process");
        mapped.node.is_mapped = Some(true);
        let run = run("r0");
        assert_eq!(
            build_path(
                "canary",
                NavigationMode::TaskInstance,
                &run,
                &mapped,
                "/dags/canary",
                "3"
            ),
            "/dags/canary/runs/r0/tasks/process/mapped/3"
        );
        assert_eq!(
            build_path(
                "canary",
                NavigationMode::TaskInstance,
                &run,
                &mapped,
                "/dags/canary",
                "-1"
            ),
            "/dags/canary/runs/r0/tasks/process/mapped"
        );
    }

    #[test]
    fn task_instance_links_keep_the_current_tab() {
        let run = run("r0");
        let plain = task("extract");
        assert_eq!(
            build_path(
                "canary",
                NavigationMode::TaskInstance,
                &run,
                &plain,
                "/dags/canary/runs/r0/tasks/extract/details",
                "-1"
            ),
            "/dags/canary/runs/r0/tasks/extract/details"
        );
        // A group never inherits a task-instance tab, and a mapped task without an index drops it.
        let mut group = task("outer");
        group.is_group = true;
        assert_eq!(
            build_path(
                "canary",
                NavigationMode::TaskInstance,
                &run,
                &group,
                "/dags/canary/runs/r0/tasks/outer/details",
                "-1"
            ),
            "/dags/canary/runs/r0/tasks/group/outer"
        );
        let mut mapped = task("process");
        mapped.node.is_mapped = Some(true);
        assert_eq!(
            build_path(
                "canary",
                NavigationMode::TaskInstance,
                &run,
                &mapped,
                "/dags/canary/runs/r0/tasks/process/details",
                "-1"
            ),
            "/dags/canary/runs/r0/tasks/process/mapped"
        );
        assert_eq!(
            build_path(
                "canary",
                NavigationMode::TaskInstance,
                &run,
                &mapped,
                "/dags/canary/runs/r0/tasks/process/mapped/2/logs",
                "2"
            ),
            "/dags/canary/runs/r0/tasks/process/mapped/2/logs"
        );
    }

    #[test]
    fn execution_params_are_stripped_and_region_coordinates_added() {
        assert_eq!(
            strip_execution_params("try_number=2&region_id=a&foo=bar&region_index=1"),
            "foo=bar"
        );
        assert_eq!(
            strip_execution_params("cursor=page-2&dag_run_state=failed"),
            "dag_run_state=failed"
        );
        assert_eq!(
            set_execution_coordinates("foo=bar&region_id=a&iteration=2", Some("b"), Some(3)),
            "foo=bar&region_id=b&region_index=3"
        );
        assert_eq!(
            set_execution_coordinates("foo=bar&region_id=a", None, None),
            "foo=bar"
        );
    }

    #[test]
    fn task_link_search_uses_the_latest_loop_coordinate() {
        use airflow_ui_api::dto::grid::{GridTISummaries, GridTaskInstanceSummary};
        let summary = GridTISummaries {
            run_id: "r0".into(),
            dag_id: "canary".into(),
            task_instances: vec![GridTaskInstanceSummary {
                task_id: "process".into(),
                task_display_name: "process".into(),
                state: None,
                child_states: None,
                min_start_date: None,
                max_end_date: None,
                dag_version_number: None,
                has_note: false,
                loop_iterations_count: None,
                latest_region_id: Some("region-1".into()),
                latest_region_index: Some(2),
                retry_at: None,
            }],
        };
        assert_eq!(
            task_link_search("try_number=1&x=1", "process", Some(&summary)),
            "x=1&region_id=region-1&region_index=2"
        );
        assert_eq!(
            task_link_search("try_number=1&x=1", "missing", Some(&summary)),
            "x=1"
        );
    }

    #[test]
    fn additional_path_keeps_only_known_tabs() {
        assert_eq!(
            task_instance_additional_path("/dags/d/runs/r/tasks/t/logs"),
            Some("logs".into())
        );
        assert_eq!(
            task_instance_additional_path("/dags/d/runs/r/tasks/group/g/details"),
            Some("details".into())
        );
        assert_eq!(
            task_instance_additional_path("/dags/d/runs/r/tasks/t/mapped/3/logs"),
            Some("logs".into())
        );
        assert_eq!(
            task_instance_additional_path("/dags/d/runs/r/tasks/t/nope"),
            None
        );
        assert_eq!(
            task_instance_additional_path("/dags/d/runs/r/tasks/t/plugin/plug/page"),
            Some("plugin/plug/page".into())
        );
    }

    #[test]
    fn ids_match_the_reference_dom_contract() {
        assert_eq!(task_row_id("section_1.task_1"), "task-section_1-task_1");
        assert_eq!(grid_cell_id("r0", "extract"), "grid-r0-extract");
    }
}
