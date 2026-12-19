//! Pure detail-shell decisions: panel view, breadcrumb levels, tab activation and run limits.
//!
//! These functions have no Dioxus state so the SSR tests and the gallery can pin them directly.
//! Sources: `layouts/Details/{DetailsLayout,NavTabs,DagBreadcrumb,runLimitConfig}.tsx` of
//! Apache Airflow 3.4.0.

/// The three views of the main panel (`constants/dagView.ts`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DagView {
    /// The run × task grid.
    #[default]
    Grid,
    /// The timeline beside the grid; only available on a run route.
    Gantt,
    /// The dependency graph.
    Graph,
}

impl DagView {
    /// The stored/DOM value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Grid => "grid",
            Self::Gantt => "gantt",
            Self::Graph => "graph",
        }
    }

    /// Reads a stored value; an unknown value keeps the upstream default (`grid`).
    pub fn parse(value: &str) -> Self {
        match value {
            "gantt" => Self::Gantt,
            "graph" => Self::Graph,
            _ => Self::Grid,
        }
    }
}

/// `NavTab` (`NavTabs.tsx:26-33`): a tab is active on its own URL or when the last segment
/// matches one of `match_paths`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NavTab {
    pub label: String,
    pub href: String,
    pub match_paths: Vec<String>,
    /// A plugin contribution's light-mode icon; plugin tabs fall back to the LuPlug icon.
    pub icon: Option<String>,
    /// `show_icon_with_label` of a plugin tab: keep its icon beside the label at full width.
    pub show_icon_with_label: bool,
}

impl NavTab {
    pub fn new(label: impl Into<String>, href: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            href: href.into(),
            match_paths: Vec::new(),
            icon: None,
            show_icon_with_label: false,
        }
    }

    pub fn with_show_icon_with_label(mut self, show: bool) -> Self {
        self.show_icon_with_label = show;
        self
    }

    pub fn matching(mut self, paths: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.match_paths = paths.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_icon(mut self, icon: Option<String>) -> Self {
        self.icon = icon;
        self
    }
}

/// `trimTrailingSlash(decodeURIComponent(pathname))`, then the `NavTabLink` active test.
pub fn tab_is_active(current_path: &str, tab: &NavTab) -> bool {
    let current = trim_path(current_path);
    let target = trim_path(&tab.href);
    if current == target {
        return true;
    }
    let last = current.rsplit('/').next().unwrap_or_default();
    tab.match_paths.iter().any(|path| path == last)
}

fn trim_path(value: &str) -> String {
    value
        .split(['?', '#'])
        .next()
        .unwrap_or(value)
        .trim_end_matches('/')
        .to_string()
}

/// A translated label set for [`build_crumbs`]. Keeping the labels out of the pure function makes
/// the level order testable without an i18n catalogue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CrumbLabels {
    pub dag: String,
    pub dag_run: String,
    pub task_group: String,
    pub task_instance: String,
    pub task_instances: String,
    pub task: String,
    pub map_index: String,
    pub all_runs: String,
    pub all_map_indexes: String,
    pub iteration: String,
    pub all_iterations: String,
}

/// What kind of record a breadcrumb level names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrumbKind {
    Dag,
    AllRuns,
    DagRun,
    Group,
    Task,
    MapIndex,
    Iteration,
}

/// The switcher behind a crumb; `None` renders a link or plain text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrumbSwitcher {
    Dag,
    Run,
    MapIndex,
    Iteration,
}

/// One level of the trail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Crumb {
    pub kind: CrumbKind,
    pub caption: String,
    pub value: String,
    pub href: Option<String>,
    /// `Some` when the level can show a state badge; `None` when there is no single state (a group
    /// summary, "all runs"). `has_state` reserves the badge while the value loads.
    pub state: Option<String>,
    pub has_state: bool,
    pub switcher: Option<CrumbSwitcher>,
}

/// The route coordinates the breadcrumb reads (`DagBreadcrumb.tsx:127-160`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CrumbInput {
    pub dag_id: String,
    pub dag_display_name: String,
    pub run_id: Option<String>,
    pub run_state: Option<String>,
    pub group_id: Option<String>,
    pub group_state: Option<String>,
    pub task_id: Option<String>,
    pub task_display_name: Option<String>,
    pub task_state: Option<String>,
    /// The task or its route is expanded into mapped instances.
    pub is_mapped: bool,
    pub map_index: String,
    pub map_display: Option<String>,
    pub map_state: Option<String>,
    /// `(display value, state)`, present only when a loop encloses the level.
    pub iteration: Option<(String, Option<String>)>,
}

/// The crumb trail in upstream order.
///
/// Faithful details: the run level is always present, even with no run in the URL, because that
/// is where runs are switched; a group has no instance, so its state comes from the grid summary;
/// an expanded task shows `taskInstance_other` and links to the instance list; a map index stands
/// on "all instances" while `-1`.
pub fn build_crumbs(input: &CrumbInput, labels: &CrumbLabels) -> Vec<Crumb> {
    let dag_id = &input.dag_id;
    let mut crumbs = vec![Crumb {
        kind: CrumbKind::Dag,
        caption: labels.dag.clone(),
        value: if input.dag_display_name.is_empty() {
            dag_id.clone()
        } else {
            input.dag_display_name.clone()
        },
        href: Some(format!("/dags/{dag_id}")),
        state: None,
        has_state: false,
        switcher: Some(CrumbSwitcher::Dag),
    }];

    match &input.run_id {
        None => crumbs.push(Crumb {
            kind: CrumbKind::AllRuns,
            caption: labels.dag_run.clone(),
            value: labels.all_runs.clone(),
            href: Some(format!("/dags/{dag_id}/runs")),
            state: None,
            has_state: false,
            switcher: Some(CrumbSwitcher::Run),
        }),
        Some(run_id) => crumbs.push(Crumb {
            kind: CrumbKind::DagRun,
            caption: labels.dag_run.clone(),
            value: run_id.clone(),
            href: Some(format!("/dags/{dag_id}/runs/{run_id}")),
            state: input.run_state.clone(),
            has_state: true,
            switcher: Some(CrumbSwitcher::Run),
        }),
    }

    if let Some(group_id) = &input.group_id {
        crumbs.push(Crumb {
            kind: CrumbKind::Group,
            caption: labels.task_group.clone(),
            value: group_id.clone(),
            href: None,
            state: input.group_state.clone(),
            has_state: true,
            switcher: None,
        });
    }

    if input.run_id.is_some()
        && let Some(task_id) = &input.task_id
    {
        let display = input
            .task_display_name
            .clone()
            .unwrap_or_else(|| task_id.clone());
        if input.is_mapped {
            crumbs.push(Crumb {
                kind: CrumbKind::Task,
                caption: labels.task_instances.clone(),
                value: format!("{display} [ ]"),
                href: Some(format!(
                    "/dags/{dag_id}/runs/{}/tasks/{task_id}/mapped",
                    input.run_id.as_deref().unwrap_or_default()
                )),
                state: None,
                has_state: false,
                switcher: None,
            });
        } else {
            crumbs.push(Crumb {
                kind: CrumbKind::Task,
                caption: labels.task_instance.clone(),
                value: display,
                href: None,
                state: input.task_state.clone(),
                has_state: true,
                switcher: None,
            });
        }
    } else if input.run_id.is_none()
        && let Some(task_id) = &input.task_id
    {
        crumbs.push(Crumb {
            kind: CrumbKind::Task,
            caption: labels.task.clone(),
            value: input
                .task_display_name
                .clone()
                .unwrap_or_else(|| task_id.clone()),
            href: None,
            state: None,
            has_state: false,
            switcher: None,
        });
    }

    if let Some((display, state)) = &input.iteration
        && (input.group_id.is_some() || input.task_id.is_some())
    {
        crumbs.push(Crumb {
            kind: CrumbKind::Iteration,
            caption: labels.iteration.clone(),
            value: display.clone(),
            href: None,
            state: state.clone(),
            has_state: true,
            switcher: Some(CrumbSwitcher::Iteration),
        });
    }

    if input.is_mapped && input.run_id.is_some() && input.task_id.is_some() {
        let all = input.map_index == "-1" || input.map_index.is_empty();
        crumbs.push(Crumb {
            kind: CrumbKind::MapIndex,
            caption: labels.map_index.clone(),
            value: if all {
                labels.all_map_indexes.clone()
            } else {
                input
                    .map_display
                    .clone()
                    .unwrap_or_else(|| input.map_index.clone())
            },
            href: None,
            state: if all { None } else { input.map_state.clone() },
            has_state: !all,
            switcher: Some(CrumbSwitcher::MapIndex),
        });
    }

    crumbs
}

/// The CrumbStack caption for a bare task level (no run) is `task_one`; for a task instance it is
/// `taskInstance_one`. This is exposed for tests that pin the plural switch.
pub fn task_caption(labels: &CrumbLabels, expanded: bool) -> &str {
    if expanded {
        &labels.task_instances
    } else {
        &labels.task_instance
    }
}

/// One run-limit choice set from `getWidthBasedConfig`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunLimitConfig {
    /// The cap this width allows. The grid view ignores it; the gantt view applies it.
    pub limit: usize,
    /// The choices the Options popover offers.
    pub options: Vec<usize>,
}

/// `getWidthBasedConfig` (`runLimitConfig.ts:3-28`).
pub fn width_based_config(width: f64, responsive: bool) -> RunLimitConfig {
    if !responsive {
        return RunLimitConfig {
            limit: 5,
            options: vec![1, 5, 10, 25, 50],
        };
    }
    let (limit, options) = if width >= 1600.0 {
        (100, vec![1, 5, 10, 25, 50])
    } else if width >= 1024.0 {
        (25, vec![1, 5, 10, 25])
    } else if width >= 384.0 {
        (10, vec![1, 5, 10])
    } else {
        (5, vec![1, 5])
    };
    RunLimitConfig { limit, options }
}

/// `getEffectiveLimit`: the cap only applies to the gantt view.
pub fn effective_limit(limit: usize, width: f64, responsive: bool) -> usize {
    if responsive {
        limit.min(width_based_config(width, true).limit)
    } else {
        limit
    }
}

/// A Dag row the switcher can jump to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSwitchOption {
    pub dag_id: String,
    pub label: String,
    pub state: Option<String>,
}

/// A run row the switcher can jump to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunSwitchOption {
    pub run_id: String,
    pub state: Option<String>,
}

/// The Dag fields the shell header needs. A view-local shape keeps the presentational layout
/// independent of the server DTO and makes the gallery a plain fixture.
#[derive(Clone, Debug, PartialEq)]
pub struct DetailDag {
    pub dag_id: String,
    pub dag_display_name: String,
    pub is_paused: bool,
    pub scheduling_state: String,
    pub is_stale: bool,
    pub allowed_run_types: Option<Vec<String>>,
    pub timetable_summary: Option<String>,
    pub timetable_partitioned: bool,
    pub is_backfillable: bool,
    pub max_active_runs: Option<i32>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub params: serde_json::Value,
    pub has_unfinished_runs: Option<bool>,
}

impl Default for DetailDag {
    fn default() -> Self {
        Self {
            dag_id: String::new(),
            dag_display_name: String::new(),
            is_paused: false,
            scheduling_state: "active".to_string(),
            is_stale: false,
            allowed_run_types: None,
            timetable_summary: None,
            timetable_partitioned: false,
            is_backfillable: false,
            max_active_runs: None,
            start_date: None,
            end_date: None,
            params: serde_json::json!({}),
            has_unfinished_runs: None,
        }
    }
}

impl DetailDag {
    /// The declared Params' default configuration for the trigger dialog.
    pub fn default_conf(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut conf = serde_json::Map::new();
        let Some(params) = self.params.as_object() else {
            return conf;
        };
        for (name, param) in params {
            if let Some(value) = param.get("value")
                && !value.is_null()
            {
                conf.insert(name.clone(), value.clone());
            }
        }
        conf
    }
}

/// The selected run fields the shell header and the trigger menu need.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DetailRun {
    pub run_id: String,
    pub state: Option<String>,
    pub conf: Option<serde_json::Value>,
}

impl DetailRun {
    /// `hasDagRunConfig`: a non-empty object offers "trigger again with this config".
    pub fn has_conf(&self) -> bool {
        self.conf
            .as_ref()
            .and_then(serde_json::Value::as_object)
            .is_some_and(|conf| !conf.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels() -> CrumbLabels {
        CrumbLabels {
            dag: "Dag".into(),
            dag_run: "Dag Run".into(),
            task_group: "Task Group".into(),
            task_instance: "Task Instance".into(),
            task_instances: "Task Instances".into(),
            task: "Task".into(),
            map_index: "Map Index".into(),
            all_runs: "All Runs".into(),
            all_map_indexes: "All Map Indexes".into(),
            iteration: "Iteration".into(),
            all_iterations: "All".into(),
        }
    }

    fn input() -> CrumbInput {
        CrumbInput {
            dag_id: "canary".into(),
            dag_display_name: "Canary".into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_dag_without_a_run_always_shows_the_all_runs_level() {
        let crumbs = build_crumbs(&input(), &labels());
        assert_eq!(crumbs.len(), 2);
        assert_eq!(crumbs[1].kind, CrumbKind::AllRuns);
        assert_eq!(crumbs[1].value, "All Runs");
        assert_eq!(crumbs[1].href.as_deref(), Some("/dags/canary/runs"));
        assert_eq!(crumbs[1].switcher, Some(CrumbSwitcher::Run));
    }

    #[test]
    fn a_run_level_carries_its_state_and_is_switchable() {
        let crumbs = build_crumbs(
            &CrumbInput {
                run_id: Some("manual__2026".into()),
                run_state: Some("failed".into()),
                ..input()
            },
            &labels(),
        );
        assert_eq!(crumbs[1].kind, CrumbKind::DagRun);
        assert_eq!(crumbs[1].state.as_deref(), Some("failed"));
        assert!(crumbs[1].has_state);
        assert_eq!(
            crumbs[1].href.as_deref(),
            Some("/dags/canary/runs/manual__2026")
        );
    }

    #[test]
    fn an_expanded_task_names_the_instance_list_and_links_to_it() {
        let crumbs = build_crumbs(
            &CrumbInput {
                run_id: Some("run".into()),
                task_id: Some("extract".into()),
                task_display_name: Some("Extract".into()),
                is_mapped: true,
                map_index: "3".into(),
                ..input()
            },
            &labels(),
        );
        let task = crumbs
            .iter()
            .find(|crumb| crumb.kind == CrumbKind::Task)
            .unwrap();
        assert_eq!(task.caption, "Task Instances");
        assert_eq!(task.value, "Extract [ ]");
        assert_eq!(
            task.href.as_deref(),
            Some("/dags/canary/runs/run/tasks/extract/mapped")
        );
        let map = crumbs.last().unwrap();
        assert_eq!(map.kind, CrumbKind::MapIndex);
        assert_eq!(map.value, "3");
        assert_eq!(map.switcher, Some(CrumbSwitcher::MapIndex));
    }

    #[test]
    fn an_unmapped_task_instance_has_no_map_level() {
        let crumbs = build_crumbs(
            &CrumbInput {
                run_id: Some("run".into()),
                task_id: Some("extract".into()),
                task_state: Some("success".into()),
                ..input()
            },
            &labels(),
        );
        let task = crumbs
            .iter()
            .find(|crumb| crumb.kind == CrumbKind::Task)
            .unwrap();
        assert_eq!(task.caption, "Task Instance");
        assert_eq!(task.state.as_deref(), Some("success"));
        assert!(task.href.is_none());
        assert!(!crumbs.iter().any(|crumb| crumb.kind == CrumbKind::MapIndex));
    }

    #[test]
    fn the_map_level_stands_on_all_instances() {
        let crumbs = build_crumbs(
            &CrumbInput {
                run_id: Some("run".into()),
                task_id: Some("extract".into()),
                is_mapped: true,
                map_index: "-1".into(),
                ..input()
            },
            &labels(),
        );
        let map = crumbs.last().unwrap();
        assert_eq!(map.value, "All Map Indexes");
        assert_eq!(map.state, None);
        assert!(!map.has_state);
    }

    #[test]
    fn the_iteration_level_needs_a_group_or_task() {
        let with_task = build_crumbs(
            &CrumbInput {
                run_id: Some("run".into()),
                task_id: Some("extract".into()),
                iteration: Some(("3".into(), Some("failed".into()))),
                ..input()
            },
            &labels(),
        );
        assert!(
            with_task
                .iter()
                .any(|crumb| crumb.kind == CrumbKind::Iteration)
        );
        let run_only = build_crumbs(
            &CrumbInput {
                run_id: Some("run".into()),
                iteration: Some(("3".into(), None)),
                ..input()
            },
            &labels(),
        );
        assert!(
            !run_only
                .iter()
                .any(|crumb| crumb.kind == CrumbKind::Iteration)
        );
    }

    #[test]
    fn tab_activation_ignores_the_trailing_slash_and_honours_match_paths() {
        let tab = NavTab::new("Details", "/dags/canary/details");
        assert!(tab_is_active("/dags/canary/details/", &tab));
        assert!(!tab_is_active("/dags/canary", &tab));
        let instances =
            NavTab::new("Instances", "/dags/canary/runs/1").matching(["mapped", "tasks"]);
        assert!(tab_is_active("/dags/canary/runs/1/tasks", &instances));
        assert!(tab_is_active("/dags/canary/runs/1/mapped", &instances));
        assert!(!tab_is_active("/dags/canary/runs/1/other", &instances));
    }

    #[test]
    fn run_limits_follow_the_upstream_breakpoints() {
        assert_eq!(
            width_based_config(500.0, false),
            RunLimitConfig {
                limit: 5,
                options: vec![1, 5, 10, 25, 50]
            }
        );
        assert_eq!(width_based_config(300.0, true).options, vec![1, 5]);
        assert_eq!(width_based_config(500.0, true).options, vec![1, 5, 10]);
        assert_eq!(width_based_config(1200.0, true).options, vec![1, 5, 10, 25]);
        assert_eq!(
            width_based_config(1700.0, true).options,
            vec![1, 5, 10, 25, 50]
        );
        assert_eq!(effective_limit(50, 300.0, true), 5);
        assert_eq!(effective_limit(50, 300.0, false), 50);
    }
}
