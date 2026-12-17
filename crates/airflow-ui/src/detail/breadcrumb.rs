//! The Dag/run/task breadcrumb and its switchers (`DagBreadcrumb.tsx`, `CrumbSwitcher.tsx`).
//!
//! Faithful details: the run level is always on the bar, so any page of a Dag can jump straight to
//! a run; the Dag and run levels are two-part controls (a naming half and a chevron that opens a
//! search); the search filters the rows the parent already loaded. Upstream starts with 10 rows and
//! queries the API on input; the shell loads 50 rows once and filters locally. That is a named
//! shortcut, not a silent difference: a deployment with more than 50 Dags still reaches the rest
//! through the Dags list, and Wave 2 can pass an API search callback when it owns the route.
//!
//! The crumb shapes are Chakra's wedges: a notch at the start and a point at the end, except the
//! first and last levels. `BreadcrumbRow` uses `overflow: hidden` and `width: fit-content`.

use dioxus::prelude::*;

use airflow_ui_kit::StateBadge;
use airflow_ui_kit::state::TaskState;

use super::model::{Crumb, CrumbKind, CrumbSwitcher};

/// One row in a switcher list. `href` is the full detail URL for the sibling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwitchOption {
    pub label: String,
    pub state: Option<String>,
    pub href: String,
}

/// Translated labels the breadcrumb needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BreadcrumbLabels {
    /// The level captions used by the pure trail builder.
    pub crumb: super::model::CrumbLabels,
    pub row: String,
    pub switch_dag: String,
    pub switch_run: String,
    pub switch_map_index: String,
    pub search_dags: String,
    pub search_runs: String,
    pub search_map_indexes: String,
    pub no_results: String,
    pub all_map_indexes: String,
}

/// The trail plus the sibling lists behind its switchers.
#[component]
pub fn Breadcrumb(
    crumbs: Vec<Crumb>,
    labels: BreadcrumbLabels,
    #[props(default)] dag_options: Vec<SwitchOption>,
    #[props(default)] run_options: Vec<SwitchOption>,
    #[props(default)] map_options: Vec<SwitchOption>,
    on_navigate: EventHandler<String>,
) -> Element {
    let mut open = use_signal(|| None::<usize>);
    let mut query = use_signal(String::new);
    let last = crumbs.len().saturating_sub(1);
    rsx! {
        nav {
            class: "detail-breadcrumb",
            "data-testid": "dag-breadcrumb",
            "aria-label": labels.row,
            for (index, crumb) in crumbs.into_iter().enumerate() {
                {
                    let is_first = index == 0;
                    let is_last = index == last;
                    let options = match crumb.switcher {
                        Some(CrumbSwitcher::Dag) => dag_options.clone(),
                        Some(CrumbSwitcher::Run) => run_options.clone(),
                        Some(CrumbSwitcher::MapIndex) => map_options.clone(),
                        _ => Vec::new(),
                    };
                    let switcher = crumb
                        .switcher
                        .filter(|_| !options.is_empty())
                        .map(|kind| match kind {
                            CrumbSwitcher::Dag => labels.switch_dag.clone(),
                            CrumbSwitcher::Run => labels.switch_run.clone(),
                            CrumbSwitcher::MapIndex => labels.switch_map_index.clone(),
                            CrumbSwitcher::Iteration => String::new(),
                        });
                    let placeholder = match crumb.switcher {
                        Some(CrumbSwitcher::Dag) => labels.search_dags.clone(),
                        Some(CrumbSwitcher::Run) => labels.search_runs.clone(),
                        Some(CrumbSwitcher::MapIndex) => labels.search_map_indexes.clone(),
                        _ => String::new(),
                    };
                    let is_open = open() == Some(index);
                    let needle = query().to_lowercase();
                    let filtered: Vec<SwitchOption> = options
                        .into_iter()
                        .filter(|option| needle.is_empty() || option.label.to_lowercase().contains(&needle))
                        .collect();
                    let test_id = match crumb.kind {
                        CrumbKind::Dag => "switch-dag",
                        CrumbKind::AllRuns | CrumbKind::DagRun => "switch-dag-run",
                        CrumbKind::MapIndex => "switch-map-index",
                        _ => "switch-crumb",
                    };
                    rsx! {
                        div {
                            key: "{index}-{crumb.value}",
                            class: "detail-crumb",
                            class: if is_first { "detail-crumb--first" },
                            class: if is_last { "detail-crumb--last" },
                                        div { class: "detail-crumb__segment",
                                if let Some(href) = crumb.href.clone() {
                                    a {
                                        class: "detail-crumb__naming",
                                        class: if switcher.is_some() { "detail-crumb__naming--switcher" },
                                        href: airflow_ui_api::with_base(&href),
                                        CrumbStack {
                                            caption: crumb.caption.clone(),
                                            value: crumb.value.clone(),
                                            state: crumb.state.clone(),
                                            has_state: crumb.has_state,
                                            is_current: is_last,
                                        }
                                    }
                                } else {
                                    span {
                                        class: "detail-crumb__naming",
                                        class: if switcher.is_some() { "detail-crumb__naming--switcher" },
                                        CrumbStack {
                                            caption: crumb.caption.clone(),
                                            value: crumb.value.clone(),
                                            state: crumb.state.clone(),
                                            has_state: crumb.has_state,
                                            is_current: is_last,
                                        }
                                    }
                                }
                                if let Some(label) = switcher {
                                    span { class: "detail-crumb__divider", aria_hidden: "true" }
                                    button {
                                        r#type: "button",
                                        class: "detail-crumb__chevron",
                                        "aria-label": label.clone(),
                                        title: label,
                                        "aria-haspopup": "listbox",
                                        "aria-expanded": is_open,
                                        "data-testid": test_id,
                                        onclick: move |_| {
                                            if open() == Some(index) {
                                                open.set(None);
                                            } else {
                                                query.set(String::new());
                                                open.set(Some(index));
                                            }
                                        },
                                        {chevron_expand()}
                                    }
                                }
                            }
                            if is_open {
                                div { class: "detail-switcher", role: "dialog",
                                    "data-testid": "{test_id}-popover",
                                    input {
                                        r#type: "search",
                                        class: "detail-switcher__search",
                                        value: "{query}",
                                        placeholder: placeholder.clone(),
                                        autofocus: true,
                                        oninput: move |event| query.set(event.value()),
                                        onkeydown: move |event| {
                                            if event.key() == Key::Escape {
                                                open.set(None);
                                            }
                                        },
                                    }
                                    if filtered.is_empty() {
                                        p { class: "detail-switcher__empty", "{labels.no_results}" }
                                    } else {
                                        ul { class: "detail-switcher__list", role: "listbox",
                                            for option in filtered {
                                                li { role: "option", key: "{option.href}",
                                                    button {
                                                        r#type: "button",
                                                        class: "detail-switcher__option",
                                                        onclick: {
                                                            let href = option.href.clone();
                                                            move |_| {
                                                                open.set(None);
                                                                on_navigate.call(href.clone());
                                                            }
                                                        },
                                                        StateBadge {
                                                            state: option.state.as_deref().and_then(TaskState::from_api),
                                                            size: airflow_ui_kit::BadgeSize::Xs,
                                                        }
                                                        span { class: "detail-switcher__label", "{option.label}" }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A level's two lines: muted caption above, value plus optional state badge.
#[component]
fn CrumbStack(
    caption: String,
    value: String,
    #[props(default)] state: Option<String>,
    #[props(default)] has_state: bool,
    #[props(default)] is_current: bool,
) -> Element {
    rsx! {
        span { class: "detail-crumb__caption", "{caption}" }
        span { class: "detail-crumb__value-row",
            span {
                class: if is_current { "detail-crumb__value detail-crumb__value--current" } else { "detail-crumb__value" },
                "{value}"
            }
            if has_state {
                StateBadge {
                    state: state.as_deref().and_then(TaskState::from_api),
                    size: airflow_ui_kit::BadgeSize::Xs,
                    class: if state.is_none() { "detail-crumb__state detail-crumb__state--pending" } else { "detail-crumb__state" },
                }
            }
        }
    }
}

/// `BsChevronExpand` (react-icons/bs): two opposing filled chevrons.
fn chevron_expand() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "16",
            height: "16",
            view_box: "0 0 16 16",
            fill: "currentColor",
            stroke_width: "0",
            path {
                fill_rule: "evenodd",
                d: "M3.646 9.146a.5.5 0 0 1 .708 0L8 12.793l3.646-3.647a.5.5 0 0 1 .708.708l-4 4a.5.5 0 0 1-.708 0l-4-4a.5.5 0 0 1 0-.708m0-2.292a.5.5 0 0 0 .708 0L8 3.207l3.646 3.647a.5.5 0 0 0 .708-.708l-4-4a.5.5 0 0 0-.708 0l-4 4a.5.5 0 0 0 0 .708"
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::detail::model::{Crumb, CrumbKind};

    fn labels() -> BreadcrumbLabels {
        BreadcrumbLabels {
            crumb: crate::detail::model::CrumbLabels {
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
            },
            row: "Breadcrumb".into(),
            switch_dag: "Switch Dag".into(),
            switch_run: "Switch Dag Run".into(),
            switch_map_index: "Switch Map Index".into(),
            search_dags: "Search Dags".into(),
            search_runs: "Search Dag Runs".into(),
            search_map_indexes: "Search Map Indexes".into(),
            no_results: "No results found".into(),
            all_map_indexes: "All Map Indexes".into(),
        }
    }

    #[component]
    fn TestBreadcrumb() -> Element {
        let crumbs = vec![
            Crumb {
                kind: CrumbKind::Dag,
                caption: "Dag".into(),
                value: "Canary".into(),
                href: Some("/dags/canary".into()),
                state: None,
                has_state: false,
                switcher: Some(CrumbSwitcher::Dag),
            },
            Crumb {
                kind: CrumbKind::AllRuns,
                caption: "Dag Run".into(),
                value: "All Runs".into(),
                href: Some("/dags/canary/runs".into()),
                state: None,
                has_state: false,
                switcher: Some(CrumbSwitcher::Run),
            },
        ];
        rsx! {
            Breadcrumb {
                crumbs,
                labels: labels(),
                dag_options: vec![SwitchOption {
                    label: "Canary".into(),
                    state: None,
                    href: "/dags/canary".into(),
                }],
                on_navigate: move |_| {},
            }
        }
    }

    #[test]
    fn the_trail_renders_every_level_and_only_the_switchers_with_rows() {
        let html = dioxus_ssr::render_element(rsx! { TestBreadcrumb {} });
        assert!(html.contains("data-testid=\"dag-breadcrumb\""));
        assert_eq!(html.matches("detail-crumb--").count(), 2);
        // Only the Dag level has rows; the run switcher stays a plain naming half.
        assert!(html.contains("data-testid=\"switch-dag\""));
        assert!(!html.contains("data-testid=\"switch-dag-run\""));
        assert!(html.contains("href=\"/dags/canary\""));
        assert!(html.contains("Canary"));
        assert!(html.contains("All Runs"));
    }
}
