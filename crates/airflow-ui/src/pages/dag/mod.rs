//! RT-05/06/07/11: the Dag page family.
//!
//! Ports `pages/Dag/Dag.tsx` (Apache Airflow 3.4.0): the `DetailsLayout` shell with the Dag header
//! card and the tab strip, plus the four tabs this unit owns —
//! `/dags/{dag_id}` (Overview, RT-06), `/dags/{dag_id}/tasks` (RT-07),
//! `/dags/{dag_id}/details` (RT-11) and the shell/header they share (RT-05).
//!
//! The other tabs of the family (`runs`, `calendar`, `backfills`, `events`, `code`, `versions`)
//! keep their placeholder pages, so the route family is not handed to the front door yet: the
//! ownership manifest follows the whole family (`docs/MAP.md`, conflict rule). The tab strip uses
//! native anchors, so a click on an unported tab does a full page load into whatever serves it.
//!
//! Data comes from the shared detail reads (`data::detail`) and the Dag-page reads
//! (`data::dag`), which call `airflow-api-core` in process (ADR-118).

mod details;
mod header;
mod overview;
mod query;
mod tasks;

use dioxus::document::Title;
use dioxus::prelude::*;

use airflow_ui_widgets::charts::CHARTS_CSS;

use crate::data::config::use_config;
use crate::data::detail::{self, DagDetails, DagRunSummary};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::shell::use_shell;

use details::DagDetailsTable;
use header::{DagHeader, document_title};
use overview::OverviewTab;
use tasks::TasksTab;

const DAG_CSS: &str = include_str!("dag.css");

/// Which tab of the Dag family a route renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DagTab {
    Overview,
    Tasks,
    Details,
}

impl DagTab {
    /// The tab's URL, which is also the path the tab strip marks active.
    pub(crate) fn path(self, dag_id: &str) -> String {
        match self {
            Self::Overview => format!("/dags/{dag_id}"),
            Self::Tasks => format!("/dags/{dag_id}/tasks"),
            Self::Details => format!("/dags/{dag_id}/details"),
        }
    }
}

/// The Dag page: header, tabs and the selected tab's content.
#[component]
pub(crate) fn DagPage(dag_id: String, tab: DagTab) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());

    let dag_query = use_query(
        detail::dag_details_key(&dag_id),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_details(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let dag: Option<DagDetails> = dag_query.data.clone();

    let latest_query = use_query(
        detail::dag_run_list_key(&dag_id, "limit=1&order_by=-run_after"),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_runs(dag_id, Some("limit=1&order_by=-run_after".into()))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let latest_run: Option<DagRunSummary> = latest_query
        .data
        .as_ref()
        .and_then(|collection| collection.dag_runs.first().cloned());

    let title = document_title(dag.as_ref(), &dag_id);
    let tabs = dag_tabs(&shell, &dag_id, dag.as_ref());
    let current_path = tab.path(&dag_id);
    let header = rsx! {
        DagHeader { dag: dag.clone(), latest_run }
    };

    rsx! {
        Title { "{title} - {instance_name}" }
        style { dangerous_inner_html: "{DAG_CSS}\n{CHARTS_CSS}" }
        DetailsLayout {
            dag_id: dag_id.clone(),
            tabs,
            current_path,
            plugin_destination: "dag".to_string(),
            header: Some(header),
            {
                match tab {
                    DagTab::Overview => rsx! { OverviewTab { dag_id: dag_id.clone() } },
                    DagTab::Tasks => rsx! { TasksTab { dag_id: dag_id.clone() } },
                    DagTab::Details => rsx! {
                        if let Some(dag) = dag.clone() {
                            DagDetailsTable { dag }
                        }
                    },
                }
            }
        }
    }
}

/// The tab list of `Dag.tsx:49-60`: every standard tab in upstream order, Backfills only when the
/// Dag has a timetable (`displayTabs`), and the plugin tabs appended by `DetailsLayout`.
fn dag_tabs(
    shell: &crate::shell::ShellContext,
    dag_id: &str,
    dag: Option<&DagDetails>,
) -> Vec<NavTab> {
    let has_timetable = dag
        .map(|dag| dag.timetable_summary.is_some())
        .unwrap_or(true);
    let mut tabs = vec![
        NavTab::new(shell.t("dag", "tabs.overview"), format!("/dags/{dag_id}")),
        NavTab::new(shell.t("dag", "tabs.runs"), format!("/dags/{dag_id}/runs")),
        NavTab::new(
            shell.t("dag", "tabs.tasks"),
            format!("/dags/{dag_id}/tasks"),
        ),
        NavTab::new(
            shell.t("dag", "tabs.calendar"),
            format!("/dags/{dag_id}/calendar"),
        ),
    ];
    if has_timetable {
        tabs.push(NavTab::new(
            shell.t("dag", "tabs.backfills"),
            format!("/dags/{dag_id}/backfills"),
        ));
    }
    tabs.extend([
        NavTab::new(
            shell.t("dag", "tabs.auditLog"),
            format!("/dags/{dag_id}/events"),
        ),
        NavTab::new(shell.t("dag", "tabs.code"), format!("/dags/{dag_id}/code")),
        NavTab::new(
            shell.t("dag", "tabs.versions"),
            format!("/dags/{dag_id}/versions"),
        ),
        NavTab::new(
            shell.t("dag", "tabs.details"),
            format!("/dags/{dag_id}/details"),
        ),
    ]);
    tabs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_owned_tab_has_its_route() {
        assert_eq!(DagTab::Overview.path("etl"), "/dags/etl");
        assert_eq!(DagTab::Tasks.path("etl"), "/dags/etl/tasks");
        assert_eq!(DagTab::Details.path("etl"), "/dags/etl/details");
    }
}
