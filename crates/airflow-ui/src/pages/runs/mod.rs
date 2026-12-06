//! RT-03 `/dag_runs` and RT-04 `/task_instances`: the two global Airflow lists.
//!
//! Ports `pages/DagRuns` and `pages/TaskInstances` of Apache Airflow 3.4.0. Both are wrapped in
//! the shared `DagsLayout` sub-nav (`layouts/DagsLayout.tsx`) and read the public list routes
//! with the `~` every-scope sentinel, exactly like the React pages.
//!
//! Structure:
//! - `filters` owns the URL contract and the API query strings;
//! - `cells` owns the shared table cells (links, badges, JSON preview);
//! - `actions` owns the row and bulk dialogs;
//! - `dag_runs` and `task_instances` own the pages and their columns.

mod actions;
mod cells;
mod dag_runs;
mod filters;
mod icons;
mod preset_menu;
mod task_instances;

pub(crate) use dag_runs::DagRunsPage;
pub(crate) use task_instances::TaskInstancesPage;

/// Page recipes shared by both lists. Scoped under `.runs-page` so the shell stays untouched.
pub(crate) const RUNS_CSS: &str = include_str!("runs.css");

#[cfg(test)]
pub(crate) mod test_support {
    use dioxus::prelude::*;

    use crate::shell::{Bootstrap, ShellData};

    #[component]
    fn ShellFixture(children: Element) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = crate::shell::provide_shell_with(
            Bootstrap {
                language: "en".to_string(),
                timezone: "UTC".to_string(),
                ..Default::default()
            },
            ShellData::default(),
        );
        rsx! { {children} }
    }

    /// Renders a page fragment with the shell's translation/timezone context.
    pub(crate) fn render_with_shell(element: Element) -> String {
        dioxus_ssr::render_element(rsx! {
            ShellFixture { {element} }
        })
    }
}
