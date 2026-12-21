//! `BaseLayout`, the Dags sub-nav and the base plugin slot.
//!
//! Ports `layouts/BaseLayout.tsx`, `layouts/DagsLayout.tsx` and `layouts/Details/NavTabs.tsx`.
//! `BaseLayout` is the router layout in `routes.rs`: it renders the fixed nav, the scrollable
//! `main-content` box and the current page through `Outlet`.
//!
//! `DagsLayout` is the sub-nav of the global Dag Runs and Task Instances pages
//! (`/dag_runs`, `/task_instances`). Those pages wrap their content in it when they are ported;
//! it is not a router layout of its own because the frozen route table keeps both URLs flat.

use dioxus::prelude::*;

use airflow_ui_kit::Stylesheet;

use crate::Route;
use crate::shell::context::use_shell;
use crate::shell::error_page::{ErrorPage, RouteError};
use crate::shell::nav::Nav;
use crate::shell::preferences::apply_document_attributes;

/// The Chakra reset pieces and the shell recipes.
const SHELL_CSS: &str = include_str!("shell.css");

/// The router layout: global styles, the sidebar and the page outlet.
#[component]
pub fn BaseLayout() -> Element {
    let shell = use_shell();
    let route = use_route::<Route>();
    let current_path = route.to_string();
    let on_dags = crate::shell::dags_search::is_dags_list_path(&current_path);
    let initial_search = if on_dags {
        crate::shell::dags_search::dags_list_search_from_query(
            &crate::detail::query::current_query().to_query_string(),
        )
    } else {
        String::new()
    };
    let dags_search = crate::shell::dags_search::provide_dags_list_search(initial_search);
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_effect(move || {
        if !on_dags {
            let stored = crate::shell::dags_search::stored_dags_search();
            if !stored.is_empty() {
                dags_search.set(stored);
            }
        }
    });
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    let _ = dags_search;

    // `<html lang dir>` lives outside the VDOM (ADR-119). The inline script in `index.html`
    // applies it before the first paint; this effect keeps it in sync after a language/theme
    // change and after hydration.
    use_effect(move || {
        let direction = shell.direction();
        apply_document_attributes(&shell.language(), direction.as_str(), shell.color_mode());
    });

    // React users have the same keys in localStorage but no cookies yet. Migrating after
    // hydration keeps the first client render identical to SSR.
    #[cfg(target_arch = "wasm32")]
    use_effect(move || {
        spawn(async move {
            if let Some(snapshot) = crate::shell::preferences::browser_snapshot().await {
                shell.migrate_legacy_storage(&snapshot);
            }
        });
    });

    // `prefers-color-scheme` changes resolve `system` without a reload.
    #[cfg(target_arch = "wasm32")]
    use_future(move || async move {
        let mut listener = crate::shell::preferences::watch_system_color_mode();
        while let Ok(dark) = listener.recv::<bool>().await {
            shell.set_system_is_dark(dark);
        }
    });

    rsx! {
        Stylesheet {}
        style { dangerous_inner_html: SHELL_CSS }
        div { class: "airflow-shell",
            Nav { current_path }
            div {
                class: "airflow-main-content",
                "data-testid": "main-content",
                BasePluginSlot {}
                // `router.tsx:312-315` renders the same error page as the router `errorElement`
                // inside `BaseLayout`; the boundary keeps the nav and the plugin slot mounted.
                ErrorBoundary {
                    handle_error: move |errors: ErrorContext| {
                        let message = errors.error().map(|error| error.to_string());
                        rsx! {
                            ErrorPage {
                                error: match message {
                                    Some(message) => RouteError::Message(message),
                                    None => RouteError::NotFound,
                                },
                            }
                        }
                    },
                    Outlet::<Route> {}
                }
            }
        }
    }
}

/// The three tabs of `DagsLayout.tsx:21-25`.
///
/// Exact matching copies the `NavLink end` behavior: `/dags/<id>` does not keep the Dags tab
/// highlighted in this sub-nav.
#[component]
pub fn DagsNav(current_path: String) -> Element {
    let shell = use_shell();
    let dags_href = crate::shell::dags_search::remembered_dags_href();
    let tabs = [
        ("/dags".to_string(), "nav.dags", dags_href),
        (
            "/dag_runs".to_string(),
            "dagRun_other",
            "/dag_runs".to_string(),
        ),
        (
            "/task_instances".to_string(),
            "taskInstance_other",
            "/task_instances".to_string(),
        ),
    ];
    rsx! {
        div { class: "airflow-nav-tabs",
            for (path, key, href) in tabs {
                {
                    let label = shell.t("common", key);
                    let active = same_path(&path, &current_path);
                    rsx! {
                        a {
                            href: airflow_ui_api::with_base(&href),
                            class: if active {
                                "airflow-nav-tab airflow-nav-tab--active"
                            } else {
                                "airflow-nav-tab"
                            },
                            "aria-current": if active { "page" },
                            title: label.clone(),
                            span { class: "airflow-nav-tab__label", "data-label": label.clone(), "{label}" }
                        }
                    }
                }
            }
        }
    }
}

/// The Dags sub-nav plus the page. Pages call this inside their route component.
#[component]
pub fn DagsLayout(children: Element) -> Element {
    let route = use_route::<Route>();
    rsx! {
        DagsLayoutView { current_path: route.to_string(), {children} }
    }
}

/// The presentational `DagsLayout`; tests and embedded shells pass the path explicitly.
#[component]
pub fn DagsLayoutView(current_path: String, children: Element) -> Element {
    rsx! {
        div {
            DagsNav { current_path }
            {children}
        }
    }
}

/// The `base` destination of `react_apps` renders above every page (`BaseLayout.tsx:41-44,
/// 121-123`); without a base plugin it renders nothing.
#[component]
pub fn BasePluginSlot() -> Element {
    rsx! {
        crate::plugins::PluginSlot { destination: crate::plugins::BASE.to_string() }
    }
}

fn same_path(target: &str, path: &str) -> bool {
    let normalize = |value: &str| {
        value
            .split(['?', '#'])
            .next()
            .unwrap_or(value)
            .trim_end_matches('/')
            .to_string()
    };
    normalize(target) == normalize(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dags_tabs_match_exactly() {
        assert!(same_path("/dags", "/dags"));
        assert!(same_path("/dags", "/dags/"));
        assert!(same_path("/dag_runs", "/dag_runs?page=2"));
        assert!(!same_path("/dags", "/dags/canary"));
        assert!(!same_path("/dag_runs", "/dags"));
    }
}
