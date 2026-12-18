//! The right-panel tab strip (`layouts/Details/NavTabs.tsx`, Airflow 3.4.0).
//!
//! Each tab is a native anchor, never a Dioxus `Link`: a detail family that is not owned yet must
//! do a full page load into the React UI (ADR-109). Active state follows `NavTabs.tsx:56-68`:
//! the decoded path equals the tab's path ignoring one trailing slash, or the last segment is in
//! `match_paths`. Below 600 px a tab with an icon shows the icon only.

use dioxus::prelude::*;

use crate::plugins::icons::plug_icon;

use super::model::{NavTab, tab_is_active};

/// The tab strip. The width check is a CSS media query; the upstream measurement exists because
/// React cannot ask CSS for it, while here the browser can.
#[component]
pub fn NavTabs(tabs: Vec<NavTab>, current_path: String) -> Element {
    if tabs.is_empty() {
        return rsx! {};
    }
    rsx! {
        div { class: "detail-tabs",
            for tab in tabs {
                {
                    let active = tab_is_active(&current_path, &tab);
                    let label = tab.label.clone();
                    let icon = tab.icon.clone();
                    rsx! {
                        a {
                            key: "{tab.href}",
                            class: if active { "detail-tab detail-tab--active" } else { "detail-tab" },
                            href: airflow_ui_api::with_base(&tab.href),
                            title: label.clone(),
                            "aria-current": if active { "page" },
                            span { class: "detail-tab__box",
                                if let Some(icon) = icon {
                                    img {
                                        class: "detail-tab__icon",
                                        src: icon,
                                        alt: "",
                                        "aria-hidden": "true",
                                    }
                                } else if tab.href.contains("/plugin/") {
                                    span { class: "detail-tab__icon", aria_hidden: "true", {plug_icon()} }
                                }
                                span { class: "detail-tab__label", "data-label": label.clone(), "{label}" }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_strip_marks_only_the_active_tab() {
        use super::*;
        let tabs = vec![
            NavTab::new("Details", "/dags/canary/details"),
            NavTab::new("Code", "/dags/canary/code"),
        ];
        let html = dioxus_ssr::render_element(rsx! {
            NavTabs { tabs, current_path: "/dags/canary/details".to_string() }
        });
        assert!(html.contains("class=\"detail-tabs\""));
        assert!(html.contains("data-label=\"Details\""));
        assert_eq!(html.matches("aria-current=\"page\"").count(), 1);
        assert!(html.contains("Details"));
    }
}
