//! The right-panel tab strip (`layouts/Details/NavTabs.tsx`, Airflow 3.4.1).
//!
//! Each tab is a native anchor, never a Dioxus `Link`: a detail family that is not owned yet must
//! do a full page load into the React UI (ADR-109). Active state follows `NavTabs.tsx`: the
//! decoded path equals the tab's path ignoring one trailing slash, or the last segment is in
//! `match_paths`. Tabs that do not fit move behind the "More" menu, keeping the active tab visible.

use dioxus::prelude::*;

use crate::plugins::icons::plug_icon;
use crate::shell::ShellContext;

use super::model::{NavTab, tab_is_active};

fn tab_box(tab: &NavTab, show_labels: bool) -> Element {
    let label = tab.label.clone();
    let icon = tab.icon.clone();
    let plugin_icon = icon.is_none() && tab.href.contains("/plugin/");
    let has_icon = icon.is_some() || plugin_icon;
    // `NavTabs.tsx:112-137`: icons show alone in a narrow panel; at full width the label shows
    // alone unless the plugin opted into `show_icon_with_label`.
    let show_icon = has_icon && (!show_labels || tab.show_icon_with_label);
    let show_label = show_labels || !has_icon;
    rsx! {
        span { class: "detail-tab__box",
            if show_icon {
                if let Some(icon) = icon {
                    img {
                        class: "detail-tab__icon",
                        src: icon,
                        alt: "",
                        "aria-hidden": "true",
                    }
                } else {
                    span { class: "detail-tab__icon", "aria-hidden": "true", {plug_icon()} }
                }
            }
            if show_label {
                span { class: "detail-tab__label", "data-label": label.clone(), "{label}" }
            }
        }
    }
}

fn chevron_down() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "1em",
            height: "1em",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            polyline { points: "6 9 12 15 18 9" }
        }
    }
}

fn horizontal_more() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "1em",
            height: "1em",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            circle { cx: "12", cy: "12", r: "1" }
            circle { cx: "19", cy: "12", r: "1" }
            circle { cx: "5", cy: "12", r: "1" }
        }
    }
}

fn more_content(show_labels: bool, more_text: &str) -> Element {
    if show_labels {
        rsx! {
            span { class: "detail-tabs__more-label",
                "{more_text}"
                {chevron_down()}
            }
        }
    } else {
        rsx! { {horizontal_more()} }
    }
}

/// Plain left-click without modifiers: the one gesture where the reference's client router
/// applies persistent filters from the live URL. Modified clicks and the like fall through to
/// the browser's normal anchor behaviour.
fn is_plain_click(event: &MouseEvent) -> bool {
    let modifiers = event.modifiers();
    let primary = matches!(
        event.trigger_button(),
        None | Some(dioxus::html::input_data::MouseButton::Primary)
    );
    primary && !modifiers.shift() && !modifiers.ctrl() && !modifiers.alt() && !modifiers.meta()
}

fn merged_tab_href(href: &str, current_search: &str) -> String {
    airflow_ui_api::merge_persistent_search_href(href, current_search)
}

/// A full-page navigation to the tab with persistent filters recomputed from the live URL,
/// which keeps the unowned-tab fallback intact while matching `NavLink`'s query merging.
fn open_tab(href: &str, fallback_search: &str, event: MouseEvent) {
    if !is_plain_click(&event) {
        return;
    }
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        if let Some(window) = web_sys::window() {
            let live = window.location().search().ok().unwrap_or_default();
            let live = live.strip_prefix('?').unwrap_or(&live);
            let target = merged_tab_href(href, live);
            event.prevent_default();
            let _ = window
                .location()
                .assign(&airflow_ui_api::with_base(&target));
            return;
        }
    }
    let _ = (href, fallback_search, event);
}

/// The tab strip. Widths are measured from the hidden copy, like `NavTabs.tsx`'s
/// `useLayoutEffect`, then tabs that do not fit move behind the More menu.
#[component]
pub fn NavTabs(
    tabs: Vec<NavTab>,
    current_path: String,
    /// The current URL query; persistent filter keys are merged into every tab link.
    #[props(default)]
    current_search: String,
) -> Element {
    if tabs.is_empty() {
        return rsx! {};
    }
    let more_text = try_consume_context::<ShellContext>()
        .map(|shell| shell.t("common", "moreTabs"))
        .unwrap_or_else(|| "More".to_string());
    let tab_count = tabs.len();
    let labels_key = tabs
        .iter()
        .map(|tab| tab.label.as_str())
        .collect::<Vec<_>>()
        .join("\0");
    // (container width, one measured width per tab, measured More width).
    #[allow(unused_mut)]
    let mut dimensions = use_signal(|| (0.0_f64, Vec::<f64>::new(), 0.0_f64));
    let mut menu_open = use_signal(|| false);
    let (container_width, widths, more_width) = dimensions();
    // Treat the pre-measurement width as desktop so first paint/SSR keeps the labels.
    let show_labels = container_width == 0.0 || container_width > 600.0;

    let refresh = move || {
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        spawn(async move {
            let measured = dioxus::document::eval(
                "await document.fonts.ready;\
                 const strip = document.querySelector('.detail-tabs');\
                 const row = strip && strip.querySelector('.detail-tabs__measure-row');\
                 if (!strip || !row) return [];\
                 const boxes = Array.from(row.querySelectorAll('.detail-tab__box'));\
                 return [strip.getBoundingClientRect().width, ...boxes.map((box) => box.getBoundingClientRect().width)];",
            )
            .join::<Vec<f64>>()
            .await;
            let Ok(values) = measured else { return };
            let Some((container, rest)) = values.split_first() else {
                return;
            };
            let Some((more, tab_widths)) = rest.split_last() else {
                return;
            };
            if tab_widths.len() != tab_count {
                return;
            }
            let next = (*container, tab_widths.to_vec(), *more);
            if dimensions() != next {
                dimensions.set(next);
            }
        });
    };
    // Re-measure once layout/fonts settle and whenever the labels or label mode change.
    use_effect(use_reactive(
        (&show_labels, &tab_count, &more_text, &labels_key),
        move |(_, _, _, _)| refresh(),
    ));

    let active_index = tabs
        .iter()
        .position(|tab| tab_is_active(&current_path, tab));
    let mut visible = vec![true; tabs.len()];
    if container_width > 0.0
        && widths.len() == tabs.len()
        && widths.iter().sum::<f64>() > container_width
    {
        visible.fill(false);
        if let Some(active) = active_index {
            visible[active] = true;
        }
        let active_width = active_index
            .and_then(|index| widths.get(index))
            .copied()
            .unwrap_or(0.0);
        let mut available = container_width - more_width - active_width;
        let mut full = false;
        for (index, width) in widths.iter().enumerate() {
            if Some(index) == active_index {
                continue;
            }
            if !full && *width <= available {
                available -= *width;
                visible[index] = true;
            } else {
                full = true;
            }
        }
    }
    let overflow_tabs: Vec<NavTab> = tabs
        .iter()
        .enumerate()
        .filter(|(index, _)| !visible[*index])
        .map(|(_, tab)| tab.clone())
        .collect();

    rsx! {
        div {
            class: "detail-tabs",
            onresize: move |_| refresh(),
            onkeydown: move |event: KeyboardEvent| {
                if event.key() == Key::Escape && menu_open() {
                    menu_open.set(false);
                }
            },
            for (index, tab) in tabs.iter().enumerate() {
                if visible[index] {
                    {
                        let active = Some(index) == active_index;
                        let label = tab.label.clone();
                        let href = merged_tab_href(&tab.href, &current_search);
                        let raw_href = tab.href.clone();
                        let search = current_search.clone();
                        rsx! {
                            a {
                                key: "{tab.href}",
                                class: if active {
                                    "detail-tab detail-tab--active"
                                } else {
                                    "detail-tab"
                                },
                                href: airflow_ui_api::with_base(&href),
                                title: label.clone(),
                                "aria-current": if active { "page" },
                                onclick: move |event| open_tab(&raw_href, &search, event),
                                {tab_box(tab, show_labels)}
                            }
                        }
                    }
                }
            }
            if !overflow_tabs.is_empty() {
                button {
                    r#type: "button",
                    class: "detail-tab__box detail-tabs__more",
                    aria_label: more_text.clone(),
                    "aria-haspopup": "menu",
                    "aria-expanded": if menu_open() { "true" } else { "false" },
                    "data-testid": "nav-tabs-more",
                    title: more_text.clone(),
                    onclick: move |_| menu_open.toggle(),
                    {more_content(show_labels, &more_text)}
                }
                if menu_open() {
                    div {
                        class: "detail-tabs__backdrop",
                        onclick: move |_| menu_open.set(false),
                    }
                    div { class: "detail-tabs__menu", role: "menu",
                        for tab in overflow_tabs.iter() {
                            a {
                                key: "{tab.href}",
                                class: "detail-tabs__menu-item",
                                role: "menuitem",
                                href: airflow_ui_api::with_base(merged_tab_href(&tab.href, &current_search)),
                                title: tab.label.clone(),
                                onclick: {
                                    let href = tab.href.clone();
                                    let search = current_search.clone();
                                    move |event| {
                                        if is_plain_click(&event) {
                                            menu_open.set(false);
                                        }
                                        open_tab(&href, &search, event);
                                    }
                                },
                                "{tab.label}"
                            }
                        }
                    }
                }
            }
            div { class: "detail-tabs__measure", "aria-hidden": "true",
                div { class: "detail-tabs__measure-row",
                    for tab in tabs.iter() {
                        div { class: "detail-tab detail-tab--active", key: "{tab.href}",
                            {tab_box(tab, show_labels)}
                        }
                    }
                    div { class: "detail-tab",
                        span { class: "detail-tab__box detail-tabs__more",
                            {more_content(show_labels, &more_text)}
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
        assert!(html.contains("detail-tabs__measure-row"));
    }

    #[test]
    fn a_plugin_tab_keeps_its_icon_beside_the_label_only_when_asked() {
        use super::*;
        let tabs = vec![
            NavTab::new("Warehouse", "/dags/canary/plugin/warehouse")
                .with_icon(Some("/icon.svg".to_string()))
                .with_show_icon_with_label(true),
            NavTab::new("Plain", "/dags/canary/plugin/plain")
                .with_icon(Some("/icon.svg".to_string())),
        ];
        let html = dioxus_ssr::render_element(rsx! {
            NavTabs { tabs, current_path: "/dags/canary/details".to_string() }
        });
        let warehouse = html.find("Warehouse").expect("warehouse tab");
        let start = html[..warehouse].rfind("<a ").expect("warehouse anchor");
        let end = html[warehouse..]
            .find("</a>")
            .map(|offset| warehouse + offset)
            .unwrap_or(html.len());
        assert!(
            html[start..end].contains("detail-tab__icon"),
            "{}",
            &html[start..end]
        );
        assert!(html[start..end].contains("detail-tab__label"));

        let plain = html.find("Plain").expect("plain tab");
        let start = html[..plain].rfind("<a ").expect("plain anchor");
        let end = html[plain..]
            .find("</a>")
            .map(|offset| plain + offset)
            .unwrap_or(html.len());
        assert!(
            !html[start..end].contains("detail-tab__icon"),
            "{}",
            &html[start..end]
        );
        assert!(html[start..end].contains("detail-tab__label"));
    }

    #[test]
    fn persistent_filters_are_merged_into_tab_hrefs_and_target_query_wins() {
        use super::*;
        let tabs = vec![
            NavTab::new("Details", "/dags/canary/details"),
            NavTab::new(
                "Region",
                "/dags/canary/runs/r/tasks/t?try_number=2&region_id=r",
            ),
        ];
        let html = dioxus_ssr::render_element(rsx! {
            NavTabs {
                tabs,
                current_path: "/dags/canary/details".to_string(),
                current_search: "try_number=5&region_id=a&state=failed&log_search=foo&offset=1".to_string(),
            }
        });
        assert!(
            html.contains("/dags/canary/details?state=failed&#38;log_search=foo"),
            "{html}"
        );
        assert!(
            html.contains("/dags/canary/runs/r/tasks/t?try_number=2&#38;region_id=r&#38;state=failed&#38;log_search=foo"),
            "{html}"
        );
    }
}
