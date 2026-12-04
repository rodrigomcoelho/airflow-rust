//! The floating selection bar used by bulk actions on list pages.

use dioxus::prelude::*;

use crate::icons_gen::chakra_close;

/// A controlled Chakra `ActionBar` for selected rows.
///
/// Renders only while `open`, fixed at the bottom center, with
/// `bg.panel`, `shadow.md`, `radius l3`, and `padding 10/12` from the Chakra
/// recipe. Dismissal is explicit: the actions row should include an
/// [`ActionBarCloseTrigger`]. Clicking outside does not close the bar, matching
/// the upstream `closeOnInteractOutside={false}`.
///
/// Source: Chakra UI 3.37 `action-bar` recipe and
/// `airflow-core/src/airflow/ui/src/system-components/ActionBar`.
#[component]
pub fn ActionBar(
    #[props(default)] open: bool,
    #[props(default)] children: Element,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    if !open {
        return rsx! {};
    }
    rsx! {
        div {
            class: "airflow-actionbar",
            role: "region",
            ..attributes,
            div { class: "airflow-actionbar-content", {children} }
        }
    }
}

/// The dashed “N selected” label at the start of an [`ActionBar`].
#[component]
pub fn ActionBarSelectionTrigger(#[props(default)] children: Element) -> Element {
    rsx! {
        span { class: "airflow-actionbar-selection", {children} }
    }
}

/// The vertical divider between the selection count and the bulk actions.
#[component]
pub fn ActionBarSeparator() -> Element {
    rsx! {
        div { class: "airflow-actionbar-separator", role: "separator" }
    }
}

/// The close (“deselect all”) button at the end of an [`ActionBar`].
#[component]
pub fn ActionBarCloseTrigger(
    #[props(default)] on_close: Option<EventHandler<()>>,
    #[props(default = "Close".to_string())] label: String,
) -> Element {
    rsx! {
        button {
            r#type: "button",
            class: "airflow-actionbar-close",
            aria_label: label,
            onclick: move |_| {
                if let Some(handler) = on_close {
                    handler.call(());
                }
            },
            {chakra_close(None)}
        }
    }
}
