//! The `AdvancedSearchToggle` (match anywhere) button used by pills and the
//! search bar.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/AdvancedSearchToggle.tsx`.
//! The "on" variant is a solid brand addon; "off" is a muted one. It is a
//! button rather than a switch so it can live inside a rounded pill without
//! changing the pill's height.

use dioxus::prelude::*;

use super::icons;

/// Where the toggle is rendered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AdvancedSearchVariant {
    /// Free-floating icon button next to a search bar.
    #[default]
    Standalone,
    /// Flush-right addon inside a rounded editor, mirroring the label on the left.
    Addon,
}

/// A match-anywhere toggle with the upstream ARIA contract.
#[component]
pub fn AdvancedSearchToggle(
    enabled: bool,
    #[props(default)] on_toggle: Option<EventHandler<bool>>,
    #[props(default)] variant: AdvancedSearchVariant,
    #[props(default = "Match anywhere".to_string())] title: String,
    #[props(default = "Match anywhere in the value (substring search). Slower on large deployments because it can't use the default B-tree index.".to_string())]
    description: String,
) -> Element {
    let pressed = if enabled { "true" } else { "false" };
    let onclick = move |_| {
        if let Some(handler) = on_toggle {
            handler.call(!enabled);
        }
    };
    // Keep focus on the pill's input so toggling does not collapse the pill.
    let onmousedown = move |event: MouseEvent| {
        event.prevent_default();
    };
    let tooltip = format!("{title}\n{description}");

    match variant {
        AdvancedSearchVariant::Addon => rsx! {
            button {
                r#type: "button",
                class: "airflow-filter-editor-advanced",
                "aria-label": "Toggle match-anywhere search",
                "aria-pressed": pressed,
                "data-testid": "advanced-search-toggle",
                title: tooltip,
                onclick,
                onmousedown,
                {icons::regex(Some(16))}
            }
        },
        AdvancedSearchVariant::Standalone => rsx! {
            button {
                r#type: "button",
                class: "airflow-search-advanced",
                "aria-label": "Toggle match-anywhere search",
                "aria-pressed": pressed,
                "data-testid": "advanced-search-toggle",
                title: tooltip,
                onclick,
                onmousedown,
                {icons::regex(Some(16))}
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(element: Element) -> String {
        dioxus_ssr::render_element(element)
    }

    #[test]
    fn addon_variant_keeps_the_pressed_state_and_testid() {
        let html = render(rsx! {
            AdvancedSearchToggle { enabled: true, variant: AdvancedSearchVariant::Addon }
        });
        assert!(html.contains(r#"data-testid="advanced-search-toggle""#));
        assert!(html.contains(r#"aria-pressed="true""#));
        assert!(html.contains("airflow-filter-editor-advanced"));
        assert!(html.contains(r#"aria-label="Toggle match-anywhere search""#));
        assert!(html.contains("<svg"));
    }

    #[test]
    fn standalone_variant_reports_off() {
        let html = render(rsx! { AdvancedSearchToggle { enabled: false } });
        assert!(html.contains(r#"aria-pressed="false""#));
        assert!(html.contains("airflow-search-advanced"));
    }
}
