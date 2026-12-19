//! `SearchBar`: the compact search input used above lists.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/SearchBar.tsx`. The
//! input debounces upstream by 200 ms; the kit emits on every keystroke and
//! leaves debouncing to the page (the URL writer is idempotent). Rendering is
//! otherwise the same: an sm InputGroup capped at 300 px, a leading search
//! icon, a clear button once there is text, and an optional match-anywhere
//! toggle.

use dioxus::prelude::*;

use super::advanced::{AdvancedSearchToggle, AdvancedSearchVariant};
use super::icons;

/// Search input with clear and optional advanced-search controls.
#[component]
pub fn SearchBar(
    #[props(default)] default_value: String,
    placeholder: String,
    #[props(default)] on_change: Option<EventHandler<String>>,
    /// When true, no keyboard shortcut is advertised on the placeholder.
    #[props(default)]
    hotkey_disabled: bool,
    /// The formatted shortcut shown after the placeholder, e.g. `⌘+K`.
    #[props(default)]
    hotkey: Option<String>,
    /// `Some` shows the match-anywhere toggle; the bool is its state.
    #[props(default)]
    advanced_search: Option<bool>,
    #[props(default)] on_advanced_search_change: Option<EventHandler<bool>>,
    #[props(default = "Clear search".to_string())] clear_label: String,
) -> Element {
    let mut value = use_signal(|| default_value.clone());

    // Adopt external defaults (a preset applied, the URL changed). `last_sent`
    // mirrors upstream so typing is never clobbered by the parent echoing back.
    let mut last_sent = use_signal(|| default_value.clone());
    use_effect(use_reactive((&default_value,), move |(default_value,)| {
        if default_value != last_sent() {
            value.set(default_value.clone());
            last_sent.set(default_value);
        }
    }));

    let mut emit = move |next: String| {
        last_sent.set(next.clone());
        value.set(next.clone());
        if let Some(handler) = on_change {
            handler.call(next);
        }
    };

    let aria_label = placeholder.clone();
    let placeholder = match (hotkey_disabled, hotkey.as_deref()) {
        (false, Some(hotkey)) if !hotkey.is_empty() => format!("{placeholder} ({hotkey})"),
        _ => placeholder,
    };
    let current = value();
    let has_value = !current.is_empty();
    let show_toggle = advanced_search.is_some();

    rsx! {
        div { class: "airflow-search-bar",
            span { class: "airflow-search-bar-leading", {icons::search(Some(16))} }
            input {
                r#type: "text",
                "data-testid": "search-dags",
                "aria-label": aria_label,
                placeholder,
                value: current.clone(),
                oninput: move |event| emit(event.value()),
            }
            if has_value || show_toggle {
                div { class: "airflow-search-bar-trailing",
                    if has_value {
                        button {
                            r#type: "button",
                            class: "airflow-search-clear",
                            "aria-label": clear_label,
                            "data-testid": "clear-search",
                            onclick: move |_| emit(String::new()),
                            {icons::x(Some(16))}
                        }
                    }
                    if let Some(enabled) = advanced_search {
                        AdvancedSearchToggle {
                            enabled,
                            on_toggle: move |next| {
                                if let Some(handler) = on_advanced_search_change {
                                    handler.call(next);
                                }
                            },
                            variant: AdvancedSearchVariant::Standalone,
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(element: Element) -> String {
        dioxus_ssr::render_element(element)
    }

    #[test]
    fn renders_placeholder_hotkey_and_search_testid() {
        let html = render(rsx! {
            SearchBar { placeholder: "Search Dags".to_string(), hotkey: Some("Ctrl+K".to_string()) }
        });
        assert!(html.contains(r#"data-testid="search-dags""#));
        assert!(html.contains(r#"aria-label="Search Dags""#));
        assert!(html.contains(r#"placeholder="Search Dags (Ctrl+K)""#));
        assert!(html.contains("airflow-search-bar-leading"));
        assert!(!html.contains(r#"data-testid="clear-search""#));
    }

    #[test]
    fn hotkey_disabled_leaves_the_placeholder_alone() {
        let html = render(rsx! {
            SearchBar {
                placeholder: "Search Dags".to_string(),
                hotkey_disabled: true,
                hotkey: Some("Ctrl+K".to_string()),
            }
        });
        assert!(html.contains(r#"placeholder="Search Dags""#));
        assert!(html.contains(r#"aria-label="Search Dags""#));
    }

    #[test]
    fn a_value_shows_the_clear_control_and_the_advanced_toggle() {
        let html = render(rsx! {
            SearchBar {
                default_value: "canary".to_string(),
                placeholder: "Search Dags".to_string(),
                advanced_search: Some(true),
            }
        });
        assert!(html.contains(r#"value="canary""#));
        assert!(html.contains(r#"data-testid="clear-search""#));
        assert!(html.contains(r#"data-testid="advanced-search-toggle""#));
        assert!(html.contains(r#"aria-pressed="true""#));
    }

    #[test]
    fn no_end_controls_without_a_value_or_advanced_search() {
        let html = render(rsx! { SearchBar { placeholder: "Search".to_string() } });
        assert!(!html.contains("airflow-search-bar-trailing"));
    }
}
