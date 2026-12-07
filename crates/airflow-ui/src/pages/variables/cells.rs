//! The Variables table cells.
//!
//! Ports the `TrimText` usages in `pages/Variables/Variables.tsx:80-137` of Apache Airflow 3.4.0:
//! the key is a link-styled truncated button that opens a details modal, values and descriptions
//! are clamped to 50 characters unless the page's expand/collapse buttons are active, and the
//! `is_encrypted` column renders the boolean the same way React does (nothing).

use airflow_ui_api::dto::admin::VariableResponse;
use airflow_ui_kit::Dialog;
use dioxus::prelude::*;

use crate::shell::use_shell;

/// `TrimText`'s default `charLimit` (`components/TrimText.tsx:31-38`).
const CHAR_LIMIT: usize = 50;

/// `trimText` (`utils/trimTextFn.ts`): slice plus an ellipsis when the text is longer.
fn trim_text(text: &str, char_limit: usize) -> (String, bool) {
    // shortcut: JS slices UTF-16 code units, Rust slices chars; astral-plane characters can differ
    // by one code unit. Upgrade if a fixture or locale needs exact UTF-16 offsets.
    if text.chars().count() > char_limit {
        (
            format!("{}...", text.chars().take(char_limit).collect::<String>()),
            true,
        )
    } else {
        (text.to_string(), false)
    }
}

/// `formatKey` (`components/TrimText.tsx:24-28`): capitalize the first letter, underscores to
/// spaces.
fn format_key(key: &str) -> String {
    let mut characters = key.chars();
    match characters.next() {
        Some(first) => format!(
            "{}{}",
            first.to_uppercase(),
            characters.as_str().replace('_', " ")
        ),
        None => String::new(),
    }
}

/// The key cell: `TrimText isClickable onClickContent={row.original}`.
#[component]
pub(crate) fn VariableKeyCell(variable: VariableResponse) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let (text, _) = trim_text(&variable.key, CHAR_LIMIT);
    let details = shell.t("components", "trimText.details");
    let empty = shell.t("components", "trimText.empty");
    let rows: Vec<(String, String)> = [
        ("key", variable.key.clone()),
        ("value", variable.value.clone().unwrap_or_default()),
        (
            "description",
            variable.description.clone().unwrap_or_default(),
        ),
        ("is_encrypted", variable.is_encrypted.to_string()),
        ("team_name", variable.team_name.clone().unwrap_or_default()),
    ]
    .into_iter()
    .map(|(key, value)| (format_key(key), value))
    .collect();
    rsx! {
        button {
            r#type: "button",
            class: "variables-key",
            onclick: move |_| open.set(true),
            // A block `Text` inside the button, like `TrimText`'s `<Box as="button"><Text>`.
            p { class: "variables-key-text", "{text}" }
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: details,
            for (label, value) in rows {
                div { class: "variables-detail",
                    p { class: "variables-detail-label", "{label}" }
                    pre {
                        class: if value.is_empty() { "variables-detail-value variables-detail-value--empty" } else { "variables-detail-value" },
                        if value.is_empty() { "{empty}" } else { "{value}" }
                    }
                }
            }
        }
    }
}

/// The value/description cell: `TrimText charLimit={open ? full length : undefined} showTooltip`.
#[component]
pub(crate) fn VariableTextCell(text: Option<String>, expanded: bool) -> Element {
    let text = text.unwrap_or_default();
    let limit = if expanded {
        text.chars().count()
    } else {
        CHAR_LIMIT
    };
    let (trimmed, is_trimmed) = trim_text(&text, limit);
    rsx! {
        div { class: "variables-cell",
            p {
                class: "variables-cell-text",
                title: is_trimmed.then(|| text.clone()),
                "{trimmed}"
            }
        }
    }
}

/// `is_encrypted` has no custom cell upstream; TanStack's default cell renders the boolean as
/// text (`false` in the parity fixture).
#[component]
pub(crate) fn EncryptedCell(value: bool) -> Element {
    rsx! { "{value}" }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_text_adds_the_ellipsis_only_past_the_limit() {
        assert_eq!(trim_text("abc", 3), ("abc".to_string(), false));
        assert_eq!(trim_text("abcd", 3), ("abc...".to_string(), true));
    }

    #[test]
    fn detail_keys_are_capitalized_and_underscores_become_spaces() {
        assert_eq!(format_key("is_encrypted"), "Is encrypted");
        assert_eq!(format_key("key"), "Key");
        assert_eq!(format_key(""), "");
    }
}
