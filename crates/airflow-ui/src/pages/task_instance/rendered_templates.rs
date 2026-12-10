//! RT-18: the task-instance Rendered Templates tab.
//!
//! Ports `pages/TaskInstance/RenderedTemplates.tsx` (Apache Airflow 3.4.0): the striped key/value
//! table over `taskInstance.rendered_fields`, with `\n`/`$` unescaping, language detection and the
//! FND-14 code viewer (line numbers, wrap, copy) in place of Prism.
//!
//! Stand-in: `detectLanguage` upstream also parses YAML; this port has no YAML parser, so an
//! unknown value falls back to plain text (the difference is only the token colors).

use airflow_ui_widgets::code::{CODE_CSS, CodeView};
use dioxus::prelude::*;
use serde_json::Value;

use crate::shell::use_shell;

/// The tab.
#[component]
pub(crate) fn TaskInstanceRenderedTemplatesTab(rendered_fields: Option<Value>) -> Element {
    let shell = use_shell();
    let copy_label = shell.t("components", "clipboard.copy");
    let rows = rendered_fields
        .as_ref()
        .and_then(Value::as_object)
        .map(|fields| {
            fields
                .iter()
                .filter(|(_, value)| !value.is_null())
                .map(|(key, value)| {
                    let rendered = rendered_value(value);
                    let language = detect_language(&rendered);
                    (key.clone(), rendered, language)
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    rsx! {
        style { dangerous_inner_html: CODE_CSS }
        div { class: "ti-details ti-rendered",
            table { class: "ti-table",
                tbody {
                    for (key, rendered, language) in rows {
                        tr { key: "{key}",
                            td { "{key}" }
                            td {
                                div { class: "ti-rendered__cell",
                                    CodeView {
                                        code: rendered.clone(),
                                        language,
                                        line_numbers: true,
                                        wrap: true,
                                        show_toolbar: false,
                                        copy_label: copy_label.clone(),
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

/// `RenderedTemplates.tsx:47-53`: `\n` becomes a newline, `\$` is dropped; objects are pretty JSON.
fn rendered_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.replace("\\n", "\n").replace("\\$", ""),
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

/// `utils/detectLanguage.ts` without the YAML parse: JSON, SQL and Bash heuristics, else text.
fn detect_language(value: &str) -> &'static str {
    let trimmed = value.trim();
    if serde_json::from_str::<Value>(trimmed).is_ok() {
        return "json";
    }
    let lower = trimmed.to_ascii_lowercase();
    if ["select ", "insert ", "update ", "delete ", "with ", "create ", "alter ", "drop "]
        .iter()
        .any(|prefix| lower.starts_with(prefix))
    {
        return "sql";
    }
    let bash_keywords = [
        "echo", "ls", "cd", "mkdir", "rm", "cp", "mv", "grep", "awk", "sed", "cat", "chmod",
        "chown", "ps", "kill", "sudo", "export", "source", "if ", "then", "else", "fi", "for ",
        "while", "done",
    ];
    if trimmed.starts_with("#!")
        || trimmed.contains("${")
        || trimmed.contains("$(")
        || trimmed.contains("&&")
        || trimmed.contains("||")
        || bash_keywords
            .iter()
            .any(|keyword| trimmed.split_whitespace().any(|word| word == *keyword))
    {
        return "bash";
    }
    "text"
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_rendered_value_follows_the_reference_unescaping() {
        assert_eq!(rendered_value(&json!("a\\nb")), "a\nb");
        assert_eq!(rendered_value(&json!("a\\$b")), "ab");
        assert_eq!(rendered_value(&json!(42)), "42");
        assert_eq!(rendered_value(&json!({"a": 1})), "{\n  \"a\": 1\n}");
    }

    #[test]
    fn the_language_detection_matches_the_reference_order() {
        assert_eq!(detect_language("{\"a\": 1}"), "json");
        assert_eq!(detect_language("select * from dag"), "sql");
        assert_eq!(detect_language("echo hi"), "bash");
        assert_eq!(detect_language("plain text"), "text");
    }
}
