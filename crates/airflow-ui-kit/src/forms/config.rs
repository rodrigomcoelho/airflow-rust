//! Flexible form with the editable JSON accordion.
//!
//! Port of `components/ConfigForm.tsx`: the schema fields of [`FlexibleForm`]
//! followed by a collapsible JSON textarea for the run configuration. The
//! reference wraps the same pair around `ConnectionForm`'s `extra` and
//! `TriggerDAGForm`'s `conf`; editable JSON is text plus validation, per
//! ADR-111, and the caller prettifies and re-derives the fields on blur.

use dioxus::prelude::*;

use super::flexible::{DEFAULT_SECTION, FlexibleForm};
use super::state::FormFieldState;
use super::validation::{FieldInput, FormLabels};

/// Schema fields plus a collapsible JSON textarea.
#[component]
pub fn ConfigForm(
    fields: Vec<FormFieldState>,
    #[props(default = DEFAULT_SECTION.to_string())] default_section: String,
    #[props(default)] disabled: bool,
    #[props(default)] sub_header: Option<String>,
    #[props(default)] description: Option<String>,
    #[props(default)] labels: FormLabels,
    /// Current text of the JSON field.
    conf: String,
    /// Validation message of the JSON field, shown below the textarea.
    #[props(default)]
    conf_error: Option<String>,
    /// Helper shown below the textarea or its error.
    #[props(default)]
    conf_helper: Option<String>,
    #[props(default = "Configuration JSON".to_string())] conf_label: String,
    on_input: EventHandler<(String, FieldInput)>,
    on_conf_input: EventHandler<String>,
    on_conf_blur: EventHandler<()>,
    #[props(default)] children: Element,
) -> Element {
    let invalid = conf_error.is_some();
    rsx! {
        FlexibleForm {
            fields,
            default_section,
            disabled,
            sub_header,
            description,
            labels,
            on_input,
        }
        {children}
        details { class: "airflow-json-accordion",
            summary { class: "airflow-json-accordion-trigger", "{conf_label}" }
            textarea {
                class: "airflow-textarea airflow-json-editor",
                rows: 10,
                value: conf,
                aria_invalid: invalid,
                oninput: move |event| on_conf_input.call(event.value()),
                onblur: move |_| on_conf_blur.call(()),
            }
            if let Some(error) = conf_error {
                div { class: "airflow-field-error", role: "alert", "{error}" }
            }
            if let Some(helper) = conf_helper {
                div { class: "airflow-field-helper", "{helper}" }
            }
        }
    }
}
