//! Sectioned flexible form.
//!
//! Port of `FlexibleForm/FlexibleForm.tsx`: fields are grouped by
//! `schema.section` in first-seen order, the default section is "Run Parameters"
//! (`flexibleFormDefaultSection`), and a required empty field marks the section
//! heading with an error icon. The form itself is controlled: the caller owns a
//! [`super::FormState`] and receives every field input.

use dioxus::prelude::*;

use super::field::FormField;
use super::state::{FormFieldState, sections_for};
use super::validation::{FieldInput, FormLabels};
use crate::icons_gen::md_error;

/// Upstream `flexibleFormDefaultSection` (`FlexibleForm/index.tsx`).
pub const DEFAULT_SECTION: &str = "Run Parameters";

/// A sectioned form of JSON-schema parameters.
#[component]
pub fn FlexibleForm(
    fields: Vec<FormFieldState>,
    #[props(default = DEFAULT_SECTION.to_string())] default_section: String,
    #[props(default)] disabled: bool,
    #[props(default)] sub_header: Option<String>,
    #[props(default)] description: Option<String>,
    #[props(default)] is_hitl: bool,
    #[props(default)] labels: FormLabels,
    on_input: EventHandler<(String, FieldInput)>,
) -> Element {
    type PreparedSection = (String, bool, Vec<(String, FormFieldState)>);
    let sections: Vec<PreparedSection> = sections_for(&fields, &default_section)
        .into_iter()
        .map(|section| {
            (
                section.title,
                section.has_error,
                section
                    .fields
                    .into_iter()
                    .map(|field| (field.name.clone(), field))
                    .collect(),
            )
        })
        .collect();

    if sections.is_empty() {
        return if is_hitl {
            rsx! {
                div { class: "airflow-form-section", "data-section": default_section.clone(),
                    h3 { class: "airflow-form-section-title", "{default_section}" }
                    if let Some(description) = description {
                        div { class: "airflow-form-description", "{description}" }
                    }
                }
            }
        } else {
            rsx! {}
        };
    }

    rsx! {
        for (title , has_error , section_fields) in sections {
            div { class: "airflow-form-section", "data-section": title.clone(),
                h3 {
                    class: if has_error {
                        "airflow-form-section-title airflow-form-section-title--error"
                    } else {
                        "airflow-form-section-title"
                    },
                    "{title}"
                    if has_error {
                        span { class: "airflow-form-section-error-icon", {md_error(Some(16))} }
                    }
                }
                if let Some(sub_header) = sub_header.as_ref() {
                    div { class: "airflow-form-subheader", "{sub_header}" }
                }
                if let Some(description) = description.as_ref() {
                    div { class: "airflow-form-description", "{description}" }
                }
                div { class: "airflow-form-stack",
                    for (name , field) in section_fields {
                        FormField {
                            key: "{name}",
                            field,
                            labels: labels.clone(),
                            disabled,
                            on_input: move |input| on_input.call((name.clone(), input)),
                        }
                    }
                }
            }
        }
    }
}
