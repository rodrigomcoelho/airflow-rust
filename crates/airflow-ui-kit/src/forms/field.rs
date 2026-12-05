//! One labelled form field with the control selected by the JSON schema.
//!
//! Port of upstream `FlexibleForm/FieldRow.tsx` plus the field components in
//! `airflow-core/src/airflow/ui/src/components/FlexibleForm/`. The JSON editors
//! are plain textareas by ADR-111 (editable JSON is text + validation, no
//! Monaco).
//!
//! `shortcut: dropdown and multi-select use native HTML selects instead of chakra-react-select; upgrade to an accessible combobox when the kit owns one`.

use dioxus::prelude::*;
use dioxus_primitives::switch::{Switch, SwitchThumb};
use serde_json::Value;

use super::state::FormFieldState;
use super::types::{FieldKind, hidden_input_value};
use super::validation::{FieldInput, FormLabels};
use crate::icons_gen::{fi_eye, fi_eye_off};

/// A labelled flexible-form field.
///
/// The caller owns the [`FormFieldState`] and applies [`FieldInput`] to its
/// [`super::FormState`]; this component renders the control and reports input.
#[component]
pub fn FormField(
    field: FormFieldState,
    #[props(default)] labels: FormLabels,
    #[props(default)] disabled: bool,
    on_input: EventHandler<FieldInput>,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    let mut show_password = use_signal(|| false);
    let kind = field.kind();
    let input_id = format!("element_{}", field.name);
    let helper_id = format!("{input_id}_helper");
    let error_id = format!("{input_id}_error");
    let helper = field.helper_text().map(str::to_string);
    let error = field.error.clone();
    let invalid = error.is_some();
    let required = field.required();
    let title = field.title().to_string();
    let name = field.name.clone();

    if kind == FieldKind::Hidden {
        return rsx! {
            div {
                class: "airflow-visually-hidden",
                "data-testid": "form-field",
                "data-field": name.clone(),
                "data-kind": "hidden",
                input {
                    r#type: "hidden",
                    id: input_id.clone(),
                    name: input_id.clone(),
                    value: hidden_input_value(&field.value),
                }
            }
        };
    }

    let described_by = match (helper.is_some(), invalid) {
        (true, true) => Some(format!("{helper_id} {error_id}")),
        (true, false) => Some(helper_id.clone()),
        (false, true) => Some(error_id.clone()),
        (false, false) => None,
    };

    rsx! {
        div {
            class: "airflow-field",
            "data-testid": "form-field",
            "data-field": name.clone(),
            "data-kind": kind.as_str(),
            ..attributes,
            div { class: "airflow-field-label-wrap",
                label {
                    class: "airflow-field-label",
                    r#for: input_id.clone(),
                    "{title}"
                    if required {
                        span {
                            class: "airflow-field-required",
                            "aria-hidden": "true",
                            "*"
                        }
                    }
                }
            }
            div { class: "airflow-field-control",
                match kind {
                    FieldKind::Hidden => rsx! {},
                    FieldKind::Bool => rsx! {
                        Switch {
                            class: "airflow-switch",
                            id: input_id.clone(),
                            name: input_id.clone(),
                            checked: field.value.as_bool().unwrap_or(false),
                            disabled,
                            required,
                            aria_label: title.clone(),
                            aria_invalid: invalid,
                            aria_describedby: described_by.clone(),
                            on_checked_change: move |checked| on_input.call(FieldInput::Checked(checked)),
                            SwitchThumb { class: "airflow-switch-thumb" }
                        }
                    },
                    FieldKind::Select => rsx! {
                        select {
                            class: "airflow-select",
                            id: input_id.clone(),
                            name: input_id.clone(),
                            disabled,
                            required,
                            aria_invalid: invalid,
                            aria_describedby: described_by.clone(),
                            value: field.choice().unwrap_or_default(),
                            onchange: move |event| on_input.call(FieldInput::Choice(Some(event.value()))),
                            option { value: "", "{labels.placeholder}" }
                            for (value , label) in field.select_options() {
                                option { value, "{label}" }
                            }
                        }
                    },
                    FieldKind::MultiSelect => {
                        let selected = field.choices();
                        let option_count = field.multi_options().len();
                        let size = option_count.clamp(2, 6);
                        rsx! {
                            select {
                                class: "airflow-select airflow-select--multi",
                                id: input_id.clone(),
                                name: input_id.clone(),
                                multiple: true,
                                size,
                                disabled,
                                aria_label: labels.placeholder_multi.clone(),
                                aria_invalid: invalid,
                                aria_describedby: described_by.clone(),
                                onchange: {
                                    let name = name.clone();
                                    move |event| {
                                        let choices = event
                                            .get(&name)
                                            .into_iter()
                                            .filter_map(|value| match value {
                                                dioxus::html::FormValue::Text(text) => Some(text),
                                                dioxus::html::FormValue::File(_) => None,
                                            })
                                            .collect();
                                        on_input.call(FieldInput::Choices(choices));
                                    }
                                },
                                for (value , label) in field.multi_options() {
                                    option {
                                        value: value.clone(),
                                        selected: selected.contains(&value),
                                        "{label}"
                                    }
                                }
                            }
                        }
                    }
                    FieldKind::DateTimeLocal | FieldKind::Date | FieldKind::Time => {
                        let input_type = match kind {
                            FieldKind::DateTimeLocal => "datetime-local",
                            FieldKind::Date => "date",
                            _ => "time",
                        };
                        let value = field.text();
                        let value = value.get(0..16).unwrap_or(&value).to_string();
                        rsx! {
                            input {
                                class: "airflow-input",
                                r#type: input_type,
                                id: input_id.clone(),
                                name: input_id.clone(),
                                disabled,
                                required,
                                step: (kind == FieldKind::Time).then_some(1),
                                value,
                                aria_invalid: invalid,
                                aria_describedby: described_by.clone(),
                                oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                            }
                        }
                    }
                    FieldKind::Number => rsx! {
                        input {
                            class: "airflow-input",
                            r#type: "number",
                            id: input_id.clone(),
                            name: input_id.clone(),
                            disabled,
                            required,
                            min: field.schema.minimum,
                            max: field.schema.maximum,
                            step: "any",
                            value: field.text(),
                            aria_invalid: invalid,
                            aria_describedby: described_by.clone(),
                            oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                        }
                    },
                    FieldKind::Password => rsx! {
                        div { class: "airflow-input-group",
                            input {
                                class: "airflow-input airflow-input--with-end",
                                r#type: if (show_password)() { "text" } else { "password" },
                                id: input_id.clone(),
                                name: input_id.clone(),
                                disabled,
                                required,
                                autocomplete: "new-password",
                                maxlength: field.schema.max_length,
                                minlength: field.schema.min_length,
                                value: field.text(),
                                aria_invalid: invalid,
                                aria_describedby: described_by.clone(),
                                oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                            }
                            button {
                                class: "airflow-input-toggle",
                                r#type: "button",
                                disabled,
                                aria_label: if (show_password)() {
                                    labels.hide_password.clone()
                                } else {
                                    labels.show_password.clone()
                                },
                                onclick: move |_| show_password.toggle(),
                                if (show_password)() {
                                    {fi_eye_off(Some(15))}
                                } else {
                                    {fi_eye(Some(15))}
                                }
                            }
                        }
                    },
                    FieldKind::Multiline | FieldKind::MultiType => rsx! {
                        textarea {
                            class: "airflow-textarea",
                            id: input_id.clone(),
                            name: input_id.clone(),
                            rows: 6,
                            disabled,
                            required,
                            aria_invalid: invalid,
                            aria_describedby: described_by.clone(),
                            value: field.text(),
                            oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                        }
                    },
                    FieldKind::StringArray => rsx! {
                        textarea {
                            class: "airflow-textarea",
                            id: input_id.clone(),
                            name: input_id.clone(),
                            rows: 6,
                            disabled,
                            required,
                            placeholder: labels.placeholder_array.clone(),
                            aria_invalid: invalid,
                            aria_describedby: described_by.clone(),
                            value: field.text(),
                            oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                            onblur: move |_| on_input.call(FieldInput::Blur),
                        }
                    },
                    FieldKind::Object | FieldKind::AdvancedArray => rsx! {
                        textarea {
                            class: "airflow-textarea airflow-json-editor",
                            id: input_id.clone(),
                            name: input_id.clone(),
                            rows: 8,
                            disabled,
                            spellcheck: "false",
                            autocomplete: "off",
                            aria_invalid: invalid,
                            aria_describedby: described_by.clone(),
                            value: field.text(),
                            oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                        }
                    },
                    FieldKind::Duration => rsx! {
                        input {
                            class: "airflow-input",
                            r#type: "text",
                            id: input_id.clone(),
                            name: input_id.clone(),
                            disabled,
                            required,
                            placeholder: labels.duration_placeholder.clone(),
                            value: field.text(),
                            aria_invalid: invalid,
                            aria_describedby: described_by.clone(),
                            oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                        }
                    },
                    FieldKind::String => {
                        let examples = field
                            .schema
                            .examples
                            .as_ref()
                            .map(|examples| examples.iter().map(example_text).collect::<Vec<_>>());
                        let has_examples = examples.as_ref().is_some_and(|examples| !examples.is_empty());
                        rsx! {
                            input {
                                class: "airflow-input",
                                r#type: "text",
                                id: input_id.clone(),
                                name: input_id.clone(),
                                disabled,
                                required,
                                autocomplete: "off",
                                list: has_examples.then(|| format!("list_{}", field.name)),
                                maxlength: field.schema.max_length,
                                minlength: field.schema.min_length,
                                placeholder: has_examples.then(|| labels.placeholder_examples.clone()),
                                value: field.text(),
                                aria_invalid: invalid,
                                aria_describedby: described_by.clone(),
                                oninput: move |event| on_input.call(FieldInput::Text(event.value())),
                            }
                            if let Some(examples) = examples {
                                datalist { id: format!("list_{}", field.name),
                                    for example in examples {
                                        option { value: example.clone(), "{example}" }
                                    }
                                }
                            }
                        }
                    }
                }
                if let Some(helper) = helper {
                    div { class: "airflow-field-helper", id: helper_id, "{helper}" }
                }
                if let Some(error) = error {
                    div { class: "airflow-field-error", id: error_id, role: "alert", "{error}" }
                }
            }
        }
    }
}

fn example_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}
