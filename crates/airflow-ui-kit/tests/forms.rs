//! SSR and behavior tests for the flexible-form unit.

use airflow_ui_kit::forms::{
    ConfigForm, ConnectionField, ConnectionHookMetaData, ConnectionStandardFields,
    ConnectionStandardValues, ConnectionTypes, FieldInput, FlexibleForm, FormField, FormFieldState,
    FormModalPreview, FormState, ParamSpec, ParamsSpec, StandardFieldChange, StandardFieldSpec,
};
use dioxus::prelude::*;
use serde_json::{Value, json};

fn render(element: Element) -> String {
    dioxus_ssr::render_element(element)
}

/// Renders a component through a real runtime; `render_element` would build the
/// component's `EventHandler` props before the runtime exists.
#[component]
fn FieldCase(field: FormFieldState) -> Element {
    rsx! {
        FormField { field, on_input: move |_input: FieldInput| {} }
    }
}

#[component]
fn FlexibleCase(fields: Vec<FormFieldState>) -> Element {
    rsx! {
        FlexibleForm {
            fields,
            on_input: move |(_name, _input): (String, FieldInput)| {},
        }
    }
}

#[component]
fn ConfigCase(fields: Vec<FormFieldState>, conf: String, error: Option<String>) -> Element {
    rsx! {
        ConfigForm {
            fields,
            conf,
            conf_error: error,
            conf_helper: Some("Redacted values are hidden".to_string()),
            on_input: move |(_name, _input): (String, FieldInput)| {},
            on_conf_input: move |_text: String| {},
            on_conf_blur: move |_| {},
        }
    }
}

#[component]
fn ConnectionCase(fields: Vec<StandardFieldSpec>, values: ConnectionStandardValues) -> Element {
    rsx! {
        ConnectionStandardFields {
            fields,
            values,
            on_change: move |_change: StandardFieldChange| {},
        }
    }
}

fn param(schema: Value, value: Value) -> ParamSpec {
    ParamSpec {
        description: None,
        schema: serde_json::from_value(schema).unwrap(),
        value,
    }
}

fn field(name: &str, schema: Value, value: Value) -> FormFieldState {
    FormFieldState::new(name, &param(schema, value), &Default::default())
}

fn render_field(field: FormFieldState) -> String {
    let mut dom = VirtualDom::new_with_props(FieldCase, FieldCaseProps { field });
    dom.rebuild_in_place();
    dioxus_ssr::render(&dom)
}

#[test]
fn text_field_renders_label_value_helper_and_required_indicator() {
    let mut param = param(json!({"type": "string", "title": "Name"}), json!("Airflow"));
    param.description = Some("The DAG id".to_string());
    let html = render_field(FormFieldState::new("dag_id", &param, &Default::default()));
    assert!(html.contains(r#"data-testid="form-field""#), "{html}");
    assert!(html.contains(r#"data-kind="string""#));
    assert!(html.contains(r#"for="element_dag_id""#));
    assert!(html.contains(r#"id="element_dag_id""#));
    assert!(html.contains(r#"name="element_dag_id""#));
    assert!(html.contains(r#"value="Airflow""#));
    assert!(html.contains("The DAG id"));
    assert!(html.contains("airflow-field-required"));
}

#[test]
fn required_empty_field_shows_the_upstream_message() {
    let html = render_field(field("name", json!({"type": "string"}), Value::Null));
    assert!(html.contains("aria-invalid=true"), "{html}");
    assert!(html.contains("This field is required"));
    assert!(html.contains(r#"role="alert""#));
    assert!(html.contains("airflow-field-error"));
}

#[test]
fn password_field_masks_by_default_and_has_a_reveal_button() {
    let html = render_field(field(
        "password",
        json!({"type": "string", "format": "password"}),
        json!("s3cret"),
    ));
    assert!(html.contains(r#"data-kind="password""#));
    assert!(html.contains(r#"type="password""#));
    assert!(html.contains(r#"aria-label="Show password""#));
    assert!(html.contains(r#"autocomplete="new-password""#));
    assert!(html.contains("M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"));
}

#[test]
fn bool_field_is_a_switch() {
    let html = render_field(field("enabled", json!({"type": "boolean"}), json!(true)));
    assert!(html.contains(r#"role="switch""#), "{html}");
    assert!(html.contains("aria-checked=true"), "{html}");
    assert!(html.contains(r#"data-state="checked""#));
    assert!(html.contains("checked=true"));
    assert!(html.contains("airflow-switch-thumb"));
    assert!(html.contains(r#"type="checkbox""#));
}

#[test]
fn select_uses_values_display_and_the_typed_value() {
    let html = render_field(field(
        "priority",
        json!({"type": ["integer", "null"], "enum": [1, 2, null],
            "values_display": {"1": "High", "2": "Low", "null": "None"}}),
        json!(1),
    ));
    assert!(html.contains(r#"data-kind="select""#), "{html}");
    assert!(html.contains(r#"value="1""#));
    assert!(html.contains(r#"value="2""#));
    assert!(html.contains(">High</option>"));
    assert!(html.contains(">None</option>"));
}

#[test]
fn multi_select_marks_the_selected_options() {
    let html = render_field(field(
        "tags",
        json!({"type": "array", "examples": ["a", "b"]}),
        json!(["b"]),
    ));
    assert!(html.contains(r#"data-kind="multi-select""#), "{html}");
    assert!(html.contains("multiple"));
    assert!(html.contains(r#"<option value="b" selected"#));
    assert!(!html.contains(r#"<option value="a" selected"#));
}

#[test]
fn object_enum_renders_a_select_with_canonical_labels_and_values() {
    let html = render_field(field(
        "environment",
        json!({"type": "object",
            "enum": [{"name": "dev", "replicas": 1}, {"name": "prod", "replicas": 5}],
            "values_display": {"{\"replicas\": 5, \"name\": \"prod\"}": "Production"}}),
        json!({"replicas": 1, "name": "dev"}),
    ));
    assert!(html.contains(r#"data-kind="select""#), "{html}");
    assert!(html.contains(r#"value="{&#34;name&#34;:&#34;dev&#34;,&#34;replicas&#34;:1}""#));
    assert!(html.contains(r#"value="{&#34;name&#34;:&#34;prod&#34;,&#34;replicas&#34;:5}""#));
    assert!(html.contains(">Production</option>"));
}

#[test]
fn date_time_fields_truncate_to_the_input_precision() {
    let html = render_field(field(
        "when",
        json!({"type": "string", "format": "date-time"}),
        json!("2026-12-05T10:30:45"),
    ));
    assert!(html.contains(r#"type="datetime-local""#));
    assert!(html.contains(r#"value="2026-12-05T10:30""#));
    let time = render_field(field(
        "at",
        json!({"type": "string", "format": "time"}),
        json!("09:15:30"),
    ));
    assert!(time.contains(r#"type="time""#));
    assert!(time.contains(r#"value="09:15:30""#));
    assert!(time.contains("step=1"), "{time}");
}

#[test]
fn duration_field_shows_validation_and_placeholder() {
    let html = render_field(field(
        "timeout",
        json!({"type": "string", "format": "duration"}),
        json!("garbage"),
    ));
    assert!(html.contains(r#"data-kind="duration""#), "{html}");
    assert!(html.contains("Enter Duration in ISO 8601 format"));
    assert!(html.contains("Invalid ISO 8601 duration format"));
}

#[test]
fn object_and_array_fields_are_json_textareas() {
    let object = render_field(field("conf", json!({"type": "object"}), json!({"a": 1})));
    assert!(object.contains(r#"data-kind="object""#), "{object}");
    assert!(object.contains("airflow-json-editor"));
    assert!(object.contains("{\n  &#34;a&#34;: 1\n}"));
    let array = render_field(field(
        "values",
        json!({"type": "array", "items": {"type": "number"}}),
        json!([1, 2]),
    ));
    assert!(array.contains(r#"data-kind="advanced-array""#));
    assert!(array.contains("[\n  1,\n  2\n]"));
}

#[test]
fn multi_type_is_a_textarea_and_formats_objects() {
    let html = render_field(field(
        "value",
        json!({"type": ["string", "object"]}),
        json!({"name": "nightly"}),
    ));
    assert!(html.contains(r#"data-kind="multi-type""#), "{html}");
    assert!(html.contains("&#34;name&#34;: &#34;nightly&#34;"), "{html}");
}

#[test]
fn const_fields_are_hidden_inputs() {
    let html = render_field(field("marker", json!({"const": "x"}), json!("x")));
    assert!(html.contains(r#"data-kind="hidden""#), "{html}");
    assert!(html.contains(r#"type="hidden""#));
    assert!(html.contains(r#"name="element_marker""#));
    assert!(html.contains("airflow-visually-hidden"));
}

#[test]
fn flexible_form_groups_sections_and_flags_required_errors() {
    let form = FormState::new([
        (
            "first".to_string(),
            param(json!({"type": "string", "section": "One"}), json!("x")),
        ),
        (
            "second".to_string(),
            param(json!({"type": "string", "section": "Two"}), Value::Null),
        ),
    ]);
    let mut dom = VirtualDom::new_with_props(
        FlexibleCase,
        FlexibleCaseProps {
            fields: form.fields().to_vec(),
        },
    );
    dom.rebuild_in_place();
    let html = dioxus_ssr::render(&dom);
    assert!(html.contains(r#"data-section="One""#), "{html}");
    assert!(html.contains(r#"data-section="Two""#));
    assert!(html.contains("airflow-form-section-title--error"));
    assert!(html.contains("M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10"));
}

#[test]
fn config_form_pairs_the_fields_with_a_json_accordion() {
    let form = FormState::new([(
        "timeout".to_string(),
        param(json!({"type": "integer"}), json!(30)),
    )]);
    let mut dom = VirtualDom::new_with_props(
        ConfigCase,
        ConfigCaseProps {
            fields: form.fields().to_vec(),
            conf: "{\n  \"timeout\": 30\n}".to_string(),
            error: None,
        },
    );
    dom.rebuild_in_place();
    let html = dioxus_ssr::render(&dom);
    assert!(html.contains(r#"data-testid="form-field""#), "{html}");
    assert!(html.contains(r#"data-field="timeout""#));
    assert!(html.contains("airflow-json-accordion"));
    assert!(html.contains("Configuration JSON"));
    assert!(html.contains("airflow-json-editor"));
    assert!(html.contains("Redacted values are hidden"));
    assert!(!html.contains("aria-invalid=true"));
}

#[test]
fn config_form_shows_the_json_error() {
    let mut dom = VirtualDom::new_with_props(
        ConfigCase,
        ConfigCaseProps {
            fields: Vec::new(),
            conf: "{".to_string(),
            error: Some("Invalid JSON format: EOF".to_string()),
        },
    );
    dom.rebuild_in_place();
    let html = dioxus_ssr::render(&dom);
    assert!(html.contains("aria-invalid=true"), "{html}");
    assert!(html.contains(r#"role="alert""#));
    assert!(html.contains("Invalid JSON format: EOF"));
}

#[test]
fn form_modal_disables_save_for_a_pristine_or_invalid_form() {
    let pristine = render(rsx! {
        FormModalPreview { open: true, title: "Edit pool", dirty: false, children: rsx! { "body" } }
    });
    assert!(
        pristine.contains(r#"data-testid="form-modal""#),
        "{pristine}"
    );
    assert!(pristine.contains(r#"data-testid="form-modal-save""#));
    assert!(pristine.contains("disabled"));
    assert!(pristine.contains("Edit pool"));

    let ready = render(rsx! {
        FormModalPreview {
            open: true,
            title: "Edit pool",
            dirty: true,
            valid: true,
            children: rsx! { "body" }
        }
    });
    let save = ready
        .split(r#"data-testid="form-modal-save""#)
        .nth(1)
        .unwrap()
        .split('>')
        .next()
        .unwrap();
    assert!(!save.contains("disabled"), "{save}");
}

#[test]
fn hook_meta_formats_types_and_standard_field_overrides() {
    let items: Vec<ConnectionHookMetaData> = serde_json::from_value(json!([
        {
            "connection_type": null,
            "hook_class_name": null,
            "hook_name": "Ignored",
            "default_conn_name": null,
            "standard_fields": null,
            "extra_fields": null
        },
        {
            "connection_type": "postgres",
            "hook_class_name": "PostgresHook",
            "hook_name": "Postgres",
            "default_conn_name": "postgres_default",
            "standard_fields": {
                "description": {"hidden": false, "title": "Notes", "placeholder": null},
                "url_schema": {"hidden": true, "title": null, "placeholder": null},
                "host": {"hidden": false, "title": null, "placeholder": "db.local"},
                "port": null,
                "login": null,
                "password": null
            },
            "extra_fields": {
                "sslmode": {
                    "description": null,
                    "schema": {"type": ["string", "null"], "enum": ["disable", "require"]},
                    "value": null
                }
            }
        }
    ]))
    .unwrap();
    let types = ConnectionTypes::from_hook_meta(items);
    assert_eq!(types.keys(), ["postgres"]);
    assert_eq!(types.hook_name("postgres"), "Postgres");
    let meta = types.get("postgres").unwrap();
    assert_eq!(meta.extra_fields.len(), 1);
    assert_eq!(meta.standard_fields[0].title, "Notes");
    assert_eq!(
        meta.standard_fields[1].placeholder.as_deref(),
        Some("db.local")
    );
    assert!(meta.standard_fields[5].hidden);

    let mut dom = VirtualDom::new_with_props(
        ConnectionCase,
        ConnectionCaseProps {
            fields: meta.standard_fields.clone(),
            values: ConnectionStandardValues {
                description: "notes".to_string(),
                host: "localhost".to_string(),
                password: "s3cret".to_string(),
                ..Default::default()
            },
        },
    );
    dom.rebuild_in_place();
    let html = dioxus_ssr::render(&dom);
    assert!(
        html.contains(r#"data-testid="connection-standard-field""#),
        "{html}"
    );
    assert!(html.contains(r#"data-field="description""#));
    assert!(html.contains("Notes"));
    assert!(html.contains(r#"data-field="host""#));
    assert!(html.contains(r#"placeholder="db.local""#));
    assert!(!html.contains(r#"data-field="schema""#));
    assert!(html.contains(r#"type="password""#));
    assert!(html.contains("M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"));
}

#[test]
fn params_spec_parses_the_api_shape() {
    let wire = json!({
        "timeout": {
            "description": null,
            "schema": {"type": ["integer", "null"], "title": "Timeout"},
            "value": 30
        }
    });
    let params: ParamsSpec = serde_json::from_value(wire).unwrap();
    assert_eq!(params.len(), 1);
    assert_eq!(
        params.get("timeout").unwrap().schema.title.as_deref(),
        Some("Timeout")
    );
    let form = FormState::from_params(&params);
    assert!(!form.is_dirty());
    assert!(form.is_valid());
    assert_eq!(form.values().get("timeout"), Some(&json!(30)));
    assert_eq!(form.fields()[0].name, "timeout");
}

#[test]
fn connection_field_keys_match_the_request_body() {
    assert_eq!(ConnectionField::Schema.key(), "schema");
    assert_eq!(ConnectionField::Password.key(), "password");
    assert_eq!(ConnectionField::Description.default_title(), "Description");
}
