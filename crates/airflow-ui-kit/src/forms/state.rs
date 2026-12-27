//! Ordered form state: values, generated errors, sections and dirty tracking.
//!
//! This is the state behind [`crate::forms::FormField`] and
//! [`crate::forms::FlexibleForm`]. It ports the `useParamStore` behavior of the
//! React UI without a global store: the caller owns one [`FormState`] signal
//! per form, which keeps SSR, hydration and tests deterministic.
//!
//! Sources:
//! - `airflow-core/src/airflow/ui/src/queries/useParamStore.ts`
//! - `airflow-core/src/airflow/ui/src/components/FlexibleForm/FlexibleForm.tsx`

use serde_json::{Map, Value};

use super::types::{ParamSchema, ParamSpec, ParamsSpec, field_kind, is_required};
use super::validation::{
    FieldInput, FormLabels, array_error, is_empty, parse_json, parse_multi_type, validate_value,
};

/// The state of one parameter in a form.
#[derive(Clone, Debug, PartialEq)]
pub struct FormFieldState {
    /// Parameter name, also the input name/id suffix.
    pub name: String,
    /// JSON schema, used to pick and validate the control.
    pub schema: ParamSchema,
    /// Plain-text helper; null falls back to `schema.description_md`.
    pub description: Option<String>,
    /// Current parsed value.
    pub value: Value,
    /// Text the user typed that is not a valid value yet (JSON fields).
    pub raw: Option<String>,
    /// Current validation message.
    pub error: Option<String>,
    /// Value at creation/reset time, for dirty tracking.
    pub initial: Value,
}

impl FormFieldState {
    /// Builds a field from a parameter spec.
    pub fn new(name: impl Into<String>, param: &ParamSpec, labels: &FormLabels) -> Self {
        let name = name.into();
        let kind = field_kind(param);
        let required = is_required(param);
        let error = validate_value(required, kind, &param.schema, &param.value, labels);
        Self {
            name,
            schema: param.schema.clone(),
            description: param.description.clone(),
            value: param.value.clone(),
            raw: None,
            error,
            initial: param.value.clone(),
        }
    }

    /// The control this field renders.
    pub fn kind(&self) -> super::FieldKind {
        field_kind(&ParamSpec {
            description: self.description.clone(),
            schema: self.schema.clone(),
            value: self.value.clone(),
        })
    }

    /// Whether the field is required.
    pub fn required(&self) -> bool {
        is_required(&ParamSpec {
            description: self.description.clone(),
            schema: self.schema.clone(),
            value: self.value.clone(),
        })
    }

    /// Field label: `schema.title`, or the parameter name.
    pub fn title(&self) -> &str {
        self.schema
            .title
            .as_deref()
            .filter(|title| !title.is_empty())
            .unwrap_or(&self.name)
    }

    /// The section heading this field belongs to.
    pub fn section<'a>(&'a self, default_section: &'a str) -> &'a str {
        self.schema.section.as_deref().unwrap_or(default_section)
    }

    /// Helper text: plain description first, then the markdown description.
    ///
    /// `shortcut: description_md is rendered as plain text; route it through FND-16 (markdown) when that unit lands`.
    pub fn helper_text(&self) -> Option<&str> {
        self.description
            .as_deref()
            .or(self.schema.description_md.as_deref())
    }

    /// The text shown by a text input or textarea.
    pub fn text(&self) -> String {
        if let Some(raw) = &self.raw {
            return raw.clone();
        }
        match self.kind() {
            super::FieldKind::Object => pretty_json(&self.value, "{}"),
            super::FieldKind::AdvancedArray => pretty_json(&self.value, "[]"),
            super::FieldKind::MultiType => {
                if self.value.is_null() {
                    String::new()
                } else if let Some(text) = self.value.as_str() {
                    text.to_string()
                } else {
                    serde_json::to_string_pretty(&self.value).unwrap_or_default()
                }
            }
            super::FieldKind::StringArray => self
                .value
                .as_array()
                .map(|items| {
                    items
                        .iter()
                        .map(|item| item.as_str().unwrap_or_default())
                        .collect::<Vec<_>>()
                        .join("\n")
                })
                .unwrap_or_default(),
            _ => scalar_text(&self.value),
        }
    }

    /// The encoded option currently selected in a single-select.
    pub fn choice(&self) -> Option<String> {
        let target = choice_key(&self.value);
        self.schema
            .r#enum
            .as_ref()?
            .iter()
            .find(|value| choice_key(value) == target)
            .map(choice_key)
    }

    /// The encoded options currently selected in a multi-select.
    pub fn choices(&self) -> Vec<String> {
        self.value
            .as_array()
            .map(|items| items.iter().map(choice_key).collect())
            .unwrap_or_default()
    }

    /// Options of a single-select as `(value, label)` pairs.
    pub fn select_options(&self) -> Vec<(String, String)> {
        self.schema
            .r#enum
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|value| {
                (
                    choice_key(value),
                    select_label(value, self.schema.values_display.as_ref()),
                )
            })
            .collect()
    }

    /// Options of a multi-select as `(value, label)` pairs.
    pub fn multi_options(&self) -> Vec<(String, String)> {
        self.schema
            .examples
            .as_deref()
            .or(self.schema.r#enum.as_deref())
            .unwrap_or_default()
            .iter()
            .filter(|value| !value.is_null())
            .map(|value| {
                let key = choice_key(value);
                let label = lookup_values_display(&key, self.schema.values_display.as_ref())
                    .unwrap_or_else(|| key.clone());
                (key, label)
            })
            .collect()
    }

    /// Non-null schema types, used by the multi-type field.
    pub fn non_null_types(&self) -> Vec<&str> {
        self.schema
            .r#type
            .as_ref()
            .map(|schema_type| schema_type.non_null())
            .unwrap_or_default()
    }
}

/// The encoded value of an enum option.
///
/// Port of `FieldDropdown.tsx` and `getEnumValueKey.ts`: strings keep their value, numbers use
/// JavaScript's `String(value)`, `null` uses the `__null__` sentinel, and arrays/objects are their
/// canonical JSON form with sorted keys and no whitespace.
pub fn choice_key(value: &Value) -> String {
    match value {
        Value::Null => "__null__".to_string(),
        Value::String(text) => text.clone(),
        Value::Number(number) => number_key(number),
        Value::Bool(flag) => flag.to_string(),
        Value::Array(_) | Value::Object(_) => canonical_json(value),
    }
}

fn number_key(number: &serde_json::Number) -> String {
    // JavaScript `String(1.0)` is "1"; keep option keys stable for floats.
    match (number.as_i64(), number.as_u64(), number.as_f64()) {
        (Some(integer), _, _) => integer.to_string(),
        (_, Some(integer), _) => integer.to_string(),
        (_, _, Some(float))
            if float.fract() == 0.0
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&float) =>
        {
            format!("{}", float as i64)
        }
        _ => number.to_string(),
    }
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number_key(number),
        Value::String(text) => serde_json::to_string(text).unwrap_or_default(),
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", items.join(","))
        }
        Value::Object(map) => {
            let mut entries: Vec<(&String, String)> = map
                .iter()
                .map(|(key, value)| {
                    (
                        key,
                        format!(
                            "{}:{}",
                            serde_json::to_string(key).unwrap_or_default(),
                            canonical_json(value)
                        ),
                    )
                })
                .collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let fields: Vec<String> = entries.into_iter().map(|(_, field)| field).collect();
            format!("{{{}}}", fields.join(","))
        }
    }
}

fn canonical_json_key(raw: &str) -> Option<String> {
    serde_json::from_str::<Value>(raw)
        .ok()
        .map(|value| choice_key(&value))
}

/// Label for an enum key, accepting `values_display` JSON keys with any spacing or key order.
fn lookup_values_display(
    key: &str,
    display: Option<&std::collections::BTreeMap<String, String>>,
) -> Option<String> {
    let display = display?;
    if let Some(label) = display.get(key) {
        return Some(label.clone());
    }
    if !key.starts_with('{') && !key.starts_with('[') {
        return None;
    }
    let canonical = canonical_json_key(key)?;
    display.iter().find_map(|(display_key, label)| {
        (canonical_json_key(display_key).as_deref() == Some(canonical.as_str()))
            .then(|| label.clone())
    })
}

fn select_label(
    value: &Value,
    display: Option<&std::collections::BTreeMap<String, String>>,
) -> String {
    let key = if value.is_null() {
        "null".to_string()
    } else {
        choice_key(value)
    };
    if let Some(label) = lookup_values_display(&key, display) {
        return label;
    }
    if value.is_null()
        && let Some(label) = lookup_values_display("None", display)
    {
        return label;
    }
    key
}

fn scalar_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

fn pretty_json(value: &Value, empty: &str) -> String {
    if value.is_null() {
        empty.to_string()
    } else {
        serde_json::to_string_pretty(value).unwrap_or_default()
    }
}

/// One rendered section of a flexible form.
#[derive(Clone, Debug, PartialEq)]
pub struct FormSection {
    /// Heading text.
    pub title: String,
    /// Whether a required field in this section is empty (upstream flags the
    /// heading only for required fields).
    pub has_error: bool,
    /// Fields in API order.
    pub fields: Vec<FormFieldState>,
}

/// An ordered form with values, errors and dirty tracking.
#[derive(Clone, Debug, PartialEq)]
pub struct FormState {
    fields: Vec<FormFieldState>,
    labels: FormLabels,
}

impl FormState {
    /// Builds a form with the default English labels.
    pub fn new(params: impl IntoIterator<Item = (String, ParamSpec)>) -> Self {
        Self::with_labels(params, FormLabels::default())
    }

    /// Builds a form with localized labels.
    pub fn with_labels(
        params: impl IntoIterator<Item = (String, ParamSpec)>,
        labels: FormLabels,
    ) -> Self {
        let fields = params
            .into_iter()
            .map(|(name, param)| FormFieldState::new(name, &param, &labels))
            .collect();
        Self { fields, labels }
    }

    /// Builds a form from a parsed [`ParamsSpec`].
    pub fn from_params(params: &ParamsSpec) -> Self {
        Self::new(
            params
                .iter()
                .map(|(name, param)| (name.to_string(), param.clone())),
        )
    }

    /// Builds a form from a parsed [`ParamsSpec`] with localized labels.
    pub fn from_params_with_labels(params: &ParamsSpec, labels: FormLabels) -> Self {
        Self::with_labels(
            params
                .iter()
                .map(|(name, param)| (name.to_string(), param.clone())),
            labels,
        )
    }

    /// The fields, in API order.
    pub fn fields(&self) -> &[FormFieldState] {
        &self.fields
    }

    /// The labels used for messages.
    pub fn labels(&self) -> &FormLabels {
        &self.labels
    }

    /// Looks up a field by name.
    pub fn get(&self, name: &str) -> Option<&FormFieldState> {
        self.fields.iter().find(|field| field.name == name)
    }

    fn field_mut(&mut self, name: &str) -> Option<&mut FormFieldState> {
        self.fields.iter_mut().find(|field| field.name == name)
    }

    /// Applies one control input, parsing and validating it for the field kind.
    pub fn apply(&mut self, name: &str, input: FieldInput) {
        let labels = self.labels.clone();
        let Some(field) = self.field_mut(name) else {
            return;
        };
        match input {
            FieldInput::Text(text) => apply_text(field, &text, &labels),
            FieldInput::Checked(checked) => {
                field.value = Value::Bool(checked);
                field.raw = None;
                field.error = validate_value(
                    field.required(),
                    field.kind(),
                    &field.schema,
                    &field.value,
                    &labels,
                );
            }
            FieldInput::Choice(choice) => apply_choice(field, choice.as_deref(), &labels),
            FieldInput::Choices(choices) => apply_choices(field, &choices, &labels),
            FieldInput::Blur => {
                if field.kind() == super::FieldKind::StringArray
                    && field.value.as_array().is_some_and(|items| {
                        items.len() == 1 && items[0].as_str().is_some_and(str::is_empty)
                    })
                {
                    field.value = Value::Null;
                    field.raw = None;
                }
                revalidate(field, &labels);
            }
        }
    }

    /// Sets a parsed value programmatically and revalidates it.
    pub fn set_value(&mut self, name: &str, value: Value) {
        let labels = self.labels.clone();
        let Some(field) = self.field_mut(name) else {
            return;
        };
        field.value = value;
        field.raw = None;
        field.error = validate_value(
            field.required(),
            field.kind(),
            &field.schema,
            &field.value,
            &labels,
        );
    }

    /// Restores every value to its initial state.
    pub fn reset(&mut self) {
        let labels = self.labels.clone();
        for field in &mut self.fields {
            field.value = field.initial.clone();
            field.raw = None;
            field.error = validate_value(
                field.required(),
                field.kind(),
                &field.schema,
                &field.value,
                &labels,
            );
        }
    }

    /// Whether any value differs from its initial value.
    pub fn is_dirty(&self) -> bool {
        self.fields.iter().any(|field| field.value != field.initial)
    }

    /// Whether every field passes validation.
    pub fn is_valid(&self) -> bool {
        self.fields.iter().all(|field| field.error.is_none())
    }

    /// Current values as a JSON object, in form order.
    pub fn values(&self) -> Map<String, Value> {
        self.fields
            .iter()
            .map(|field| (field.name.clone(), field.value.clone()))
            .collect()
    }

    /// Current validation errors by field name.
    ///
    /// Upstream `setParamsDict` serializes only the values, so an invalid JSON
    /// text leaves the last valid value in the request body while its error
    /// stays visible here.
    pub fn errors(&self) -> std::collections::BTreeMap<String, String> {
        self.fields
            .iter()
            .filter_map(|field| field.error.clone().map(|error| (field.name.clone(), error)))
            .collect()
    }

    /// Groups fields into sections in first-seen order.
    pub fn sections(&self, default_section: &str) -> Vec<FormSection> {
        sections_for(&self.fields, default_section)
    }
}

/// Groups already-built fields into sections in first-seen order.
pub fn sections_for(fields: &[FormFieldState], default_section: &str) -> Vec<FormSection> {
    let mut sections: Vec<FormSection> = Vec::new();
    for field in fields {
        let title = field.section(default_section);
        let index = sections
            .iter()
            .position(|section| section.title == title)
            .unwrap_or_else(|| {
                sections.push(FormSection {
                    title: title.to_string(),
                    has_error: false,
                    fields: Vec::new(),
                });
                sections.len() - 1
            });
        sections[index].fields.push(field.clone());
        sections[index].has_error |= field.required() && is_empty(&field.value);
    }
    sections
}

fn revalidate(field: &mut FormFieldState, labels: &FormLabels) {
    let required = field.required();
    let kind = field.kind();
    field.error = validate_value(required, kind, &field.schema, &field.value, labels);
}

fn apply_text(field: &mut FormFieldState, text: &str, labels: &FormLabels) {
    let kind = field.kind();
    match kind {
        super::FieldKind::Number => {
            if text.is_empty() {
                field.value = Value::Null;
                field.raw = None;
                revalidate(field, labels);
            } else {
                field.raw = Some(text.to_string());
                match text.parse::<f64>() {
                    Ok(number) => {
                        // `JSON.stringify` writes a whole number without a fraction: 5, not 5.0.
                        // 2^53 is where f64 stops holding every integer.
                        field.value = if number.fract() == 0.0 && number.abs() < 2f64.powi(53) {
                            Value::from(number as i64)
                        } else {
                            serde_json::Number::from_f64(number).map_or(Value::Null, Value::Number)
                        };
                        field.error = None;
                    }
                    Err(_) => field.error = Some(labels.validation_error_number.clone()),
                }
            }
        }
        super::FieldKind::Duration => {
            let normalized = text.replace(',', ".");
            field.value = if normalized.is_empty() {
                Value::Null
            } else {
                Value::String(normalized.clone())
            };
            field.raw = Some(normalized);
            field.error =
                validate_value(field.required(), kind, &field.schema, &field.value, labels);
        }
        super::FieldKind::Object => {
            if text.is_empty() {
                field.value = Value::Null;
                field.raw = None;
                revalidate(field, labels);
            } else {
                match parse_json(text) {
                    Ok(value) => {
                        field.value = value;
                        field.raw = None;
                        field.error = None;
                    }
                    Err(error) => {
                        field.raw = Some(text.to_string());
                        field.error = Some(error);
                    }
                }
            }
        }
        super::FieldKind::AdvancedArray => {
            if text.is_empty() {
                field.value = Value::Null;
                field.raw = None;
                revalidate(field, labels);
            } else {
                match parse_json(text) {
                    Ok(value) => match array_error(
                        field.schema.item_type().unwrap_or("object"),
                        &value,
                        labels,
                    ) {
                        Some(error) => {
                            field.raw = Some(text.to_string());
                            field.error = Some(error);
                        }
                        None => {
                            field.value = value;
                            field.raw = None;
                            field.error = None;
                        }
                    },
                    Err(error) => {
                        field.raw = Some(text.to_string());
                        field.error = Some(error);
                    }
                }
            }
        }
        super::FieldKind::StringArray => {
            field.value = Value::Array(
                text.split('\n')
                    .map(|line| Value::String(line.to_string()))
                    .collect(),
            );
            field.raw = Some(text.to_string());
            field.error = (text.is_empty() && field.required())
                .then(|| labels.validation_error_required.clone());
        }
        super::FieldKind::MultiType => {
            if text.is_empty() {
                field.value = Value::Null;
                field.raw = None;
                revalidate(field, labels);
            } else {
                let types = field.non_null_types();
                let string_allowed = types.contains(&"string");
                match parse_multi_type(text, &types, string_allowed, labels) {
                    Ok(value) => {
                        field.value = value;
                        field.raw = None;
                        field.error = None;
                    }
                    Err(error) => {
                        field.raw = Some(text.to_string());
                        field.error = Some(error);
                    }
                }
            }
        }
        _ => {
            field.value = if text.is_empty() {
                Value::Null
            } else {
                Value::String(text.to_string())
            };
            field.raw = None;
            field.error =
                validate_value(field.required(), kind, &field.schema, &field.value, labels);
        }
    }
}

fn apply_choice(field: &mut FormFieldState, choice: Option<&str>, labels: &FormLabels) {
    field.value = match choice {
        None | Some("") | Some("__null__") => Value::Null,
        Some(choice) => field
            .schema
            .r#enum
            .as_ref()
            .and_then(|values| {
                values
                    .iter()
                    .find(|value| choice_key(value) == choice)
                    .cloned()
            })
            .unwrap_or_else(|| Value::String(choice.to_string())),
    };
    field.raw = None;
    field.error = validate_value(
        field.required(),
        field.kind(),
        &field.schema,
        &field.value,
        labels,
    );
}

fn apply_choices(field: &mut FormFieldState, choices: &[String], labels: &FormLabels) {
    let values: Vec<Value> = choices
        .iter()
        .map(|choice| {
            field
                .schema
                .examples
                .as_ref()
                .or(field.schema.r#enum.as_ref())
                .and_then(|values| {
                    values
                        .iter()
                        .find(|value| choice_key(value) == *choice)
                        .cloned()
                })
                .unwrap_or_else(|| Value::String(choice.clone()))
        })
        .collect();
    field.value = if values.is_empty() {
        Value::Null
    } else {
        Value::Array(values)
    };
    field.raw = None;
    field.error = validate_value(
        field.required(),
        field.kind(),
        &field.schema,
        &field.value,
        labels,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn param(schema: Value, value: Value) -> ParamSpec {
        ParamSpec {
            description: None,
            schema: serde_json::from_value(schema).unwrap(),
            value,
        }
    }

    fn state(schema: Value, value: Value) -> FormState {
        FormState::new([("p".to_string(), param(schema, value))])
    }

    #[test]
    fn typed_integers_are_not_sent_as_floats() {
        let mut form = state(json!({"type": "integer"}), json!(3));
        for (text, expected) in [
            ("5", json!(5)),
            ("5.0", json!(5)),
            ("-2", json!(-2)),
            ("1.5", json!(1.5)),
        ] {
            form.apply("p", FieldInput::Text(text.into()));
            assert_eq!(form.values()["p"], expected, "{text}");
        }
    }

    #[test]
    fn text_fields_null_out_when_cleared_and_track_dirty() {
        let mut form = state(json!({"type": "string"}), json!("hello"));
        assert!(!form.is_dirty());
        form.apply("p", FieldInput::Text("bye".into()));
        assert_eq!(form.get("p").unwrap().value, json!("bye"));
        assert!(form.is_dirty());
        form.apply("p", FieldInput::Text(String::new()));
        assert_eq!(form.get("p").unwrap().value, Value::Null);
        form.reset();
        assert!(!form.is_dirty());
        assert_eq!(form.get("p").unwrap().value, json!("hello"));
    }

    #[test]
    fn required_fields_start_invalid() {
        let form = state(json!({"type": ["string", "null"]}), Value::Null);
        assert!(form.get("p").unwrap().error.is_none());
        let form = state(json!({"type": "string"}), Value::Null);
        assert_eq!(
            form.get("p").unwrap().error.as_deref(),
            Some("This field is required")
        );
        assert!(!form.is_valid());
    }

    #[test]
    fn duration_normalizes_commas_and_rejects_text() {
        let mut form = state(json!({"type": "string", "format": "duration"}), json!(""));
        form.apply("p", FieldInput::Text("PT1,5H".into()));
        let field = form.get("p").unwrap();
        assert_eq!(field.value, json!("PT1.5H"));
        assert_eq!(field.text(), "PT1.5H");
        assert!(field.error.is_none());
        form.apply("p", FieldInput::Text("nope".into()));
        assert_eq!(form.get("p").unwrap().value, json!("nope"));
        assert_eq!(
            form.get("p").unwrap().error.as_deref(),
            Some("Invalid ISO 8601 duration format")
        );
    }

    #[test]
    fn object_keeps_the_last_valid_value_while_text_is_invalid() {
        let mut form = state(json!({"type": "object"}), json!({"a": 1}));
        form.apply("p", FieldInput::Text("{\"a\": 2}".into()));
        assert_eq!(form.get("p").unwrap().value, json!({"a": 2}));
        assert!(form.get("p").unwrap().raw.is_none());
        form.apply("p", FieldInput::Text("{\"a\":".into()));
        assert_eq!(form.get("p").unwrap().value, json!({"a": 2}));
        assert!(form.get("p").unwrap().raw.is_some());
        assert!(form.get("p").unwrap().error.is_some());
        form.apply("p", FieldInput::Text(String::new()));
        assert_eq!(form.get("p").unwrap().value, Value::Null);
    }

    #[test]
    fn advanced_array_validates_the_item_type() {
        let mut form = state(
            json!({"type": "array", "items": {"type": "number"}}),
            json!([1, 2]),
        );
        form.apply("p", FieldInput::Text("[1, \"2\"]".into()));
        assert_eq!(form.get("p").unwrap().value, json!([1, 2]));
        assert_eq!(
            form.get("p").unwrap().error.as_deref(),
            Some("All elements in the array must be numbers.")
        );
        form.apply("p", FieldInput::Text("{\"a\":1}".into()));
        assert_eq!(
            form.get("p").unwrap().error.as_deref(),
            Some("Value must be an array.")
        );
    }

    #[test]
    fn string_array_splits_lines_and_clears_on_blur() {
        let mut form = state(json!({"type": "array"}), json!(["a", "b"]));
        form.apply("p", FieldInput::Text("a\nb\nc".into()));
        assert_eq!(form.get("p").unwrap().value, json!(["a", "b", "c"]));
        form.apply("p", FieldInput::Text(String::new()));
        assert_eq!(form.get("p").unwrap().value, json!([""]));
        form.apply("p", FieldInput::Blur);
        assert_eq!(form.get("p").unwrap().value, Value::Null);
    }

    #[test]
    fn multi_type_keeps_invalid_text_visible() {
        let mut form = state(json!({"type": ["integer", "object"]}), json!(1));
        form.apply("p", FieldInput::Text("42".into()));
        assert_eq!(form.get("p").unwrap().value, json!(42));
        form.apply("p", FieldInput::Text("true".into()));
        assert_eq!(form.get("p").unwrap().value, json!(42));
        assert_eq!(form.get("p").unwrap().text(), "true");
        assert_eq!(
            form.get("p").unwrap().error.as_deref(),
            Some("Value must be one of: integer, object")
        );
    }

    #[test]
    fn select_maps_back_to_the_typed_enum_value() {
        let mut form = state(
            json!({"type": ["integer", "null"], "enum": [1, 2, null],
                "values_display": {"1": "One", "2": "Two", "null": "None"}}),
            json!(1),
        );
        let field = form.get("p").unwrap();
        assert_eq!(
            field.select_options(),
            vec![
                ("1".to_string(), "One".to_string()),
                ("2".to_string(), "Two".to_string()),
                ("__null__".to_string(), "None".to_string()),
            ]
        );
        assert_eq!(field.choice().as_deref(), Some("1"));
        form.apply("p", FieldInput::Choice(Some("2".into())));
        assert_eq!(form.get("p").unwrap().value, json!(2));
        form.apply("p", FieldInput::Choice(Some("__null__".into())));
        assert_eq!(form.get("p").unwrap().value, Value::Null);
    }

    #[test]
    fn object_enum_options_are_keyed_by_their_canonical_json_form() {
        let envs = json!([
            {"replicas": 1, "name": "dev"},
            {"name": "prod", "replicas": 5}
        ]);
        let mut form = state(
            json!({"type": "object", "enum": envs,
            "values_display": {
                "{\"replicas\": 1, \"name\": \"dev\"}": "Development",
                "{\"replicas\": 5, \"name\": \"prod\"}": "Production"
            }}),
            json!({"replicas": 5, "name": "prod"}),
        );
        let field = form.get("p").unwrap();
        assert_eq!(
            field.select_options(),
            vec![
                (
                    r#"{"name":"dev","replicas":1}"#.to_string(),
                    "Development".to_string()
                ),
                (
                    r#"{"name":"prod","replicas":5}"#.to_string(),
                    "Production".to_string()
                ),
            ]
        );
        assert_eq!(
            field.choice().as_deref(),
            Some(r#"{"name":"prod","replicas":5}"#)
        );
        form.apply(
            "p",
            FieldInput::Choice(Some(r#"{"name":"dev","replicas":1}"#.into())),
        );
        assert_eq!(
            form.get("p").unwrap().value,
            json!({"name": "dev", "replicas": 1})
        );
    }

    #[test]
    fn object_enum_values_display_falls_back_to_the_canonical_json_key() {
        let form = state(
            json!({"type": "object", "enum": [{"name": "dev", "replicas": 1}],
                "values_display": {"{\"replicas\": 1, \"name\": \"dev\"}": "Development"}}),
            json!({"name": "dev", "replicas": 1}),
        );
        assert_eq!(
            form.get("p").unwrap().select_options(),
            vec![(
                r#"{"name":"dev","replicas":1}"#.to_string(),
                "Development".to_string()
            )]
        );
        assert_eq!(
            choice_key(&json!({"ratio": 1.0, "values": [true, null, "x"]})),
            r#"{"ratio":1,"values":[true,null,"x"]}"#
        );
        assert!(!choice_key(&json!({"huge": 1e21})).contains("9223372036854775807"));
    }

    #[test]
    fn object_multi_select_maps_choices_back_to_the_original_objects() {
        let mut form = state(
            json!({"type": "array", "enum": [{"name": "dev", "replicas": 1}],
                "values_display": {"{\"replicas\": 1, \"name\": \"dev\"}": "Development"}}),
            Value::Null,
        );
        let field = form.get("p").unwrap();
        assert_eq!(
            field.multi_options(),
            vec![(
                r#"{"name":"dev","replicas":1}"#.to_string(),
                "Development".to_string()
            )]
        );
        form.apply(
            "p",
            FieldInput::Choices(vec![r#"{"name":"dev","replicas":1}"#.into()]),
        );
        assert_eq!(
            form.get("p").unwrap().value,
            json!([{"name": "dev", "replicas": 1}])
        );
    }

    #[test]
    fn multi_select_maps_examples_and_clears_to_null() {
        let mut form = state(
            json!({"type": "array", "examples": ["a", "b"],
                "values_display": {"a": "Alpha"}}),
            json!([]),
        );
        let field = form.get("p").unwrap();
        assert_eq!(
            field.multi_options(),
            vec![
                ("a".to_string(), "Alpha".to_string()),
                ("b".to_string(), "b".to_string()),
            ]
        );
        form.apply("p", FieldInput::Choices(vec!["b".into(), "a".into()]));
        assert_eq!(form.get("p").unwrap().value, json!(["b", "a"]));
        form.apply("p", FieldInput::Choices(Vec::new()));
        assert_eq!(form.get("p").unwrap().value, Value::Null);
    }

    #[test]
    fn sections_follow_first_seen_order_and_flag_required_errors() {
        let params = [
            (
                "a".to_string(),
                param(json!({"type": "string", "section": "One"}), json!("x")),
            ),
            (
                "b".to_string(),
                param(json!({"type": "string", "section": "Two"}), Value::Null),
            ),
            (
                "c".to_string(),
                param(json!({"type": "string", "section": "One"}), json!("y")),
            ),
        ];
        let form = FormState::new(params);
        let sections = form.sections("Run Parameters");
        assert_eq!(sections.len(), 2);
        assert_eq!(sections[0].title, "One");
        assert!(!sections[0].has_error);
        assert_eq!(sections[1].title, "Two");
        assert!(sections[1].has_error);
        assert_eq!(sections[0].fields.len(), 2);
    }
}
