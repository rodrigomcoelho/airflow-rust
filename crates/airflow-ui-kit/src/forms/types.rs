//! JSON-schema parameter types for the flexible form.
//!
//! Mirrors the generated `ParamsSpec`/`ParamSpec` of the React UI:
//! `airflow-core/src/airflow/ui/src/queries/useDagParams.ts`. The schema is the
//! AIP-68 subset the form understands; anything else falls back to a text
//! field, exactly like upstream's `FieldSelector.tsx`.

use serde::de::{MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;

/// A JSON-schema `type` value: one name or a list (usually with `"null"`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SchemaType {
    /// A single JSON type.
    One(String),
    /// A JSON-schema type list, e.g. `["string", "null"]`.
    Many(Vec<String>),
}

impl SchemaType {
    /// Every declared type, including `"null"`.
    pub fn types(&self) -> Vec<&str> {
        match self {
            Self::One(name) => vec![name.as_str()],
            Self::Many(names) => names.iter().map(String::as_str).collect(),
        }
    }

    /// The declared types without `"null"`.
    pub fn non_null(&self) -> Vec<&str> {
        self.types()
            .into_iter()
            .filter(|name| *name != "null")
            .collect()
    }

    /// The type used to pick a field, preferring the first non-null entry.
    ///
    /// Port of `inferType` in `FlexibleForm/FieldSelector.tsx`.
    pub fn primary(&self) -> &str {
        match self {
            Self::One(name) => name,
            Self::Many(names) => names
                .iter()
                .find(|name| name.as_str() != "null")
                .map_or("string", String::as_str),
        }
    }
}

/// The AIP-68 schema of one parameter.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ParamSchema {
    /// A constant field is rendered as a hidden input.
    #[serde(rename = "const", skip_serializing_if = "Option::is_none")]
    pub r#const: Option<Value>,
    /// Markdown description, shown when the plain `description` is null.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description_md: Option<String>,
    /// Allowed values.
    #[serde(rename = "enum", skip_serializing_if = "Option::is_none")]
    pub r#enum: Option<Vec<Value>>,
    /// Example values; also the option source of a multi-select.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub examples: Option<Vec<Value>>,
    /// String format (`password`, `date`, `date-time`, `time`, `duration`,
    /// `multiline`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    /// JSON-schema items for an array; only `type` is used.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub items: Option<Value>,
    /// Largest numeric value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub maximum: Option<f64>,
    /// Largest string length.
    #[serde(rename = "maxLength", skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
    /// Smallest numeric value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum: Option<f64>,
    /// Smallest string length.
    #[serde(rename = "minLength", skip_serializing_if = "Option::is_none")]
    pub min_length: Option<u64>,
    /// Form section heading; empty means the form's default section.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
    /// Field label; empty means the parameter name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// JSON type or types.
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub r#type: Option<SchemaType>,
    /// Display labels for enum values, keyed by the string form of the value.
    #[serde(rename = "values_display", skip_serializing_if = "Option::is_none")]
    pub values_display: Option<BTreeMap<String, String>>,
}

impl ParamSchema {
    /// The declared type of `items`, when it is a single schema object.
    pub fn item_type(&self) -> Option<&str> {
        self.items
            .as_ref()
            .and_then(|items| items.get("type"))
            .and_then(Value::as_str)
    }
}

/// One parameter: schema, description and current value.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ParamSpec {
    /// Plain-text description; takes precedence over `schema.description_md`.
    pub description: Option<String>,
    /// The JSON schema of the parameter.
    pub schema: ParamSchema,
    /// The default/current value; `null` means unset.
    pub value: Value,
}

/// An ordered map of parameter name to [`ParamSpec`].
///
/// Upstream keeps the API object order so sections and fields keep their
/// position (`useParamStore.ts`). A plain map would sort or lose it, so this
/// wrapper serializes as an object in insertion order.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ParamsSpec(pub Vec<(String, ParamSpec)>);

impl ParamsSpec {
    /// An empty parameter list.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a parameter at the end, replacing an existing name in place.
    pub fn insert(&mut self, name: impl Into<String>, param: ParamSpec) {
        let name = name.into();
        if let Some((_, existing)) = self.0.iter_mut().find(|(key, _)| *key == name) {
            *existing = param;
        } else {
            self.0.push((name, param));
        }
    }

    /// Looks up a parameter by name.
    pub fn get(&self, name: &str) -> Option<&ParamSpec> {
        self.0
            .iter()
            .find_map(|(key, param)| (key == name).then_some(param))
    }

    /// Number of parameters.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no parameters.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Iterates in API order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &ParamSpec)> {
        self.0.iter().map(|(name, param)| (name.as_str(), param))
    }

    /// Merges the values of a JSON object into this schema.
    ///
    /// The schema order is kept, a stored value overrides the parameter's
    /// default, and keys outside the schema are appended with an empty schema
    /// (`useParamStore.setConf`). This is how a connection's `extra` and a
    /// trigger run's `conf` turn back into form fields.
    pub fn with_values(&self, values: &Value) -> ParamsSpec {
        let mut merged = ParamsSpec::new();
        for (name, param) in self.iter() {
            let mut param = param.clone();
            if let Some(value) = values.get(name) {
                param.value = value.clone();
            }
            merged.insert(name.to_string(), param);
        }
        if let Value::Object(map) = values {
            for (name, value) in map {
                if merged.get(name).is_none() {
                    merged.insert(
                        name.clone(),
                        ParamSpec {
                            description: None,
                            schema: ParamSchema::default(),
                            value: value.clone(),
                        },
                    );
                }
            }
        }
        merged
    }
}

impl FromIterator<(String, ParamSpec)> for ParamsSpec {
    fn from_iter<T: IntoIterator<Item = (String, ParamSpec)>>(iter: T) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl IntoIterator for ParamsSpec {
    type Item = (String, ParamSpec);
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a ParamsSpec {
    type Item = &'a (String, ParamSpec);
    type IntoIter = std::slice::Iter<'a, (String, ParamSpec)>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl Serialize for ParamsSpec {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, param) in &self.0 {
            map.serialize_entry(name, param)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for ParamsSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ParamsVisitor;

        impl<'de> Visitor<'de> for ParamsVisitor {
            type Value = ParamsSpec;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object mapping parameter names to parameter specs")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut params = Vec::with_capacity(map.size_hint().unwrap_or(0));
                while let Some((name, param)) = map.next_entry::<String, ParamSpec>()? {
                    params.push((name, param));
                }
                Ok(ParamsSpec(params))
            }
        }

        deserializer.deserialize_map(ParamsVisitor)
    }
}

/// The control the form renders for a parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldKind {
    /// `const` field, rendered as a hidden input.
    Hidden,
    /// Boolean switch.
    Bool,
    /// `datetime-local` input.
    DateTimeLocal,
    /// `date` input.
    Date,
    /// `time` input.
    Time,
    /// Single-select enum.
    Select,
    /// Multi-select enum/examples.
    MultiSelect,
    /// Textarea with one string per line.
    StringArray,
    /// JSON textarea validated against an item type.
    AdvancedArray,
    /// JSON textarea for an object.
    Object,
    /// Number input.
    Number,
    /// ISO 8601 duration text input.
    Duration,
    /// Multiline free text.
    Multiline,
    /// Masked text input.
    Password,
    /// Single-line text input (also the fallback).
    String,
    /// Textarea that accepts any of several schema types.
    MultiType,
}

impl FieldKind {
    /// Stable identifier used in `data-kind` and tests.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hidden => "hidden",
            Self::Bool => "bool",
            Self::DateTimeLocal => "datetime-local",
            Self::Date => "date",
            Self::Time => "time",
            Self::Select => "select",
            Self::MultiSelect => "multi-select",
            Self::StringArray => "string-array",
            Self::AdvancedArray => "advanced-array",
            Self::Object => "object",
            Self::Number => "number",
            Self::Duration => "duration",
            Self::Multiline => "multiline",
            Self::Password => "password",
            Self::String => "string",
            Self::MultiType => "multi-type",
        }
    }
}

/// Whether the parameter is required.
///
/// Port of `isParamRequired.tsx`: a declared type means required; a type list
/// containing `"null"` means optional.
pub fn is_required(spec: &ParamSpec) -> bool {
    spec.schema
        .r#type
        .as_ref()
        .is_some_and(|schema_type| match schema_type {
            SchemaType::One(_) => true,
            SchemaType::Many(types) => !types.iter().any(|name| name == "null"),
        })
}

/// Whether the parameter is a hidden constant.
///
/// `const: false`, `0` or `""` is not a constant in JavaScript and upstream
/// renders those as normal fields.
pub fn is_hidden(spec: &ParamSpec) -> bool {
    spec.schema
        .r#const
        .as_ref()
        .is_some_and(|value| match value {
            Value::Null => false,
            Value::Bool(flag) => *flag,
            Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
            Value::String(text) => !text.is_empty(),
            Value::Array(_) | Value::Object(_) => true,
        })
}

fn is_multi_type(schema: &ParamSchema) -> bool {
    matches!(&schema.r#type, Some(SchemaType::Many(types))
        if types.iter().filter(|name| name.as_str() != "null").count() > 1)
        && schema.r#enum.is_none()
        && schema.examples.is_none()
}

fn inferred_type(spec: &ParamSpec) -> String {
    if let Some(schema_type) = &spec.schema.r#type {
        return schema_type.primary().to_string();
    }
    match &spec.value {
        Value::Array(_) => "array".to_string(),
        Value::Null => "null".to_string(),
        Value::Bool(_) => "boolean".to_string(),
        Value::Number(_) => "number".to_string(),
        Value::String(_) => "string".to_string(),
        Value::Object(_) => "object".to_string(),
    }
}

/// Picks the control for a parameter.
///
/// Port of `FieldSelector.tsx`: the multi-type check comes first (before type
/// inference), then the format/type table in the same order as upstream.
pub fn field_kind(spec: &ParamSpec) -> FieldKind {
    if is_hidden(spec) {
        return FieldKind::Hidden;
    }
    if is_multi_type(&spec.schema) {
        return FieldKind::MultiType;
    }

    let field_type = inferred_type(spec);
    let format = spec.schema.format.as_deref();
    match field_type.as_str() {
        "boolean" => FieldKind::Bool,
        "string" => match format {
            Some("date-time") => FieldKind::DateTimeLocal,
            Some("date") => FieldKind::Date,
            Some("time") => FieldKind::Time,
            _ if spec.schema.r#enum.is_some() => FieldKind::Select,
            Some("duration") => FieldKind::Duration,
            Some("multiline") => FieldKind::Multiline,
            Some("password") => FieldKind::Password,
            _ => FieldKind::String,
        },
        "null" | "number" | "integer" if spec.schema.r#enum.is_some() => FieldKind::Select,
        "array" => {
            if spec.schema.examples.is_some() || spec.schema.r#enum.is_some() {
                FieldKind::MultiSelect
            } else if spec.schema.item_type().is_none_or(|item| item == "string") {
                FieldKind::StringArray
            } else {
                FieldKind::AdvancedArray
            }
        }
        "object" if spec.schema.r#enum.is_some() => FieldKind::Select,
        "object" => FieldKind::Object,
        "number" | "integer" => FieldKind::Number,
        _ => FieldKind::String,
    }
}

/// The hidden field's submitted value: JSON text, or an empty string.
///
/// Port of `HiddenInput.tsx`.
pub fn hidden_input_value(value: &Value) -> String {
    match value {
        Value::Null => "\"\"".to_string(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(schema: Value, value: Value) -> ParamSpec {
        ParamSpec {
            description: None,
            schema: serde_json::from_value(schema).unwrap(),
            value,
        }
    }

    #[test]
    fn required_follows_the_type_and_null_list() {
        assert!(is_required(&spec(json!({"type": "string"}), Value::Null)));
        assert!(is_required(&spec(json!({"type": ["string"]}), Value::Null)));
        assert!(!is_required(&spec(
            json!({"type": ["string", "null"]}),
            Value::Null
        )));
        assert!(!is_required(&spec(json!({}), Value::Null)));
        // Upstream treats the single string "null" as a declared type.
        assert!(is_required(&spec(json!({"type": "null"}), Value::Null)));
    }

    #[test]
    fn field_selection_matches_the_upstream_order() {
        assert_eq!(
            field_kind(&spec(json!({"type": "boolean"}), json!(true))),
            FieldKind::Bool
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": "string", "format": "date-time"}),
                json!("2026-01-01T00:00")
            )),
            FieldKind::DateTimeLocal
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": ["string", "null"], "enum": ["a", "b"]}),
                Value::Null
            )),
            FieldKind::Select
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": "array", "examples": ["a", "b"]}),
                json!([])
            )),
            FieldKind::MultiSelect
        );
        assert_eq!(
            field_kind(&spec(json!({"type": "array"}), json!([]))),
            FieldKind::StringArray
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": "array", "items": {"type": "number"}}),
                json!([])
            )),
            FieldKind::AdvancedArray
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": "object", "enum": [{"name": "dev"}]}),
                json!({"name": "dev"})
            )),
            FieldKind::Select
        );
        assert_eq!(
            field_kind(&spec(
                json!({"enum": [{"name": "inferred"}]}),
                json!({"name": "inferred"})
            )),
            FieldKind::Select
        );
        assert_eq!(
            field_kind(&spec(json!({}), json!({"name": "inferred"}))),
            FieldKind::Object
        );
        assert_eq!(
            field_kind(&spec(json!({"type": "object"}), json!({}))),
            FieldKind::Object
        );
        assert_eq!(
            field_kind(&spec(json!({"type": "integer"}), json!(1))),
            FieldKind::Number
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": "string", "format": "duration"}),
                json!("PT1H")
            )),
            FieldKind::Duration
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": "string", "format": "password"}),
                Value::Null
            )),
            FieldKind::Password
        );
        assert_eq!(
            field_kind(&spec(
                json!({"type": ["string", "object"]}),
                json!("nightly")
            )),
            FieldKind::MultiType
        );
    }

    #[test]
    fn type_is_inferred_from_the_value_when_missing() {
        assert_eq!(
            field_kind(&spec(json!({"format": "duration"}), json!("PT1H"))),
            FieldKind::Duration
        );
        // Without an items schema, upstream treats the array as strings.
        assert_eq!(
            field_kind(&spec(json!({}), json!([1, 2]))),
            FieldKind::StringArray
        );
        assert_eq!(field_kind(&spec(json!({}), json!(null))), FieldKind::String);
    }

    #[test]
    fn multi_type_is_not_used_when_options_exist() {
        assert_eq!(
            field_kind(&spec(
                json!({"type": ["string", "integer"], "examples": ["1"]}),
                json!([])
            )),
            FieldKind::String
        );
    }

    #[test]
    fn hidden_consts_are_truthy_only() {
        assert!(is_hidden(&spec(json!({"const": "x"}), json!("x"))));
        assert!(is_hidden(&spec(json!({"const": [1]}), json!([1]))));
        assert!(!is_hidden(&spec(json!({"const": false}), json!(false))));
        assert!(!is_hidden(&spec(json!({"const": 0}), json!(0))));
        assert!(!is_hidden(&spec(json!({"const": ""}), json!(""))));
        assert!(!is_hidden(&spec(json!({"const": null}), json!(null))));
        assert_eq!(hidden_input_value(&json!("a")), "\"a\"");
        assert_eq!(hidden_input_value(&Value::Null), "\"\"");
    }

    #[test]
    fn values_merge_into_the_schema_in_order() {
        let schema: ParamsSpec = serde_json::from_value(json!({
            "timeout": {"description": null, "schema": {"type": "integer"}, "value": 30},
            "mode": {"description": null, "schema": {"type": "string"}, "value": "a"}
        }))
        .unwrap();
        let merged = schema.with_values(&json!({"mode": "b", "custom": "x"}));
        let names: Vec<&str> = merged.iter().map(|(name, _)| name).collect();
        assert_eq!(names, ["timeout", "mode", "custom"]);
        assert_eq!(merged.get("timeout").unwrap().value, json!(30));
        assert_eq!(merged.get("mode").unwrap().value, json!("b"));
        assert_eq!(merged.get("custom").unwrap().value, json!("x"));
        assert_eq!(merged.get("custom").unwrap().schema, ParamSchema::default());
    }

    #[test]
    fn params_spec_keeps_wire_order_and_round_trips() {
        let wire = r#"{"b":{"description":null,"schema":{"type":"string"},"value":"B"},"a":{"description":null,"schema":{"type":"integer"},"value":1}}"#;
        let params: ParamsSpec = serde_json::from_str(wire).unwrap();
        assert_eq!(params.0[0].0, "b");
        assert_eq!(params.0[1].0, "a");
        assert_eq!(serde_json::to_string(&params).unwrap(), wire);
        assert!(params.get("a").is_some());
    }
}
