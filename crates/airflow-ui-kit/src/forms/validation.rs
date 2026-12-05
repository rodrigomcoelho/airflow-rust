//! Validation and text parsing for the flexible form.
//!
//! The messages are the English bundle of
//! `airflow-core/src/airflow/ui/public/i18n/locales/en/components.json`
//! (`flexibleForm.*`). Pass a translated [`FormLabels`] from the call site to
//! localize them; the shell's i18n unit owns the 21 locales.

use serde_json::Value;

/// English labels and validation messages of the flexible form.
///
/// Defaults are verbatim from the upstream `components` namespace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormLabels {
    /// Placeholder of a single-select.
    pub placeholder: String,
    /// Placeholder/aria label of a multi-select.
    pub placeholder_multi: String,
    /// Placeholder of the string-array textarea.
    pub placeholder_array: String,
    /// Placeholder of a text input with examples.
    pub placeholder_examples: String,
    /// Placeholder of a duration input.
    pub duration_placeholder: String,
    /// Required-field error.
    pub validation_error_required: String,
    /// Duration parse error.
    pub validation_error_duration: String,
    /// Array value is not an array.
    pub validation_error_array_not_array: String,
    /// Number array contains a non-number.
    pub validation_error_array_not_numbers: String,
    /// Object array contains a non-object.
    pub validation_error_array_not_object: String,
    /// Number input contains a non-number.
    pub validation_error_number: String,
    /// A boolean value that is not in the schema.
    pub validation_error_multi_type: String,
    /// Accessible label of the password reveal button.
    pub show_password: String,
    /// Accessible label of the password hide button.
    pub hide_password: String,
}

impl Default for FormLabels {
    fn default() -> Self {
        Self {
            placeholder: "Select Value".to_string(),
            placeholder_multi: "Select one or multiple values".to_string(),
            placeholder_array: "Enter each string on a new line".to_string(),
            placeholder_examples: "Start typing to see options".to_string(),
            duration_placeholder: "Enter Duration in ISO 8601 format".to_string(),
            validation_error_required: "This field is required".to_string(),
            validation_error_duration: "Invalid ISO 8601 duration format".to_string(),
            validation_error_array_not_array: "Value must be an array.".to_string(),
            validation_error_array_not_numbers: "All elements in the array must be numbers."
                .to_string(),
            validation_error_array_not_object: "All elements in the array must be objects."
                .to_string(),
            validation_error_number: "Must be a valid number".to_string(),
            validation_error_multi_type: "Value must be one of".to_string(),
            show_password: "Show password".to_string(),
            hide_password: "Hide password".to_string(),
        }
    }
}

impl FormLabels {
    /// Builds the multi-type error upstream renders inline.
    pub fn multi_type_error(&self, types: &[&str]) -> String {
        format!("{}: {}", self.validation_error_multi_type, types.join(", "))
    }
}

/// One user action on a field control.
#[derive(Clone, Debug, PartialEq)]
pub enum FieldInput {
    /// Text typed into an input or textarea.
    Text(String),
    /// New checked state of a switch.
    Checked(bool),
    /// Selected option value of a single-select; `None` clears the field.
    Choice(Option<String>),
    /// Selected option values of a multi-select.
    Choices(Vec<String>),
    /// The control lost focus (string arrays turn `[""]` into null).
    Blur,
}

/// Whether an ISO 8601 duration (or a bare millisecond count) is valid.
///
/// This is the Rust equivalent of `dayjs.duration(value)` followed by
/// `!Number.isNaN(duration.asMilliseconds())` in `FieldDuration.tsx`: dayjs
/// also accepts a bare number (milliseconds), decimals and a comma decimal
/// separator (the field normalizes commas before validating).
pub fn is_iso8601_duration(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    if value
        .chars()
        .all(|character| character.is_ascii_digit() || character == '.')
    {
        return value.parse::<f64>().is_ok_and(f64::is_finite);
    }
    if !value.starts_with('P') {
        return false;
    }

    let mut previous_date = 0_u8;
    let mut previous_time = 0_u8;
    let mut any_date = false;
    let mut any_time = false;
    let mut in_time = false;
    let bytes = value.as_bytes();
    let mut index = 1;
    while index < bytes.len() {
        if bytes[index] == b'T' {
            if in_time || index + 1 == bytes.len() {
                return false;
            }
            in_time = true;
            index += 1;
            continue;
        }

        let start = index;
        let mut seen_dot = false;
        while index < bytes.len()
            && (bytes[index].is_ascii_digit() || (bytes[index] == b'.' && !seen_dot))
        {
            seen_dot |= bytes[index] == b'.';
            index += 1;
        }
        if start == index {
            return false;
        }
        let Ok(component) = value[start..index].parse::<f64>() else {
            return false;
        };
        if !component.is_finite() {
            return false;
        }
        let Some(&designator) = bytes.get(index) else {
            return false;
        };
        index += 1;

        let rank = match (in_time, designator) {
            (false, b'Y') => 1,
            (false, b'M') => 2,
            (false, b'W') => 3,
            (false, b'D') => 4,
            (true, b'H') => {
                any_time = true;
                1
            }
            (true, b'M') => {
                any_time = true;
                2
            }
            (true, b'S') => {
                any_time = true;
                3
            }
            _ => return false,
        };
        if in_time {
            if rank <= previous_time {
                return false;
            }
            previous_time = rank;
        } else {
            if rank <= previous_date {
                return false;
            }
            previous_date = rank;
            any_date = true;
        }
    }

    any_date || any_time
}

/// A required field is empty when it is null or an empty string.
pub(crate) fn is_empty(value: &Value) -> bool {
    matches!(value, Value::Null) || value.as_str().is_some_and(str::is_empty)
}

/// Whether a parsed JSON value matches one of the schema's non-null types.
pub(crate) fn matches_schema_type(value: &Value, types: &[&str]) -> bool {
    let value_type = match value {
        Value::Array(_) => "array",
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) => {
            if number.is_i64() || number.is_u64() {
                "integer"
            } else {
                "number"
            }
        }
        Value::Object(_) => "object",
        Value::String(_) => "string",
    };
    types.iter().any(|declared| {
        *declared == value_type
            || (*declared == "number" && value_type == "integer")
            || (*declared == "integer"
                && value.as_f64().is_some_and(|number| number.fract() == 0.0))
    })
}

/// Parses `value` as JSON, with an error string suitable for the form.
pub(crate) fn parse_json(value: &str) -> Result<Value, String> {
    serde_json::from_str(value).map_err(|error| format!("Invalid JSON: {error}"))
}

/// Validates a typed value against the required/format rules of the field.
///
/// JSON text entered into the object, array and multi-type fields is parsed
/// while typing, so their errors are produced by [`crate::forms::FormState`].
pub(crate) fn validate_value(
    required: bool,
    kind: crate::forms::FieldKind,
    schema: &crate::forms::ParamSchema,
    value: &Value,
    labels: &FormLabels,
) -> Option<String> {
    if required && is_empty(value) {
        return Some(labels.validation_error_required.clone());
    }
    match kind {
        crate::forms::FieldKind::Duration => value
            .as_str()
            .filter(|text| !text.is_empty())
            .filter(|text| !is_iso8601_duration(text))
            .map(|_| labels.validation_error_duration.clone()),
        crate::forms::FieldKind::AdvancedArray => {
            array_error(schema.item_type().unwrap_or("object"), value, labels)
        }
        _ => None,
    }
}

/// Validates an array value against its declared item type.
pub(crate) fn array_error(item_type: &str, value: &Value, labels: &FormLabels) -> Option<String> {
    let Some(items) = value.as_array() else {
        return Some(labels.validation_error_array_not_array.clone());
    };
    match item_type {
        "number" | "integer" if !items.iter().all(Value::is_number) => {
            Some(labels.validation_error_array_not_numbers.clone())
        }
        "object" if !items.iter().all(Value::is_object) => {
            Some(labels.validation_error_array_not_object.clone())
        }
        _ => None,
    }
}

/// Parses the textarea of a multi-type field.
pub(crate) fn parse_multi_type(
    text: &str,
    types: &[&str],
    string_allowed: bool,
    labels: &FormLabels,
) -> Result<Value, String> {
    if let Ok(parsed) = serde_json::from_str::<Value>(text)
        && matches_schema_type(&parsed, types)
    {
        return Ok(parsed);
    }
    if string_allowed {
        return Ok(Value::String(text.to_string()));
    }
    Err(labels.multi_type_error(types))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn valid_durations_follow_dayjs() {
        for valid in [
            "PT15M",
            "P1D",
            "PT1H30M",
            "P1Y2M3DT4H5M6.7S",
            "P2W",
            "P0D",
            "PT0S",
            "5",
            "1.5",
        ] {
            assert!(is_iso8601_duration(valid), "{valid}");
        }
        for invalid in [
            "", "garbage", "P", "PT", "1D", "P1H", "PT1D", "P1D2Y", "PT1M2H", "P1D1D", "P1DT",
            "-P1D", "P1D ",
        ] {
            assert!(!is_iso8601_duration(invalid), "{invalid}");
        }
    }

    #[test]
    fn multi_type_matches_integers_and_falls_back_to_strings() {
        let labels = FormLabels::default();
        assert_eq!(
            parse_multi_type("42", &["integer", "string"], true, &labels).unwrap(),
            json!(42)
        );
        assert_eq!(
            parse_multi_type("4.5", &["integer", "string"], true, &labels).unwrap(),
            json!("4.5")
        );
        assert_eq!(
            parse_multi_type("{\"a\":1}", &["string", "object"], true, &labels).unwrap(),
            json!({"a": 1})
        );
        assert_eq!(
            parse_multi_type("nightly", &["string", "object"], true, &labels).unwrap(),
            json!("nightly")
        );
        let error = parse_multi_type("true", &["integer", "object"], false, &labels).unwrap_err();
        assert_eq!(error, "Value must be one of: integer, object");
    }

    #[test]
    fn array_errors_are_typed() {
        let labels = FormLabels::default();
        assert_eq!(
            array_error("number", &json!([1, "2"]), &labels).unwrap(),
            labels.validation_error_array_not_numbers
        );
        assert_eq!(
            array_error("object", &json!([{"a": 1}, 2]), &labels).unwrap(),
            labels.validation_error_array_not_object
        );
        assert_eq!(
            array_error("number", &json!({"a": 1}), &labels).unwrap(),
            labels.validation_error_array_not_array
        );
        assert!(array_error("string", &json!(["a"]), &labels).is_none());
    }

    #[test]
    fn required_errors_cover_null_and_empty_strings() {
        let labels = FormLabels::default();
        assert_eq!(
            validate_value(
                true,
                crate::forms::FieldKind::String,
                &crate::forms::ParamSchema::default(),
                &Value::Null,
                &labels,
            )
            .unwrap(),
            "This field is required"
        );
        assert!(
            validate_value(
                true,
                crate::forms::FieldKind::String,
                &crate::forms::ParamSchema::default(),
                &json!("x"),
                &labels,
            )
            .is_none()
        );
        assert!(
            validate_value(
                false,
                crate::forms::FieldKind::String,
                &crate::forms::ParamSchema::default(),
                &Value::Null,
                &labels,
            )
            .is_none()
        );
    }
}
