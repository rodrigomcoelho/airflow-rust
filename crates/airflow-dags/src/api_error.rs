//! FastAPI's error envelopes for the write endpoints: HTTP exceptions raised by hand and the
//! `RequestValidationError` array pydantic produces for a bad body.
//!
//! Source: `api_fastapi/core_api/app.py` (exception handlers) and the live 3.4.0 API.

use serde_json::{Map, Value, json};

/// A failed request, already shaped as the API answers it.
#[derive(Debug)]
pub enum ApiError {
    BadRequest(String),
    NotFound(String),
    /// A detail that is a list/object, e.g. the tuple the reference raises for a missing TI.
    NotFoundValue(Value),
    UnsupportedMedia(String),
    Unprocessable(Value),
    Conflict(Value),
    NotPorted(String),
    Internal(String),
}

impl ApiError {
    pub fn status(&self) -> u16 {
        match self {
            ApiError::BadRequest(_) => 400,
            ApiError::NotFound(_) | ApiError::NotFoundValue(_) => 404,
            ApiError::UnsupportedMedia(_) => 406,
            ApiError::Unprocessable(_) => 422,
            ApiError::Conflict(_) => 409,
            ApiError::NotPorted(_) => 501,
            ApiError::Internal(_) => 500,
        }
    }

    pub fn body(&self) -> String {
        match self {
            ApiError::BadRequest(detail) | ApiError::NotFound(detail) => {
                json!({ "detail": detail }).to_string()
            }
            ApiError::NotFoundValue(detail) => json!({ "detail": detail }).to_string(),
            ApiError::UnsupportedMedia(detail) => json!({ "detail": detail }).to_string(),
            ApiError::Unprocessable(detail) | ApiError::Conflict(detail) => {
                json!({ "detail": detail }).to_string()
            }
            ApiError::NotPorted(detail) | ApiError::Internal(detail) => {
                json!({ "detail": detail }).to_string()
            }
        }
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        ApiError::Internal(error.to_string())
    }
}

/// `RequestValidationError(errors=e.errors())`: the list is the body's `detail`.
pub fn unprocessable(errors: Vec<Value>) -> ApiError {
    ApiError::Unprocessable(Value::Array(errors))
}

pub fn field_error(kind: &str, field: &str, msg: &str, input: &Value) -> Value {
    json!({
        "type": kind,
        "loc": ["body", field],
        "msg": msg,
        "input": input,
    })
}

/// A `model_validator` failure: located at the body, not at a field.
pub fn model_error(msg: &str, input: &Value, partial: bool) -> Value {
    let mut error = Map::new();
    error.insert("type".into(), json!("value_error"));
    error.insert(
        "loc".into(),
        if partial { json!([]) } else { json!(["body"]) },
    );
    error.insert("msg".into(), json!(format!("Value error, {msg}")));
    error.insert("input".into(), input.clone());
    error.insert("ctx".into(), json!({ "error": {} }));
    if partial {
        error.insert(
            "url".into(),
            json!("https://errors.pydantic.dev/2.14/v/value_error"),
        );
    }
    Value::Object(error)
}

/// JSON body → object, or the 422 pydantic answers for a body it cannot read.
pub fn parse_body(bytes: &[u8]) -> Result<Map<String, Value>, ApiError> {
    if bytes.is_empty() {
        return Err(unprocessable(vec![json!({
            "type": "missing",
            "loc": ["body"],
            "msg": "Field required",
            "input": null,
        })]));
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|err| {
        // `json.JSONDecodeError` positions are zero-based offsets; serde's column is the count of
        // bytes consumed: the offset at end of input, one past it at a bad byte.
        let position = err.column() - usize::from(err.is_syntax() && err.column() > 0);
        let message = err.to_string();
        let last = bytes
            .iter()
            .rev()
            .find(|byte| !byte.is_ascii_whitespace())
            .copied();
        let reason = if message.starts_with("EOF while parsing an object") {
            match last {
                Some(b'{') | Some(b',') => "Expecting property name enclosed in double quotes",
                Some(b':') => "Expecting value",
                _ => "Expecting ',' delimiter",
            }
        } else if message.starts_with("EOF while parsing a list") {
            match last {
                Some(b'[') | Some(b',') => "Expecting value",
                _ => "Expecting ',' delimiter",
            }
        } else {
            "Expecting value"
        };
        unprocessable(vec![json!({
            "type": "json_invalid",
            "loc": ["body", position],
            "msg": "JSON decode error",
            "input": {},
            "ctx": { "error": reason },
        })])
    })?;
    match value {
        Value::Object(map) => Ok(map),
        other => Err(unprocessable(vec![json!({
            "type": "model_attributes_type",
            "loc": ["body"],
            "msg": "Input should be a valid dictionary or object to extract fields from",
            "input": other,
        })])),
    }
}

/// Python `int(text)` on a string: surrounding whitespace, optional sign, and single underscores
/// only between digits. Returns the canonical decimal spelling.
pub fn normalize_int_text(text: &str) -> Option<String> {
    let trimmed = text.trim();
    let (negative, digits) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    if digits.is_empty() {
        return None;
    }
    let mut out = String::new();
    let mut previous_digit = false;
    for ch in digits.chars() {
        if ch == '_' {
            if !previous_digit {
                return None;
            }
            previous_digit = false;
        } else if ch.is_ascii_digit() {
            out.push(ch);
            previous_digit = true;
        } else {
            return None;
        }
    }
    if !previous_digit {
        return None;
    }
    let digits = out.trim_start_matches('0');
    if digits.is_empty() {
        return Some("0".to_string());
    }
    Some(if negative {
        format!("-{digits}")
    } else {
        digits.to_string()
    })
}

/// pydantic's `missing` error for a required body field.
pub fn missing_field(name: &str, map: &Map<String, Value>) -> Value {
    json!({
        "type": "missing",
        "loc": ["body", name],
        "msg": "Field required",
        "input": Value::Object(map.clone()),
    })
}

/// pydantic's `string_too_long` error for a constrained string field.
pub fn string_too_long(name: &str, text: &str, max_length: usize) -> Value {
    json!({
        "type": "string_too_long",
        "loc": ["body", name],
        "msg": format!("String should have at most {max_length} characters"),
        "input": text,
        "ctx": { "max_length": max_length },
    })
}

/// pydantic's lax integer coercion for a JSON body value.
pub fn parse_int_value(value: &Value) -> Option<i32> {
    let number = match value {
        Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|float| float.is_finite() && float.fract() == 0.0)
                .map(|float| float as i64)
        }),
        Value::String(text) => normalize_int_text(text)?.parse::<i64>().ok(),
        _ => None,
    };
    number.and_then(|number| i32::try_from(number).ok())
}

/// The pydantic error pydantic raises for a body integer that does not parse.
pub fn int_value_error(name: &str, value: &Value) -> Value {
    let (kind, message) = match value {
        Value::Number(number) if number.as_f64().is_some_and(|float| float.fract() != 0.0) => (
            "int_from_float",
            "Input should be a valid integer, got a number with a fractional part",
        ),
        Value::String(_) => (
            "int_parsing",
            "Input should be a valid integer, unable to parse string as an integer",
        ),
        _ => ("int_type", "Input should be a valid integer"),
    };
    field_error(kind, name, message, value)
}

/// Every key of the body that the model does not declare: `extra_forbidden`, body order.
pub fn extra_errors(body: &Map<String, Value>, known: &[&str]) -> Vec<Value> {
    body.iter()
        .filter(|(key, _)| !known.contains(&key.as_str()))
        .map(|(key, value)| {
            field_error(
                "extra_forbidden",
                key,
                "Extra inputs are not permitted",
                value,
            )
        })
        .collect()
}

/// pydantic's lax bool: JSON booleans and numbers, plus the strings it accepts.
pub fn as_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::Number(number) => Some(number.as_f64().is_some_and(|value| value != 0.0)),
        Value::String(text) => match text.to_lowercase().as_str() {
            "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
            "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

pub fn bool_error(field: &str, input: &Value) -> Value {
    field_error(
        "bool_parsing",
        field,
        "Input should be a valid boolean, unable to interpret input",
        input,
    )
}

/// `AwareDatetime`: RFC 3339 (the `Z`/offset forms the API clients send) or a bare date.
pub fn as_datetime(value: &Value) -> Option<chrono::DateTime<chrono::Utc>> {
    use chrono::{NaiveDate, TimeZone, Utc};
    let text = value.as_str()?;
    if let Ok(datetime) = chrono::DateTime::parse_from_rfc3339(text) {
        return Some(datetime.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(text, format) {
            return Some(Utc.from_utc_datetime(&naive));
        }
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|naive| Utc.from_utc_datetime(&naive))
}

pub fn datetime_error(field: &str, input: &Value) -> Value {
    let too_short = input.as_str().is_none_or(|text| text.len() < 10);
    json!({
        "type": "datetime_from_date_parsing",
        "loc": ["body", field],
        "msg": if too_short {
            "Input should be a valid datetime or date, input is too short"
        } else {
            "Input should be a valid datetime or date, invalid character in year"
        },
        "input": input,
        "ctx": { "error": if too_short { "input is too short" } else { "invalid character in year" } },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bools_follow_pydantic() {
        assert_eq!(as_bool(&json!("yes")), Some(true));
        assert_eq!(as_bool(&json!("OFF")), Some(false));
        assert_eq!(as_bool(&json!(0)), Some(false));
        assert_eq!(as_bool(&json!("maybe")), None);
    }

    #[test]
    fn datetimes_accept_the_wire_forms() {
        assert_eq!(
            as_datetime(&json!("2026-05-01T00:00:00Z")).map(|dt| dt.to_rfc3339()),
            Some("2026-05-01T00:00:00+00:00".to_string())
        );
        assert!(as_datetime(&json!("yesterday")).is_none());
    }

    #[test]
    fn python_int_text_accepts_only_single_underscores_between_digits() {
        for (raw, expected) in [
            (" 10 ", "10"),
            ("+1_0", "10"),
            ("-1_0", "-10"),
            ("0007", "7"),
            ("-0", "0"),
        ] {
            assert_eq!(normalize_int_text(raw).as_deref(), Some(expected), "{raw}");
        }
        for raw in ["", " ", "_1", "1_", "1__0", "+", "-", "1e3", "0x10", "abc"] {
            assert_eq!(normalize_int_text(raw), None, "{raw}");
        }
    }

    #[test]
    fn empty_body_is_a_missing_field() {
        let error = parse_body(b"").expect_err("empty body must fail");
        assert_eq!(error.status(), 422);
        assert!(error.body().contains(r#""loc":["body"]"#));
    }
}
