//! Shared query validation for the REST readers: pydantic's `detail` array, with every invalid
//! query parameter listed in the reference's declaration order.

use serde_json::{Map, Value, json};

/// One pydantic query-parameter error (`type`, `loc`, `msg`, `input`, optional `ctx`).
#[derive(Debug, Clone, PartialEq)]
pub struct QueryParamError {
    pub loc: Box<Vec<Value>>,
    pub input: String,
    pub message: String,
    pub kind: &'static str,
    pub ctx: Option<Box<Value>>,
}

impl QueryParamError {
    pub fn new(
        field: impl Into<String>,
        input: impl Into<String>,
        message: impl Into<String>,
        kind: &'static str,
    ) -> Self {
        Self {
            loc: Box::new(vec![json!("query"), json!(field.into())]),
            input: input.into(),
            message: message.into(),
            kind,
            ctx: None,
        }
    }

    pub fn at_index(mut self, index: usize) -> Self {
        self.loc.push(json!(index));
        self
    }

    pub fn with_branch(mut self, branch: &str) -> Self {
        self.loc.push(json!(branch));
        self
    }

    pub fn with_ctx(mut self, ctx: Value) -> Self {
        self.ctx = Some(Box::new(ctx));
        self
    }

    pub fn field(&self) -> &str {
        self.loc.get(1).and_then(Value::as_str).unwrap_or_default()
    }

    pub fn at_plain_field(&self) -> bool {
        self.loc.len() == 2
    }

    pub fn to_json(&self) -> Value {
        let mut error = Map::new();
        error.insert("type".into(), json!(self.kind));
        error.insert("loc".into(), Value::Array((*self.loc).clone()));
        error.insert("msg".into(), json!(self.message));
        error.insert("input".into(), json!(self.input));
        if let Some(ctx) = &self.ctx {
            error.insert("ctx".into(), (**ctx).clone());
        }
        Value::Object(error)
    }
}

pub fn invalid_body(errors: &[QueryParamError]) -> String {
    let detail: Vec<Value> = errors.iter().map(QueryParamError::to_json).collect();
    json!({ "detail": detail }).to_string()
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct QueryErrors {
    issues: Vec<QueryParamError>,
}

impl QueryErrors {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, error: QueryParamError) {
        self.issues.push(error);
    }

    pub fn extend(&mut self, errors: impl IntoIterator<Item = QueryParamError>) {
        self.issues.extend(errors);
    }

    pub fn is_empty(&self) -> bool {
        self.issues.is_empty()
    }

    pub fn into_vec(self) -> Vec<QueryParamError> {
        self.issues
    }
}

pub fn int_parsing(field: &str, input: &str) -> QueryParamError {
    QueryParamError::new(
        field,
        input,
        "Input should be a valid integer, unable to parse string as an integer",
        "int_parsing",
    )
}

pub fn path_int_parsing(field: &str, input: &str) -> QueryParamError {
    let mut error = int_parsing(field, input);
    error.loc = Box::new(vec![json!("path"), json!(field)]);
    error
}

pub fn float_parsing(field: &str, input: &str) -> QueryParamError {
    QueryParamError::new(
        field,
        input,
        "Input should be a valid number, unable to parse string as a number",
        "float_parsing",
    )
}

pub fn greater_than_equal(field: &str, input: &str, bound: i64) -> QueryParamError {
    QueryParamError::new(
        field,
        input,
        format!("Input should be greater than or equal to {bound}"),
        "greater_than_equal",
    )
    .with_ctx(json!({ "ge": bound }))
}

pub fn bool_parsing(field: &str, input: &str) -> QueryParamError {
    QueryParamError::new(
        field,
        input,
        "Input should be a valid boolean, unable to interpret input",
        "bool_parsing",
    )
}

/// The strings pydantic accepts for a query boolean, case-insensitively.
pub fn bool_value(raw: &str) -> Option<bool> {
    match raw.to_lowercase().as_str() {
        "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
        "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
        _ => None,
    }
}

/// Python integers are unbounded and pydantic accepts surrounding whitespace, a leading `+/-`
/// and single underscores between digits; values outside `i64` are clamped.
pub fn parse_integer(field: &str, value: &str) -> Result<i64, QueryParamError> {
    let trimmed = value.trim();
    let (sign, digits_text) = match trimmed.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    if digits_text.is_empty() {
        return Err(int_parsing(field, value));
    }
    let mut digits = String::with_capacity(digits_text.len());
    let mut previous_digit = false;
    for character in digits_text.chars() {
        if character == '_' {
            if !previous_digit {
                return Err(int_parsing(field, value));
            }
            previous_digit = false;
        } else if character.is_ascii_digit() {
            digits.push(character);
            previous_digit = true;
        } else {
            return Err(int_parsing(field, value));
        }
    }
    if !previous_digit || digits.is_empty() {
        return Err(int_parsing(field, value));
    }
    let cleaned = format!("{sign}{digits}");
    match cleaned.parse::<i128>() {
        Ok(parsed) => Ok(parsed.clamp(i64::MIN as i128, i64::MAX as i128) as i64),
        Err(_) => Ok(if cleaned.starts_with('-') {
            i64::MIN
        } else {
            i64::MAX
        }),
    }
}

/// `NonNegativeInt`: `int_parsing` or `greater_than_equal` with the pydantic context.
pub fn parse_non_negative(field: &str, value: &str) -> Result<i64, QueryParamError> {
    let parsed = parse_integer(field, value)?;
    if parsed < 0 {
        return Err(greater_than_equal(field, value, 0));
    }
    Ok(parsed)
}

fn datetime_error_reason(input: &str) -> &'static str {
    if input.len() < 10 {
        return "input is too short";
    }
    let bytes = input.as_bytes();
    if !bytes[..4].iter().all(u8::is_ascii_digit) || bytes[4] != b'-' {
        return "invalid character in year";
    }
    let month = std::str::from_utf8(&bytes[5..7])
        .ok()
        .and_then(|text| text.parse::<u32>().ok());
    let Some(month) = month else {
        return "invalid character in year";
    };
    if !(1..=12).contains(&month) {
        return "month value is outside expected range of 1-12";
    }
    if bytes[7] != b'-' {
        return "invalid character in year";
    }
    let day = std::str::from_utf8(&bytes[8..10])
        .ok()
        .and_then(|text| text.parse::<u32>().ok());
    let Some(day) = day else {
        return "invalid character in year";
    };
    let year = std::str::from_utf8(&bytes[..4])
        .ok()
        .and_then(|text| text.parse::<i32>().ok())
        .unwrap_or_default();
    if chrono::NaiveDate::from_ymd_opt(year, month, day).is_none() {
        return "day value is outside expected range";
    }
    "unexpected extra characters at the end of the input"
}

pub fn datetime_from_date_parsing(field: &str, input: &str) -> QueryParamError {
    let reason = datetime_error_reason(input);
    QueryParamError::new(
        field,
        input,
        format!("Input should be a valid datetime or date, {reason}"),
        "datetime_from_date_parsing",
    )
    .with_ctx(json!({ "error": reason }))
}

/// The pydantic `date` query-param errors: malformed input vs a datetime with a time part.
pub fn date_from_datetime_parsing(field: &str, input: &str) -> QueryParamError {
    let reason = datetime_error_reason(input);
    QueryParamError::new(
        field,
        input,
        format!("Input should be a valid date or datetime, {reason}"),
        "date_from_datetime_parsing",
    )
    .with_ctx(json!({ "error": reason }))
}

pub fn date_from_datetime_inexact(field: &str, input: &str) -> QueryParamError {
    QueryParamError::new(
        field,
        input,
        "Datetimes provided to dates should have zero time - e.g. be exact dates",
        "date_from_datetime_inexact",
    )
}

/// Parses a raw query string into `(key, value)` pairs, decoded in URL order.
pub fn pairs(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

pub fn last<'a>(pairs: &'a [(String, String)], name: &str) -> Option<&'a str> {
    pairs
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

pub fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => {
                        out.push(byte);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Percent-decode a URL path: `%XX` becomes a byte, `+` stays `+` (space is `%20` in paths).
pub fn percent_decode_path(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => {
                        out.push(byte);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_json_keeps_pydantic_field_order() {
        let error = greater_than_equal("limit", "-1", 0);
        assert_eq!(
            error.to_json().to_string(),
            r#"{"type":"greater_than_equal","loc":["query","limit"],"msg":"Input should be greater than or equal to 0","input":"-1","ctx":{"ge":0}}"#
        );
        let indexed = int_parsing("map_index", "x").at_index(2);
        assert_eq!(
            indexed.to_json()["loc"].to_string(),
            r#"["query","map_index",2]"#
        );
    }

    #[test]
    fn scalar_parameters_take_the_last_occurrence() {
        let pairs = pairs("limit=-1&limit=5&map_index=x&map_index=y");
        assert_eq!(last(&pairs, "limit"), Some("5"));
        assert_eq!(last(&pairs, "map_index"), Some("y"));
    }

    #[test]
    fn query_boolean_spellings_match_pydantic() {
        for raw in ["1", "on", "t", "true", "y", "yes", "TRUE", "Yes"] {
            assert_eq!(bool_value(raw), Some(true), "{raw}");
        }
        for raw in ["0", "off", "f", "false", "n", "no", "FALSE", "Off"] {
            assert_eq!(bool_value(raw), Some(false), "{raw}");
        }
        for raw in ["", "2", "bogus", " true"] {
            assert_eq!(bool_value(raw), None, "{raw}");
        }
    }
}
