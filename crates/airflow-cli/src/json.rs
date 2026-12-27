//! Python-compatible JSON, repr and URL helpers used by the CLI output.

use serde_json::Value;

fn escape_string(text: &str, quote: char) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push(quote);
    for c in text.chars() {
        match c {
            '"' if quote == '"' => out.push_str("\\\""),
            '\'' if quote == '\'' => out.push_str("\\'"),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c if !c.is_ascii() && c.is_control() => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

fn py_json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) >= 0x80 => push_unicode_escape(&mut out, c),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn push_unicode_escape(out: &mut String, c: char) {
    let code = c as u32;
    if code <= 0xFFFF {
        out.push_str(&format!("\\u{code:04x}"));
        return;
    }
    let code = code - 0x10000;
    let high = 0xD800 + (code >> 10);
    let low = 0xDC00 + (code & 0x3FF);
    out.push_str(&format!("\\u{high:04x}\\u{low:04x}"));
}

/// Python `json.dumps(value, indent=indent, sort_keys=sort_keys)` with `ensure_ascii=True`.
pub fn dumps(value: &Value, indent: Option<usize>, sort_keys: bool) -> String {
    let mut out = String::new();
    write_json(&mut out, value, indent, sort_keys, 0);
    out
}

fn write_json(
    out: &mut String,
    value: &Value,
    indent: Option<usize>,
    sort_keys: bool,
    depth: usize,
) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => out.push_str(&number.to_string()),
        Value::String(text) => out.push_str(&py_json_string(text)),
        Value::Array(items) if items.is_empty() => out.push_str("[]"),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                if let Some(step) = indent {
                    out.push('\n');
                    out.push_str(&" ".repeat(step * (depth + 1)));
                } else if index > 0 {
                    out.push(' ');
                }
                write_json(out, item, indent, sort_keys, depth + 1);
            }
            if let Some(step) = indent {
                out.push('\n');
                out.push_str(&" ".repeat(step * depth));
            }
            out.push(']');
        }
        Value::Object(map) if map.is_empty() => out.push_str("{}"),
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            if sort_keys {
                entries.sort_by(|a, b| a.0.cmp(b.0));
            }
            out.push('{');
            for (index, (key, item)) in entries.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                if let Some(step) = indent {
                    out.push('\n');
                    out.push_str(&" ".repeat(step * (depth + 1)));
                } else if index > 0 {
                    out.push(' ');
                }
                out.push_str(&py_json_string(key));
                out.push_str(": ");
                write_json(out, item, indent, sort_keys, depth + 1);
            }
            if let Some(step) = indent {
                out.push('\n');
                out.push_str(&" ".repeat(step * depth));
            }
            out.push('}');
        }
    }
}

/// Python `repr(value)` for JSON values (strings get single quotes).
pub fn repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Number(number) => python_number(number),
        Value::String(text) => {
            let quote = if text.contains('\'') && !text.contains('"') {
                '"'
            } else {
                '\''
            };
            escape_string(text, quote)
        }
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(repr).collect();
            format!("[{}]", parts.join(", "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(key, item)| format!("{}: {}", repr(&Value::String(key.clone())), repr(item)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
    }
}

fn python_number(number: &serde_json::Number) -> String {
    if let Some(value) = number.as_i64() {
        return value.to_string();
    }
    if let Some(value) = number.as_u64() {
        return value.to_string();
    }
    if let Some(value) = number.as_f64() {
        let text = value.to_string();
        if value.fract() == 0.0 && !text.contains(['.', 'e', 'E']) {
            return format!("{text}.0");
        }
        return text;
    }
    number.to_string()
}

/// Python `print(value)` text for a JSON value.
pub fn str_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => repr(other),
    }
}

fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

fn percent_encode(value: &str, plus_space: bool) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if is_unreserved(byte) {
            out.push(byte as char);
        } else if plus_space && byte == b' ' {
            out.push('+');
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// `urllib.parse.quote(value, safe="")`.
pub fn quote(value: &str) -> String {
    percent_encode(value, false)
}

/// `urllib.parse.quote_plus(value, safe="")`.
pub fn quote_plus(value: &str) -> String {
    percent_encode(value, true)
}

fn unquote_plus(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut raw = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                raw.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let hex = &value[index + 1..index + 3];
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => {
                        raw.push(byte);
                        index += 3;
                    }
                    Err(_) => {
                        raw.push(b'%');
                        index += 1;
                    }
                }
            }
            byte => {
                raw.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&raw).into_owned()
}

/// Python `dict(parse_qsl(query, keep_blank_values=True))`, preserving key order.
pub fn parse_qsl(query: &str) -> serde_json::Map<String, Value> {
    let mut map = serde_json::Map::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(
            unquote_plus(raw_key),
            Value::String(unquote_plus(raw_value)),
        );
    }
    map
}

/// Python `urllib.parse.urlencode(dict)`.
pub fn urlencode(map: &serde_json::Map<String, Value>) -> String {
    map.iter()
        .map(|(key, value)| format!("{}={}", quote_plus(key), quote_plus(&str_value(value))))
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    #[test]
    fn percent_before_a_multibyte_character_stays_literal() {
        assert_eq!(super::unquote_plus("%aé"), "%aé");
        assert_eq!(super::unquote_plus("%é1"), "%é1");
        assert_eq!(super::unquote_plus("%+f"), "% f");
        assert_eq!(super::unquote_plus("%C3%A9%4"), "é%4");
    }

    use super::*;

    #[test]
    fn json_matches_python_shapes() {
        let value = serde_json::json!({"b": [1, true, null], "a": "é"});
        assert_eq!(
            dumps(&value, None, true),
            r#"{"a": "\u00e9", "b": [1, true, null]}"#
        );
        assert_eq!(
            dumps(&value, Some(2), false),
            "{\n  \"b\": [\n    1,\n    true,\n    null\n  ],\n  \"a\": \"\\u00e9\"\n}"
        );
        assert_eq!(dumps(&serde_json::json!({}), Some(4), true), "{}");
    }

    #[test]
    fn repr_uses_python_quotes_and_booleans() {
        let value = serde_json::json!({"a": "it's", "b": [true, null, 2]});
        assert_eq!(repr(&value), "{'a': \"it's\", 'b': [True, None, 2]}");
        assert_eq!(str_value(&Value::String("plain".into())), "plain");
    }

    #[test]
    fn url_helpers_match_urllib() {
        assert_eq!(quote("a b/c"), "a%20b%2Fc");
        assert_eq!(quote_plus("a b/c"), "a+b%2Fc");
        let parsed = parse_qsl("a=1&b=x+y&c=");
        assert_eq!(str_value(&parsed["b"]), "x y");
        assert_eq!(urlencode(&parsed), "a=1&b=x+y&c=");
    }
}
