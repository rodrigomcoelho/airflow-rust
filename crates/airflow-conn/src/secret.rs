//! `Connection` values from their serialized forms (`models/connection.py:236-280`,
//! `_shared/secrets_backend/base.py:135-150`).
//!
//! A secrets backend may hand back a connection as a URI (`postgres://user:pass@host:5432/db`)
//! or as a JSON object (`{"conn_type": "http", "host": ...}`); the reference decides by the
//! first non-space character and parses with `urllib.parse`/`Connection.from_json`. This module
//! is the one Rust implementation of both forms, shared by the admin CLI and the Execution API.

use serde_json::{Map, Value};

/// A serialized connection the reference would reject (malformed URI, bad JSON, unknown field).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseError;

impl std::fmt::Display for ParseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("invalid connection")
    }
}

impl std::error::Error for ParseError {}

/// The `Connection` fields a serialized value can carry, after the reference's normalization.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedConnection {
    pub conn_id: String,
    pub conn_type: Option<String>,
    pub description: Option<String>,
    pub host: Option<String>,
    pub schema: Option<String>,
    pub login: Option<String>,
    pub password: Option<String>,
    pub port: Option<i32>,
    pub extra: Option<String>,
    pub team_name: Option<String>,
}

/// `BaseSecretsBackend.deserialize_connection` (`_shared/secrets_backend/base.py:135-150`):
/// JSON when the value starts with `{`, a URI otherwise.
pub fn parse_env_connection(conn_id: &str, value: &str) -> Result<ParsedConnection, ParseError> {
    parse_env_connection_with_origin(conn_id, value).map(|(conn, _)| conn)
}

/// Like [`parse_env_connection`], but also reports whether the parsed value came from a JSON body
/// (not a URI, and not a JSON envelope that delegated to its `uri` field).
pub fn parse_env_connection_with_origin(
    conn_id: &str,
    value: &str,
) -> Result<(ParsedConnection, bool), ParseError> {
    parse_env_connection_inner(conn_id, value).map_err(|_| ParseError)
}

fn parse_env_connection_inner(conn_id: &str, value: &str) -> Result<(ParsedConnection, bool), ()> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(());
    }
    if trimmed.starts_with('{') {
        parse_from_json_inner(conn_id, trimmed)
    } else {
        parse_uri_inner(conn_id, trimmed).map(|conn| (conn, false))
    }
}

/// `Connection._parse_from_uri` (`models/connection.py:236-280`).
pub fn parse_uri(conn_id: &str, uri: &str) -> Result<ParsedConnection, ParseError> {
    parse_uri_inner(conn_id, uri).map_err(|_| ParseError)
}

fn parse_uri_inner(conn_id: &str, uri: &str) -> Result<ParsedConnection, ()> {
    let scheme_count = uri.matches("://").count();
    if scheme_count > 2 {
        return Err(());
    }
    let initial = split_url_parts(uri).0;
    if initial.is_empty() {
        // `_parse_from_uri` still parses the URL, but nothing meaningful is set.
        return Ok(ParsedConnection {
            conn_id: conn_id.to_string(),
            ..ParsedConnection::default()
        });
    }
    let host_with_protocol = scheme_count == 2;
    let replacement = if host_with_protocol { "" } else { "//" };
    let rest_of_url = uri.replace(&format!("{initial}://"), replacement);
    if host_with_protocol
        && let Some((protocol_part, _)) = rest_of_url.split_once("://")
        && (protocol_part.contains('@') || protocol_part.contains(':'))
    {
        return Err(());
    }
    let (parsed_scheme, authority, path, query, _fragment) = split_url_parts(&rest_of_url);
    let protocol = if host_with_protocol && !parsed_scheme.is_empty() {
        Some(parsed_scheme)
    } else {
        None
    };
    let (userinfo, host_port) = match authority.rsplit_once('@') {
        Some((userinfo, host_port)) => (Some(userinfo.to_string()), host_port),
        None => (None, authority.as_str()),
    };
    let (login, password) = match userinfo {
        Some(info) => {
            let (user, pass) = match info.split_once(':') {
                Some((user, pass)) => (user.to_string(), Some(pass.to_string())),
                None => (info, None),
            };
            let login = if user.is_empty() {
                user
            } else {
                unquote(&user)
            };
            let password = pass.map(|pass| {
                if pass.is_empty() {
                    pass
                } else {
                    unquote(&pass)
                }
            });
            (Some(login), password)
        }
        None => (None, None),
    };
    let (host_raw, port_text) = if host_port.starts_with('[') {
        match host_port.find(']') {
            Some(end) => {
                let host = &host_port[..=end];
                let rest = &host_port[end + 1..];
                let port = rest.strip_prefix(':');
                (host.to_string(), port.map(str::to_string))
            }
            None => (host_port.to_string(), None),
        }
    } else {
        match host_port.rsplit_once(':') {
            Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
                (host.to_string(), Some(port.to_string()))
            }
            Some((_host, _))
                if !host_port.ends_with(':') && host_port.matches(':').count() == 1 =>
            {
                return Err(());
            }
            _ => (host_port.to_string(), None),
        }
    };
    let port = match port_text {
        Some(text) => {
            let port: u32 = text.parse().map_err(|_| ())?;
            if port > 65535 {
                return Err(());
            }
            Some(port as i32)
        }
        None => None,
    };
    let hostname = if host_raw.contains('/') {
        let after_at = host_raw.rsplit('@').next().unwrap_or(&host_raw);
        after_at.split(':').next().unwrap_or(after_at).to_string()
    } else {
        host_raw
    };
    let hostname = unquote(&hostname).to_ascii_lowercase();
    let host = if !hostname.is_empty() {
        match &protocol {
            Some(protocol) => Some(format!("{protocol}://{hostname}")),
            None => Some(hostname),
        }
    } else if protocol.is_some() {
        // `_create_host(protocol, "")` returns the empty host.
        Some(String::new())
    } else {
        Some(String::new())
    };
    let quoted_schema = path.get(1..).unwrap_or("");
    let schema = if quoted_schema.is_empty() {
        String::new()
    } else {
        unquote(quoted_schema)
    };
    let conn_type = normalize_conn_type(&initial);
    let extra = if query.is_empty() || query == "?" {
        None
    } else {
        let parsed = parse_qsl(&query[1..]);
        let extra = if let Some(Value::String(raw)) = parsed.get("__extra__") {
            raw.clone()
        } else {
            let mut object = Map::new();
            for (key, value) in parsed {
                let parsed_value = match &value {
                    Value::String(text) if !text.is_empty() => {
                        serde_json::from_str::<Value>(text).unwrap_or(value.clone())
                    }
                    other => other.clone(),
                };
                object.insert(key, parsed_value);
            }
            dumps(&Value::Object(object))
        };
        // Validation mirrors `Connection.set_extra` / `__init__`: falsy extra skips validation.
        if !extra.is_empty() {
            validate_extra_json_inner(&extra)?;
        }
        Some(extra)
    };
    Ok(ParsedConnection {
        conn_id: conn_id.to_string(),
        conn_type: Some(conn_type),
        description: None,
        host,
        schema: Some(schema),
        login,
        password,
        port,
        extra,
        team_name: None,
    })
}

/// `Connection.from_json` (`models/connection.py:597-623`) followed by `Connection.__init__`:
/// a JSON object of constructor fields, with URI and individual values mutually exclusive.
pub fn parse_from_json(conn_id: &str, raw: &str) -> Result<ParsedConnection, ParseError> {
    parse_from_json_inner(conn_id, raw)
        .map(|(conn, _)| conn)
        .map_err(|_| ParseError)
}

fn parse_from_json_inner(conn_id: &str, raw: &str) -> Result<(ParsedConnection, bool), ()> {
    let parsed: Value = serde_json::from_str(raw).map_err(|_| ())?;
    let Value::Object(mut map) = parsed else {
        return Err(());
    };
    let removed_extra = map.remove("extra").unwrap_or(Value::Null);
    let extra = if has_python_truthy(&removed_extra) {
        Some(match removed_extra {
            Value::String(text) => text,
            other => dumps(&other),
        })
    } else {
        None
    };
    let conn_type = match map.remove("conn_type") {
        Some(Value::String(text)) if !text.is_empty() => Some(normalize_conn_type(&text)),
        Some(Value::String(_)) | Some(Value::Null) | None => None,
        Some(_) => return Err(()),
    };
    let port = match map.remove("port") {
        Some(value) if has_python_truthy(&value) => {
            let parsed = python_int(&value).ok_or(())?;
            Some(i32::try_from(parsed).map_err(|_| ())?)
        }
        _ => None,
    };
    let text = |value: Value| -> Result<Option<String>, ()> {
        match value {
            Value::Null => Ok(None),
            Value::String(text) => Ok(Some(text)),
            _ => Err(()),
        }
    };
    let mut conn = ParsedConnection {
        conn_id: conn_id.to_string(),
        conn_type,
        port,
        extra,
        ..ParsedConnection::default()
    };
    let mut uri: Option<String> = None;
    for (key, value) in map {
        match key.as_str() {
            "description" => conn.description = text(value)?,
            "host" => conn.host = text(value)?,
            "login" => conn.login = text(value)?,
            "password" => conn.password = text(value)?,
            "schema" => conn.schema = text(value)?,
            "uri" => uri = text(value)?,
            "team_name" => conn.team_name = text(value)?,
            _ => return Err(()),
        }
    }
    let mut from_json_body = true;
    if let Some(uri) = uri.filter(|uri| !uri.is_empty()) {
        let non_empty = |value: &Option<String>| value.as_deref().is_some_and(|v| !v.is_empty());
        let conflicting = conn.conn_type.is_some()
            || non_empty(&conn.host)
            || non_empty(&conn.login)
            || non_empty(&conn.password)
            || non_empty(&conn.schema)
            || conn.port.is_some_and(|port| port != 0)
            || non_empty(&conn.extra);
        if conflicting {
            return Err(());
        }
        let parsed = parse_uri_inner(conn_id, &uri)?;
        conn = ParsedConnection {
            description: conn.description,
            team_name: conn.team_name,
            ..parsed
        };
        from_json_body = false;
    }
    if let Some(extra) = conn.extra.as_deref()
        && !extra.is_empty()
    {
        validate_extra_json_inner(extra)?;
    }
    Ok((conn, from_json_body))
}

/// `Connection._normalize_conn_type` (`models/connection.py:229-234`).
pub fn normalize_conn_type(value: &str) -> String {
    if value == "postgresql" {
        "postgres".to_string()
    } else {
        value.replace('-', "_")
    }
}

/// `Connection._validate_extra`: `extra` must be a JSON object.
pub fn validate_extra_json(extra: &str) -> Result<Value, ParseError> {
    validate_extra_json_inner(extra).map_err(|_| ParseError)
}

fn validate_extra_json_inner(extra: &str) -> Result<Value, ()> {
    let parsed: Value = serde_json::from_str(extra).map_err(|_| ())?;
    if parsed.is_object() {
        Ok(parsed)
    } else {
        Err(())
    }
}

fn valid_python_scheme(uri: &str) -> String {
    let Some(colon) = uri.find(':') else {
        return String::new();
    };
    let candidate = &uri[..colon];
    let mut chars = candidate.chars();
    let Some(first) = chars.next() else {
        return String::new();
    };
    if !first.is_ascii_alphabetic() {
        return String::new();
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) {
        return String::new();
    }
    candidate.to_ascii_lowercase()
}

fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut raw = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let Ok(byte) = u8::from_str_radix(&value[index + 1..index + 3], 16)
        {
            raw.push(byte);
            index += 3;
            continue;
        }
        raw.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&raw).into_owned()
}

fn has_python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64() != Some(0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

fn python_int(value: &Value) -> Option<i64> {
    match value {
        Value::Bool(true) => Some(1),
        Value::Bool(false) => Some(0),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                return Some(value);
            }
            if let Some(value) = number.as_u64() {
                return i64::try_from(value).ok();
            }
            number.as_f64().map(|value| value.trunc() as i64)
        }
        Value::String(text) => {
            let text = text.trim();
            let (sign, digits) = match text.strip_prefix('-') {
                Some(rest) => (-1_i64, rest),
                None => (1, text.strip_prefix('+').unwrap_or(text)),
            };
            if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
            let value: i64 = digits.parse().ok()?;
            value.checked_mul(sign)
        }
        _ => None,
    }
}

fn split_url_parts(uri: &str) -> (String, String, String, String, String) {
    // (scheme, authority, path, query, fragment)
    let scheme = valid_python_scheme(uri);
    let without_scheme = if scheme.is_empty() {
        uri
    } else {
        &uri[scheme.len() + 1..]
    };
    let (after_slashes, rest_without_authority) = match without_scheme.strip_prefix("//") {
        Some(rest) => (Some(rest), ""),
        None => (None, without_scheme),
    };
    let (authority, rest) = match after_slashes {
        Some(rest) => match rest.find(['/', '?', '#']) {
            Some(index) => (&rest[..index], &rest[index..]),
            None => (rest, ""),
        },
        None => ("", rest_without_authority),
    };
    let (before_fragment, fragment) = match rest.split_once('#') {
        Some((body, frag)) => (body, format!("#{frag}")),
        None => (rest, String::new()),
    };
    let (path, query) = match before_fragment.split_once('?') {
        Some((path, query)) => (path.to_string(), format!("?{query}")),
        None => (before_fragment.to_string(), String::new()),
    };
    (scheme, authority.to_string(), path, query, fragment)
}

/// `urllib.parse.parse_qsl(query, keep_blank_values=True)` as an ordered map (last value wins).
fn parse_qsl(query: &str) -> Map<String, Value> {
    let mut map = Map::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, value),
            None => (pair, ""),
        };
        map.insert(unquote_plus(key), Value::String(unquote_plus(value)));
    }
    map
}

fn unquote_plus(value: &str) -> String {
    unquote(&value.replace('+', " "))
}

/// Python `json.dumps(value)` without indentation: `ensure_ascii` and the default separators.
fn dumps(value: &Value) -> String {
    let mut out = String::new();
    write_json(&mut out, value);
    out
}

fn write_json(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => out.push_str(&number.to_string()),
        Value::String(text) => write_json_string(out, text),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_json(out, item);
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            for (index, (key, item)) in map.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_json_string(out, key);
                out.push_str(": ");
                write_json(out, item);
            }
            out.push('}');
        }
    }
}

fn write_json_string(out: &mut String, text: &str) {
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
            c if (c as u32) < 0x20 || (c as u32) >= 0x7f => {
                let code = c as u32;
                if code <= 0xFFFF {
                    out.push_str(&format!("\\u{code:04x}"));
                } else {
                    let code = code - 0x10000;
                    out.push_str(&format!(
                        "\\u{:04x}\\u{:04x}",
                        0xD800 + (code >> 10),
                        0xDC00 + (code & 0x3FF)
                    ));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    #[test]
    fn percent_before_a_multibyte_character_stays_literal() {
        assert_eq!(super::unquote("%aé"), "%aé");
        assert_eq!(super::unquote("%é1"), "%é1");
        assert_eq!(super::unquote("%+f"), "%+f");
        assert_eq!(super::unquote("%C3%A9%4"), "é%4");
    }

    use super::*;

    #[test]
    fn uri_fields_match_airflow() {
        let conn = parse_uri("x", "http://u:p@host:8080/db?x=1&y=hello%20world").unwrap();
        assert_eq!(conn.conn_type.as_deref(), Some("http"));
        assert_eq!(conn.host.as_deref(), Some("host"));
        assert_eq!(conn.schema.as_deref(), Some("db"));
        assert_eq!(conn.login.as_deref(), Some("u"));
        assert_eq!(conn.password.as_deref(), Some("p"));
        assert_eq!(conn.port, Some(8080));
        assert_eq!(
            conn.extra.as_deref(),
            Some(r#"{"x": 1, "y": "hello world"}"#)
        );
    }

    #[test]
    fn uri_with_host_protocol_keeps_it_in_host() {
        let conn = parse_uri("x", "http://https://example.com/path").unwrap();
        assert_eq!(conn.conn_type.as_deref(), Some("http"));
        assert_eq!(conn.host.as_deref(), Some("https://example.com"));
    }

    #[test]
    fn json_form_reads_the_same_fields() {
        let conn =
            parse_from_json("x", r#"{"conn_type":"postgresql","extra":{"b":1,"a":"x"}}"#).unwrap();
        assert_eq!(conn.conn_type.as_deref(), Some("postgres"));
        assert_eq!(conn.extra.as_deref(), Some(r#"{"b": 1, "a": "x"}"#));
    }

    #[test]
    fn invalid_uri_forms_are_rejected() {
        assert!(parse_uri("x", "a://b://c://d").is_err());
        assert!(parse_uri("x", "http://host:notaport").is_err());
        assert!(parse_from_json("x", r#"{"unknown": 1}"#).is_err());
    }

    #[test]
    fn uri_extra_empty_string_matches_airflow_341() {
        let conn = parse_uri("x", "http://u:p@h/?__extra__=").unwrap();
        assert_eq!(conn.extra.as_deref(), Some(""));

        // 3.4.1 rejects non-object / invalid __extra__ values.
        assert!(parse_uri("x", "http://u:p@h/?__extra__=notjson").is_err());
        assert!(parse_uri("x", "http://u:p@h/?__extra__=1").is_err());
        assert!(parse_uri("x", "http://u:p@h/?__extra__=null").is_err());
        assert!(parse_uri("x", "http://u:p@h/?__extra__=[]").is_err());
        assert!(parse_uri("x", "http://u:p@h/?__extra__=%22hello%22").is_err());
    }
}
