//! `airflow.serialization.stringify` (`airflow-core/src/airflow/serialization/stringify.py`).
//!
//! Renders stored XCom values without importing any class. The input and output are
//! `serde_json::Value`s, so Python's `None`, `bool`, `int`, `float`, `str`, `list` and `dict`
//! operations are reproduced here: malformed serialized envelopes raise an error (a 500 in the
//! API), and `str()`/`repr()` follow Python's spelling (quotes, escapes, float formatting).

use serde_json::{Map, Number, Value};
use unicode_general_category::{GeneralCategory, get_general_category};

const CLASSNAME: &str = "__classname__";
const VERSION: &str = "__version__";
const DATA: &str = "__data__";
const OLD_TYPE: &str = "__type";
const OLD_DATA: &str = "__var";
const OLD_DICT: &str = "dict";
const FIELD_RENDERED_MODULE: &str = "airflow.sdk.definitions.asset.";
const DAGBAG_PREFIX: &str = "unusual_prefix_";

/// `stringify(o)`: a serialized Airflow value rendered without importing classes.
pub fn stringify(o: &Value) -> Result<Value, String> {
    match o {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(o.clone()),
        Value::Array(items) => items
            .iter()
            .map(stringify)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Value::Object(_) => stringify_object(o),
    }
}

fn stringify_object(o: &Value) -> Result<Value, String> {
    let converted = convert(o);
    let Value::Object(map) = &converted else {
        return Err(format!("cannot decode {}", python_repr(o)));
    };
    if !map.contains_key(CLASSNAME) || !map.contains_key(VERSION) {
        let mut out = Map::new();
        for (key, value) in map {
            out.insert(key.clone(), stringify(value)?);
        }
        return Ok(Value::Object(out));
    }

    let classname_value = map.get(CLASSNAME).expect("checked above");
    let version_value = map.get(VERSION).expect("checked above");
    let Value::String(classname) = classname_value else {
        return Err(format!("cannot decode {}", python_repr(&converted)));
    };
    if !is_python_int(version_value) {
        return Err(format!("cannot decode {}", python_repr(&converted)));
    }
    if classname.is_empty() {
        return Err("classname cannot be empty".to_string());
    }
    let value = map.get(DATA).unwrap_or(&Value::Null);
    if classname.starts_with("airflow.") {
        return render_airflow_object(classname, value).map(Value::String);
    }
    if let Some(rendered) = stringify_builtin_collection(classname, value)? {
        return Ok(Value::String(rendered));
    }
    render_generic(classname, &python_str(version_value), value).map(Value::String)
}

fn is_float_number(value: &Value) -> bool {
    match value {
        Value::Number(number) => number.as_i64().is_none() && number.as_u64().is_none(),
        _ => false,
    }
}

/// Python's `isinstance(value, int)`: integers and booleans (an `int` subclass), not floats.
fn is_python_int(value: &Value) -> bool {
    match value {
        Value::Bool(_) => true,
        Value::Number(_) => !is_float_number(value),
        _ => false,
    }
}

/// `_convert(old)` for a dict; returns the value unchanged when it is not old-style.
fn convert(value: &Value) -> Value {
    let Value::Object(map) = value else {
        return value.clone();
    };
    let (Some(old_type), Some(old_data)) = (map.get(OLD_TYPE), map.get(OLD_DATA)) else {
        return value.clone();
    };
    if old_type.as_str() == Some(OLD_DICT) {
        return old_data.clone();
    }
    let mut out = Map::new();
    out.insert(CLASSNAME.to_string(), old_type.clone());
    out.insert(VERSION.to_string(), Value::Number(Number::from(0)));
    out.insert(DATA.to_string(), old_data.clone());
    Value::Object(out)
}

/// `_stringify_builtin_collection`: top-level serialized tuple/set/frozenset.
fn stringify_builtin_collection(classname: &str, value: &Value) -> Result<Option<String>, String> {
    if !matches!(
        classname,
        "builtins.tuple" | "builtins.set" | "builtins.frozenset"
    ) {
        return Ok(None);
    }
    let Value::Array(items) = value else {
        return Ok(None);
    };
    let rendered = items
        .iter()
        .map(|item| stringify(item).map(|value| python_str(&value)))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(format!("({})", rendered.join(","))))
}

fn render_generic(classname: &str, version: &str, value: &Value) -> Result<String, String> {
    let display = strip_dagbag_prefix(classname);
    let mut out = format!("{display}@version={version}(");
    match value {
        Value::Null => {}
        Value::Bool(_) | Value::Number(_) | Value::String(_) => out.push_str(&python_str(value)),
        Value::Array(items) => {
            let rendered = items
                .iter()
                .map(|item| stringify(item).map(|value| python_str(&value)))
                .collect::<Result<Vec<_>, _>>()?;
            out.push_str(&rendered.join(","));
        }
        Value::Object(map) => {
            let mut parts = Vec::with_capacity(map.len());
            for (key, item) in map {
                let rendered = stringify(item)?;
                if let Value::String(text) = item {
                    parts.push(format!("{key}={}", python_string_repr(text)));
                } else {
                    parts.push(format!("{key}={}", python_str(&rendered)));
                }
            }
            out.push_str(&parts.join(", "));
        }
    }
    out.push(')');
    Ok(out)
}

/// Python's `re.sub(r"unusual_prefix_[a-f0-9]{40}_", "", classname)`.
fn strip_dagbag_prefix(name: &str) -> String {
    let bytes = name.as_bytes();
    let mut out = String::with_capacity(name.len());
    let mut index = 0;
    while index < bytes.len() {
        let rest = &name[index..];
        if rest.starts_with(DAGBAG_PREFIX) {
            let hash_start = index + DAGBAG_PREFIX.len();
            let hash_end = hash_start + 40;
            if bytes.len() > hash_end
                && bytes[hash_start..hash_end]
                    .iter()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
                && bytes[hash_end] == b'_'
            {
                index = hash_end + 1;
                continue;
            }
        }
        let ch = rest.chars().next().expect("index on a char boundary");
        out.push(ch);
        index += ch.len_utf8();
    }
    out
}

/// `_stringify_airflow_object`.
fn render_airflow_object(classname: &str, value: &Value) -> Result<String, String> {
    let short_name = classname.rsplit('.').next().unwrap_or(classname);
    if !classname.starts_with(FIELD_RENDERED_MODULE) {
        let locator = match value {
            Value::Object(map) => ["path", "uri"]
                .into_iter()
                .find_map(|key| map.get(key).and_then(Value::as_str)),
            _ => None,
        };
        return Ok(match locator {
            Some(locator) => format!("{short_name}({})", python_string_repr(locator)),
            None => format!("{short_name}(...)"),
        });
    }
    let args = match value {
        Value::Null => String::new(),
        Value::Object(map) => {
            let mut parts = Vec::with_capacity(map.len());
            for (key, item) in map {
                parts.push(format!("{key}={}", render_field(item)?));
            }
            parts.join(", ")
        }
        Value::Array(items) => {
            let mut parts = Vec::with_capacity(items.len());
            for item in items {
                parts.push(render_field(item)?);
            }
            parts.join(", ")
        }
        other => render_field(other)?,
    };
    Ok(format!("{short_name}({args})"))
}

/// `_render_field`: the repr-like rendering of an Airflow object field.
fn render_field(value: &Value) -> Result<String, String> {
    match value {
        Value::String(text) => Ok(python_string_repr(text)),
        Value::Array(items) => {
            let parts = items
                .iter()
                .map(render_field)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format!("[{}]", parts.join(", ")))
        }
        Value::Object(_) => {
            let converted = convert(value);
            let Value::Object(map) = &converted else {
                return Err(format!("cannot render field {}", python_repr(value)));
            };
            if map.contains_key(CLASSNAME) && map.contains_key(VERSION) {
                if let Some(rendered) = render_builtin_collection_field(map)? {
                    return Ok(rendered);
                }
                let rendered = stringify(&converted)?;
                return Ok(python_str(&rendered));
            }
            let mut parts = Vec::with_capacity(map.len());
            for (key, item) in map {
                parts.push(format!(
                    "{}: {}",
                    python_string_repr(key),
                    render_field(item)?
                ));
            }
            Ok(format!("{{{}}}", parts.join(", ")))
        }
        other => {
            let rendered = stringify(other)?;
            Ok(python_str(&rendered))
        }
    }
}

/// `_render_builtin_collection_field`: repr-style tuple/set/frozenset inside a rendered field.
fn render_builtin_collection_field(map: &Map<String, Value>) -> Result<Option<String>, String> {
    let Some(Value::String(classname)) = map.get(CLASSNAME) else {
        return Ok(None);
    };
    if !matches!(
        classname.as_str(),
        "builtins.tuple" | "builtins.set" | "builtins.frozenset"
    ) {
        return Ok(None);
    }
    let Some(Value::Array(items)) = map.get(DATA) else {
        return Ok(None);
    };
    let rendered = items
        .iter()
        .map(render_field)
        .collect::<Result<Vec<_>, _>>()?;
    let joined = rendered.join(", ");
    let out = match classname.as_str() {
        "builtins.tuple" if items.len() == 1 => format!("({joined},)"),
        "builtins.tuple" => format!("({joined})"),
        "builtins.set" if items.is_empty() => "set()".to_string(),
        "builtins.set" => format!("{{{joined}}}"),
        "builtins.frozenset" if items.is_empty() => "frozenset()".to_string(),
        _ => format!("frozenset({{{joined}}})"),
    };
    Ok(Some(out))
}

/// Python `str(value)` for a JSON value.
pub fn python_str(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        _ => python_inner_repr(value),
    }
}

/// Python `repr(value)` for a JSON value.
pub fn python_repr(value: &Value) -> String {
    match value {
        Value::String(text) => python_string_repr(text),
        _ => python_inner_repr(value),
    }
}

fn python_inner_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Number(number) => python_number_repr(number),
        Value::String(text) => python_string_repr(text),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(python_repr).collect();
            format!("[{}]", parts.join(", "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(key, value)| format!("{}: {}", python_string_repr(key), python_repr(value)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
    }
}

fn python_number_repr(number: &Number) -> String {
    if let Some(value) = number.as_i64() {
        return value.to_string();
    }
    if let Some(value) = number.as_u64() {
        return value.to_string();
    }
    match number.as_f64() {
        Some(value) => python_float_repr(value),
        None => number.to_string(),
    }
}

/// Python `repr(float)` / `str(float)`: shortest round-trip digits (via serde_json's Ryu
/// spelling), scientific outside `1e-4 ..= 1e15`, and the `e+NN` / `e-NN` exponent.
pub fn python_float_repr(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-inf".to_string()
        } else {
            "inf".to_string()
        };
    }
    let rendered = Number::from_f64(value)
        .expect("finite float is a JSON number")
        .to_string();
    let (negative, unsigned) = match rendered.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, rendered.as_str()),
    };
    if value == 0.0 {
        return if negative { "-0.0" } else { "0.0" }.to_string();
    }
    let (mantissa, scale) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (
            mantissa,
            exponent.parse::<i32>().expect("Ryu exponent is an integer"),
        ),
        None => (unsigned, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let combined = format!("{int_part}{frac_part}");
    let leading_zeros = combined.bytes().take_while(|byte| *byte == b'0').count();
    let digits = combined[leading_zeros..].trim_end_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    let exponent = int_part.len() as i32 + scale - leading_zeros as i32 - 1;
    let decimal_position = exponent + 1;
    let sign = if negative { "-" } else { "" };
    if decimal_position <= -4 || decimal_position > 16 {
        let first = &digits[..1];
        let rest = &digits[1..];
        let mantissa = if rest.is_empty() {
            first.to_string()
        } else {
            format!("{first}.{rest}")
        };
        let axis = if exponent < 0 { '-' } else { '+' };
        return format!("{sign}{mantissa}e{axis}{:02}", exponent.abs());
    }
    if decimal_position <= 0 {
        return format!(
            "{sign}0.{}{digits}",
            "0".repeat((-decimal_position) as usize)
        );
    }
    let position = decimal_position as usize;
    if position >= digits.len() {
        return format!("{sign}{digits}{}.0", "0".repeat(position - digits.len()));
    }
    format!("{sign}{}.{}", &digits[..position], &digits[position..])
}

/// Python `str.isprintable()`: every Unicode category except `C*` and `Z*` is printable, with
/// ASCII space the one printable separator.
fn is_python_printable(ch: char) -> bool {
    if ch == ' ' {
        return true;
    }
    !matches!(
        get_general_category(ch),
        GeneralCategory::Control
            | GeneralCategory::Format
            | GeneralCategory::Surrogate
            | GeneralCategory::PrivateUse
            | GeneralCategory::Unassigned
            | GeneralCategory::SpaceSeparator
            | GeneralCategory::LineSeparator
            | GeneralCategory::ParagraphSeparator
    )
}

/// Python `repr(str)`: the quote choice and non-printable escapes.
pub fn python_string_repr(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(text.len() + 2);
    out.push(quote);
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            ch if ch == quote => {
                out.push('\\');
                out.push(ch);
            }
            ch if is_python_printable(ch) => out.push(ch),
            ch => {
                let code = ch as u32;
                if code <= 0xff {
                    out.push_str(&format!("\\x{code:02x}"));
                } else if code <= 0xffff {
                    out.push_str(&format!("\\u{code:04x}"));
                } else {
                    out.push_str(&format!("\\U{code:08x}"));
                }
            }
        }
    }
    out.push(quote);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn primitives_and_plain_collections_pass_through() {
        for value in [
            json!(42),
            json!("hello"),
            json!(true),
            json!(false),
            json!(2.5),
            Value::Null,
        ] {
            assert_eq!(stringify(&value).unwrap(), value);
        }
        assert_eq!(stringify(&json!([1, 2, 3])).unwrap(), json!([1, 2, 3]));
        assert_eq!(
            stringify(&json!({"key": "value", "num": 42})).unwrap(),
            json!({"key": "value", "num": 42})
        );
        assert_eq!(stringify(&json!([])).unwrap(), json!([]));
        assert_eq!(stringify(&json!({})).unwrap(), json!({}));
        assert_eq!(
            stringify(&json!({"key": null})).unwrap(),
            json!({"key": null})
        );
        assert_eq!(
            stringify(&json!([null, 1, null])).unwrap(),
            json!([null, 1, null])
        );
        assert_eq!(
            stringify(&json!([[1, 2], [3, 4]])).unwrap(),
            json!([[1, 2], [3, 4]])
        );
        assert_eq!(
            stringify(&json!({"outer": {"inner": "value", "num": 42}})).unwrap(),
            json!({"outer": {"inner": "value", "num": 42}})
        );
    }

    #[test]
    fn serialized_builtin_collections_and_old_style() {
        let tuple = json!({CLASSNAME: "builtins.tuple", VERSION: 1, DATA: [1, 2, 3]});
        assert_eq!(stringify(&tuple).unwrap(), json!("(1,2,3)"));
        assert_eq!(stringify(&tuple).unwrap(), stringify(&tuple).unwrap());
        assert_eq!(
            stringify(&json!({CLASSNAME: "builtins.set", VERSION: 1, DATA: [1, 2, 3]})).unwrap(),
            json!("(1,2,3)")
        );
        assert_eq!(
            stringify(&json!({CLASSNAME: "builtins.frozenset", VERSION: 1, DATA: [1, 2, 3]}))
                .unwrap(),
            json!("(1,2,3)")
        );
        assert_eq!(
            stringify(&json!({CLASSNAME: "builtins.set", VERSION: 1, DATA: []})).unwrap(),
            json!("()")
        );
        assert_eq!(
            stringify(&json!({"__type": "builtins.tuple", "__var": [1, 2, 3]})).unwrap(),
            json!("(1,2,3)")
        );
        assert_eq!(
            stringify(&json!({"__type": "dict", "__var": {"key": "value"}})).unwrap(),
            json!({"key": "value"})
        );
        assert_eq!(
            stringify(&json!([{CLASSNAME: "builtins.tuple", VERSION: 1, DATA: [1, 2]}])).unwrap(),
            json!(["(1,2)"])
        );
        assert_eq!(
            stringify(&json!({"key": {CLASSNAME: "builtins.tuple", VERSION: 1, DATA: [1, 2]}}))
                .unwrap(),
            json!({"key": "(1,2)"})
        );
        assert_eq!(
            stringify(&json!({"key1": {CLASSNAME: "builtins.tuple", VERSION: 1, DATA: [1, 2]}, "key2": "value"}))
                .unwrap(),
            json!({"key1": "(1,2)", "key2": "value"})
        );
    }

    #[test]
    fn generic_classes_render_display_name_version_and_fields() {
        assert_eq!(
            stringify(&json!({CLASSNAME: "dummy", VERSION: 1, DATA: 123})).unwrap(),
            json!("dummy@version=1(123)")
        );
        assert_eq!(
            stringify(&json!({CLASSNAME: "dummy", VERSION: 1, DATA: [1]})).unwrap(),
            json!("dummy@version=1(1)")
        );
        assert_eq!(
            stringify(&json!({CLASSNAME: "dummy", VERSION: 1, DATA: "x"})).unwrap(),
            json!("dummy@version=1(x)")
        );
        assert_eq!(
            stringify(&json!({CLASSNAME: "dummy", VERSION: 1, DATA: true})).unwrap(),
            json!("dummy@version=1(True)")
        );
        assert_eq!(
            stringify(&json!({CLASSNAME: "dummy", VERSION: 1, DATA: 3.0})).unwrap(),
            json!("dummy@version=1(3.0)")
        );
        assert_eq!(
            stringify(&json!({CLASSNAME: "dummy", VERSION: 1})).unwrap(),
            json!("dummy@version=1()")
        );
        assert_eq!(
            stringify(&json!({
                CLASSNAME: "deltalake.table.DeltaTable",
                VERSION: 1,
                DATA: {"table_uri": "s3://bucket/path", "version": 0}
            }))
            .unwrap(),
            json!("deltalake.table.DeltaTable@version=1(table_uri='s3://bucket/path', version=0)")
        );
        assert_eq!(
            stringify(&json!({
                CLASSNAME: "mymod.MyClass",
                VERSION: 1,
                DATA: {"name": "alice", "age": 30, "active": true}
            }))
            .unwrap(),
            json!("mymod.MyClass@version=1(name='alice', age=30, active=True)")
        );
        assert_eq!(
            stringify(&json!({
                CLASSNAME: "test.Outer",
                VERSION: 1,
                DATA: {"inner": {CLASSNAME: "builtins.tuple", VERSION: 1, DATA: [1, 2, 3]}}
            }))
            .unwrap(),
            json!("test.Outer@version=1(inner=(1,2,3))")
        );
        assert_eq!(
            stringify(&json!({
                CLASSNAME: "builtins.list",
                VERSION: 3,
                DATA: [1, 2]
            }))
            .unwrap(),
            json!("builtins.list@version=3(1,2)")
        );
    }

    #[test]
    fn dagbag_prefix_is_stripped_only_from_the_display_name() {
        let name = format!("{DAGBAG_PREFIX}{}_my_dag.MyModel", "a".repeat(40));
        let value = json!({CLASSNAME: name, VERSION: 1, DATA: {"field": "value"}});
        assert_eq!(
            stringify(&value).unwrap(),
            json!("my_dag.MyModel@version=1(field='value')")
        );
        assert_eq!(
            strip_dagbag_prefix("unusual_prefix_ABCDEF0000000000000000000000000000000000_x"),
            "unusual_prefix_ABCDEF0000000000000000000000000000000000_x"
        );
    }

    #[test]
    fn airflow_objects_render_repr_style_fields_without_importing() {
        let asset = |data: Value| json!({CLASSNAME: "airflow.sdk.definitions.asset.AssetAlias", VERSION: 0, DATA: data});
        assert_eq!(
            stringify(&asset(json!({"name": "x", "group": "asset"}))).unwrap(),
            json!("AssetAlias(name='x', group='asset')")
        );
        assert_eq!(
            stringify(&json!({
                CLASSNAME: "airflow.sdk.definitions.asset.AssetAlias",
                VERSION: 0,
                DATA: {
                    "name": "x",
                    "group": {
                        CLASSNAME: "deltalake.table.DeltaTable",
                        VERSION: 1,
                        DATA: {"table_uri": "s3://bucket/table", "version": 0}
                    }
                }
            }))
            .unwrap(),
            json!(
                "AssetAlias(name='x', group=deltalake.table.DeltaTable@version=1(table_uri='s3://bucket/table', version=0))"
            )
        );
        let thing = |data: Value| json!({CLASSNAME: "airflow.sdk.definitions.asset.Thing", VERSION: 0, DATA: data});
        assert_eq!(stringify(&thing(Value::Null)).unwrap(), json!("Thing()"));
        assert_eq!(stringify(&thing(json!("x"))).unwrap(), json!("Thing('x')"));
        assert_eq!(stringify(&thing(json!(3))).unwrap(), json!("Thing(3)"));
        assert_eq!(
            stringify(&thing(json!([1, "a", {"k": "v"}]))).unwrap(),
            json!("Thing(1, 'a', {'k': 'v'})")
        );
        assert_eq!(
            stringify(&thing(
                json!({"inner": {"__type": "dict", "__var": {"k": null}}})
            ))
            .unwrap(),
            json!("Thing(inner={'k': None})")
        );
    }

    #[test]
    fn asset_field_collections_render_like_repr() {
        let thing = |field: Value| {
            json!({
                CLASSNAME: "airflow.sdk.definitions.asset.Thing",
                VERSION: 0,
                DATA: {"f": field}
            })
        };
        let tuple = |items: Value| json!({CLASSNAME: "builtins.tuple", VERSION: 1, DATA: items});
        let set = |items: Value| json!({CLASSNAME: "builtins.set", VERSION: 1, DATA: items});
        let frozen =
            |items: Value| json!({CLASSNAME: "builtins.frozenset", VERSION: 1, DATA: items});
        assert_eq!(
            stringify(&thing(tuple(json!(["a", "b"])))).unwrap(),
            json!("Thing(f=('a', 'b'))")
        );
        assert_eq!(
            stringify(&thing(tuple(json!(["a"])))).unwrap(),
            json!("Thing(f=('a',))")
        );
        assert_eq!(
            stringify(&thing(tuple(json!([])))).unwrap(),
            json!("Thing(f=())")
        );
        assert_eq!(
            stringify(&thing(tuple(json!([
                1,
                tuple(json!(["x", tuple(json!([2]))]))
            ]))))
            .unwrap(),
            json!("Thing(f=(1, ('x', (2,))))")
        );
        assert_eq!(
            stringify(&thing(set(json!(["a"])))).unwrap(),
            json!("Thing(f={'a'})")
        );
        assert_eq!(
            stringify(&thing(set(json!([])))).unwrap(),
            json!("Thing(f=set())")
        );
        assert_eq!(
            stringify(&thing(frozen(json!(["a"])))).unwrap(),
            json!("Thing(f=frozenset({'a'}))")
        );
        assert_eq!(
            stringify(&thing(frozen(json!([])))).unwrap(),
            json!("Thing(f=frozenset())")
        );
        assert_eq!(
            stringify(&thing(
                json!([tuple(json!(["a"])), {"k": tuple(json!(["v", 1]))}])
            ))
            .unwrap(),
            json!("Thing(f=[('a',), {'k': ('v', 1)}])")
        );
    }

    #[test]
    fn other_airflow_classes_use_their_locator() {
        let path = |data: Value| json!({CLASSNAME: "airflow.sdk.io.path.ObjectStoragePath", VERSION: 1, DATA: data});
        assert_eq!(
            stringify(&path(json!({"path": "s3://conn@bucket/key", "conn_id": "conn", "kwargs": {"key": "k", "token": "t"}}))).unwrap(),
            json!("ObjectStoragePath('s3://conn@bucket/key')")
        );
        assert_eq!(
            stringify(&path(json!({"uri": "s3://b", "options": {"token": "t"}}))).unwrap(),
            json!("ObjectStoragePath('s3://b')")
        );
        assert_eq!(
            stringify(&path(json!({"conn_id": "conn", "kwargs": {"anon": false}}))).unwrap(),
            json!("ObjectStoragePath(...)")
        );
        assert_eq!(
            stringify(&path(json!("s3://b"))).unwrap(),
            json!("ObjectStoragePath(...)")
        );
    }

    #[test]
    fn malformed_envelopes_are_errors() {
        let empty = json!({CLASSNAME: "", VERSION: 1, DATA: {}});
        assert_eq!(stringify(&empty).unwrap_err(), "classname cannot be empty");
        for malformed in [
            json!({CLASSNAME: 3, VERSION: 1, DATA: {}}),
            json!({CLASSNAME: "x", VERSION: "1", DATA: {}}),
            json!({CLASSNAME: "x", VERSION: 1.0, DATA: {}}),
            json!({CLASSNAME: null, VERSION: 1, DATA: {}}),
        ] {
            assert!(
                stringify(&malformed)
                    .unwrap_err()
                    .starts_with("cannot decode "),
                "{malformed}"
            );
        }
        // Missing both keys is a plain dict, not an error.
        assert_eq!(
            stringify(&json!({CLASSNAME: "x", DATA: {}})).unwrap(),
            json!({CLASSNAME: "x", DATA: {}})
        );
        assert_eq!(
            stringify(&json!({"__type": "dict"})).unwrap(),
            json!({"__type": "dict"})
        );
    }

    #[test]
    fn python_repr_and_str_match_python() {
        assert_eq!(python_repr(&Value::Null), "None");
        assert_eq!(python_repr(&json!(true)), "True");
        assert_eq!(python_repr(&json!(42)), "42");
        assert_eq!(python_repr(&json!([1, "two", 3.0])), "[1, 'two', 3.0]");
        assert_eq!(
            python_repr(&json!({"a": [1, 2], "b": null})),
            "{'a': [1, 2], 'b': None}"
        );
        assert_eq!(python_str(&json!("hello")), "hello");
        assert_eq!(python_str(&json!({"a": [1, 2]})), "{'a': [1, 2]}");
        assert_eq!(
            python_str(&json!([1, "x", null, true])),
            "[1, 'x', None, True]"
        );
        for (value, expected) in [
            (1.0, "1.0"),
            (1.5, "1.5"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1e20, "1e+20"),
            (0.0001, "0.0001"),
            (1e-5, "1e-05"),
            (-0.0, "-0.0"),
            (2.5, "2.5"),
            (f64::from_bits(0xc3093b6e37e9d2e2), "-887777373534812.2"),
            (1.2345678901234567e20, "1.2345678901234567e+20"),
        ] {
            assert_eq!(python_float_repr(value), expected, "{value}");
        }
        assert_eq!(python_string_repr("x"), "'x'");
        assert_eq!(python_string_repr("a'b"), "\"a'b\"");
        assert_eq!(python_string_repr("a\"b"), "'a\"b'");
        assert_eq!(python_string_repr("a'b\"c"), "'a\\'b\"c'");
        assert_eq!(
            python_string_repr("a\\b\n\t\r\x00"),
            "'a\\\\b\\n\\t\\r\\x00'"
        );
        assert_eq!(python_string_repr("café"), "'café'");
        assert_eq!(python_string_repr("\u{a0}"), "'\\xa0'");
        assert_eq!(python_string_repr("\u{ad}"), "'\\xad'");
        assert_eq!(python_string_repr("\u{378}"), "'\\u0378'");
        assert_eq!(python_string_repr("\u{200b}"), "'\\u200b'");
        assert_eq!(python_string_repr("\u{e000}"), "'\\ue000'");
        assert_eq!(python_string_repr("\u{1d173}"), "'\\U0001d173'");
    }
}
