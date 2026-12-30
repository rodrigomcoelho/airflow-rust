//! `SerializedDagModel.hash` (`models/serialized_dag.py:376-410`): the canonical form is the
//! document with every dict key sorted, task lists sorted by `task_id`, string lists sorted, and
//! `dag.fileloc`/`dag.bundle_name` removed; the digest is the md5 of Python's `json.dumps(...,
//! sort_keys=True)` bytes.
//!
//! Sorting the string lists is what makes the hash stable for operators whose `template_fields` is
//! built from a set (`providers/standard/.../operators/python.py:1225`), which varies per process.

use md5::{Digest, Md5};
use serde_json::{Map, Value};

/// The canonical JSON text `json.dumps(sort_keys=True)` writes for the sorted document.
pub fn hash(data: &Value) -> String {
    let mut document = sorted(data);
    if let Some(Value::Object(dag)) = document.get_mut("dag") {
        // `shift_remove`, not `remove`: IndexMap's `remove` is a swap-remove, which would move the
        // last key into the hole and change the canonical order (`dict.pop` keeps it).
        dag.shift_remove("fileloc");
        dag.shift_remove("bundle_name");
    }
    let digest = Md5::digest(python_json(&document).as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `_sort_serialized_dag_dict`: dictionaries by key, task lists by `__var.task_id`, string lists
/// alphabetically, everything else element by element.
pub fn sorted(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = Map::new();
            for key in keys {
                out.insert(key.clone(), sorted(&map[key]));
            }
            Value::Object(out)
        }
        Value::Array(items) => {
            let mut mapped: Vec<Value> = items.iter().map(sorted).collect();
            if items.iter().all(Value::is_object) {
                if items.iter().all(|item| {
                    item.get("__var")
                        .and_then(|var| var.get("task_id"))
                        .is_some()
                }) {
                    mapped.sort_by(|a, b| task_id(a).cmp(task_id(b)));
                }
                return Value::Array(mapped);
            }
            if items.iter().all(Value::is_string) {
                mapped.sort_by(|a, b| a.as_str().unwrap_or("").cmp(b.as_str().unwrap_or("")));
            }
            Value::Array(mapped)
        }
        other => other.clone(),
    }
}

fn task_id(item: &Value) -> &str {
    item.get("__var")
        .and_then(|var| var.get("task_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
}

/// `json.dumps` as Python writes it: `", "`/`": "` separators and `ensure_ascii=True`.
pub fn python_json(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(inner) => inner.to_string(),
        // shortcut: serde_json renders a float whose exponent Python pads (`1e20` vs `1e+20`).
        // Upgrade if a DAG ever serializes such a value.
        Value::Number(inner) => inner.to_string(),
        Value::String(inner) => python_string(inner),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(python_json).collect();
            format!("[{}]", parts.join(", "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(key, sub)| format!("{}: {}", python_string(key), python_json(sub)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
    }
}

fn python_string(text: &str) -> String {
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
            // `ensure_ascii` escapes everything outside ` `..`~`, DEL included.
            c if (c as u32) < 0x20 || (c as u32) >= 0x7f => unicode_escape(&mut out, c),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn unicode_escape(out: &mut String, c: char) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn del_is_escaped_like_ensure_ascii() {
        assert_eq!(python_string("~\u{7f}"), "\"~\\u007f\"");
    }

    #[test]
    fn removing_keys_keeps_the_sorted_order() {
        let value = json!({"dag": {"b": 1, "bundle_name": "x", "a": 2, "fileloc": "f", "c": 3}});
        let mut document = sorted(&value);
        if let Some(Value::Object(dag)) = document.get_mut("dag") {
            dag.shift_remove("fileloc");
            dag.shift_remove("bundle_name");
        }
        assert_eq!(
            python_json(&document),
            r#"{"dag": {"a": 2, "b": 1, "c": 3}}"#
        );
    }

    #[test]
    fn sorts_dict_keys_and_string_lists() {
        let value = json!({"b": ["z", "a"], "a": {"d": 1, "c": 2}});
        assert_eq!(
            python_json(&sorted(&value)),
            r#"{"a": {"c": 2, "d": 1}, "b": ["a", "z"]}"#
        );
    }

    #[test]
    fn sorts_tasks_by_task_id() {
        let value = json!([{"__var": {"task_id": "b"}}, {"__var": {"task_id": "a"}}]);
        let sorted = sorted(&value);
        assert_eq!(sorted[0]["__var"]["task_id"], "a");
        assert_eq!(sorted[1]["__var"]["task_id"], "b");
    }

    #[test]
    fn escapes_like_python() {
        assert_eq!(python_string("a\u{1}b\n"), "\"a\\u0001b\\n\"");
        assert_eq!(python_string("é"), "\"\\u00e9\"");
        assert_eq!(python_string("😀"), "\"\\ud83d\\ude00\"");
    }
}
