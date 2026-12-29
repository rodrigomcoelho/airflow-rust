//! `params.deep_merge(conf).validate()`: every run creation checks its `conf` against the
//! `params` of the serialized Dag (`serialization/definitions/dag.py:create_dagrun`,
//! `serialization/definitions/param.py`).

use serde_json::{Map, Value};

use crate::hitl_params::validate_instance;

/// `params` is the `params` member of the serialized `dag` object; `Null` when the Dag has none.
/// Keys of `conf` that no param declares are always accepted.
pub fn validate_conf(params: &Value, conf: Option<&Value>) -> Result<(), String> {
    let pairs: Vec<(&str, &Value)> = match params {
        Value::Array(items) => items
            .iter()
            .filter_map(|item| Some((item.get(0)?.as_str()?, item.get(1)?)))
            .collect(),
        // Params serialized by 2.9.2 or earlier.
        Value::Object(map) => map.iter().map(|(k, v)| (k.as_str(), v)).collect(),
        _ => Vec::new(),
    };
    let empty = Value::Object(Map::new());
    for (name, param) in pairs {
        let (default, schema) = if param.get("__class").is_some() {
            (
                param
                    .get("default")
                    .filter(|value| value["__type"] != "arg_not_set")
                    .map(decode),
                param.get("schema").map(decode),
            )
        } else {
            (Some(decode(param)), None)
        };
        let fail = |error: &str| format!("Invalid input for param {name}: {error}");
        let value = conf
            .and_then(|conf| conf.get(name))
            .or(default.as_ref())
            .ok_or_else(|| fail("No value passed"))?;
        let schema = schema.filter(Value::is_object);
        validate_instance(value, schema.as_ref().unwrap_or(&empty)).map_err(|err| fail(&err))?;
    }
    Ok(())
}

/// Strip the `{"__type": ..., "__var": ...}` envelopes of the serialized form.
fn decode(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(decode).collect()),
        Value::Object(map) => match (map.get("__type").and_then(Value::as_str), map.get("__var")) {
            (Some("dict"), Some(Value::Object(entries))) => Value::Object(
                entries
                    .iter()
                    .map(|(key, item)| (key.clone(), decode(item)))
                    .collect(),
            ),
            (Some("list" | "tuple" | "set"), Some(Value::Array(items))) => {
                Value::Array(items.iter().map(decode).collect())
            }
            (Some("int" | "float" | "bool" | "str" | "string"), Some(var)) => var.clone(),
            _ => value.clone(),
        },
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// The stored form of `params={"n": Param(type="integer"), "size": Param(3, minimum=1),
    /// "tag": "a"}` (`BaseSerialization._serialize_params_dict`).
    fn params() -> Value {
        let param = |default: Value, schema: Value| {
            json!({
                "__class": "airflow.sdk.definitions.param.Param",
                "default": default,
                "description": null,
                "schema": {"__type": "dict", "__var": schema},
                "source": null,
            })
        };
        json!([
            [
                "n",
                param(
                    json!({"__type": "arg_not_set", "__var": null}),
                    json!({"type": "integer"})
                )
            ],
            [
                "size",
                param(json!(3), json!({"type": "integer", "minimum": 1}))
            ],
            ["tag", param(json!("a"), json!({}))],
        ])
    }

    fn check(conf: Value) -> Result<(), String> {
        validate_conf(&params(), Some(&conf))
    }

    #[test]
    fn a_required_param_must_be_passed() {
        let missing = Err("Invalid input for param n: No value passed".to_string());
        assert_eq!(validate_conf(&params(), None), missing);
        assert_eq!(check(json!({"size": 2})), missing);
        assert_eq!(check(json!({"n": 1, "undeclared": [1]})), Ok(()));
    }

    #[test]
    fn a_wrong_value_is_refused_with_the_jsonschema_text() {
        assert_eq!(
            check(json!({"n": "abc"})).unwrap_err(),
            "Invalid input for param n: 'abc' is not of type 'integer'\n\n\
             Failed validating 'type' in schema:\n    {'type': 'integer'}\n\n\
             On instance:\n    'abc'"
        );
        assert_eq!(
            check(json!({"n": 1, "size": 0})).unwrap_err(),
            "Invalid input for param size: 0 is less than the minimum of 1\n\n\
             Failed validating 'minimum' in schema:\n    {'type': 'integer', 'minimum': 1}\n\n\
             On instance:\n    0"
        );
        // An explicit null is a value, not an absent one.
        assert!(
            check(json!({"n": null}))
                .unwrap_err()
                .contains("None is not of type")
        );
    }

    #[test]
    fn a_dag_without_params_accepts_any_conf() {
        assert_eq!(validate_conf(&Value::Null, Some(&json!({"a": 1}))), Ok(()));
        assert_eq!(validate_conf(&json!([]), None), Ok(()));
    }
}
