//! Request-body validation for the pool/variable/connection REST writes.
//!
//! Source: `core_api/datamodels/{pools,variables,connections,common}.py` and FastAPI's
//! pydantic error framing. Parsing lives here so the front-door route unit stays HTTP glue.

use airflow_conn::{
    BulkOnExistence, BulkOnNonExistence, ConnectionBulkBody, RestPoolEntity, RestVariableEntity,
};
use airflow_dags::api_error::ApiError;
use airflow_dags::bulk::{ActionKind, OnExistence, OnNonExistence};
use serde_json::{Map, Value, json};

pub fn parse_update_mask(query: &str) -> Option<Vec<String>> {
    let mut mask: Option<Vec<String>> = None;
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        if key == "update_mask" {
            mask.get_or_insert_with(Vec::new).push(value.into_owned());
        }
    }
    mask
}

fn missing_field(name: &str, map: &Map<String, Value>) -> Value {
    json!({
        "type": "missing",
        "loc": ["body", name],
        "msg": "Field required",
        "input": Value::Object(map.clone()),
    })
}

fn string_field(
    map: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<Option<String>> {
    match map.get(name) {
        None => None,
        Some(Value::Null) => Some(None),
        Some(Value::String(text)) => Some(Some(text.clone())),
        Some(value) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                name,
                "Input should be a valid string",
                value,
            ));
            None
        }
    }
}

fn parse_bool_value(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(flag) => Some(*flag),
        Value::Number(number) => match number.as_f64() {
            Some(0.0) => Some(false),
            Some(1.0) => Some(true),
            _ => None,
        },
        Value::String(text) => match text.to_lowercase().as_str() {
            "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
            "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn bool_value_error(name: &str, value: &Value) -> Value {
    match value {
        Value::Null | Value::Object(_) | Value::Array(_) => airflow_dags::api_error::field_error(
            "bool_type",
            name,
            "Input should be a valid boolean",
            value,
        ),
        _ => json!({
            "type": "bool_parsing",
            "loc": ["body", name],
            "msg": "Input should be a valid boolean, unable to interpret input",
            "input": value,
        }),
    }
}

fn bool_field(
    map: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<Option<bool>> {
    match map.get(name) {
        None => None,
        Some(Value::Null) => Some(None),
        Some(value) => match parse_bool_value(value) {
            Some(flag) => Some(Some(flag)),
            None => {
                errors.push(bool_value_error(name, value));
                None
            }
        },
    }
}

fn json_int(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|float| float.is_finite() && float.fract() == 0.0)
                .map(|float| float as i64)
        }),
        Value::String(text) => airflow_dags::api_error::normalize_int_text(text)?
            .parse::<i64>()
            .ok(),
        _ => None,
    }
}

fn int_value_error(name: &str, value: &Value) -> Value {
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
    airflow_dags::api_error::field_error(kind, name, message, value)
}

fn int_field(map: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> Option<Option<i64>> {
    match map.get(name) {
        None => None,
        Some(Value::Null) => Some(None),
        Some(value) => match json_int(value) {
            Some(number) => Some(Some(number)),
            None => {
                errors.push(int_value_error(name, value));
                None
            }
        },
    }
}

fn string_too_long_error(name: &str, text: &str, max_length: usize) -> Value {
    json!({
        "type": "string_too_long",
        "loc": ["body", name],
        "msg": format!("String should have at most {max_length} characters"),
        "input": text,
        "ctx": { "max_length": max_length },
    })
}

fn pattern_mismatch_error(name: &str, text: &str, pattern: &str) -> Value {
    json!({
        "type": "string_pattern_mismatch",
        "loc": ["body", name],
        "msg": format!("String should match pattern '{pattern}'"),
        "input": text,
        "ctx": { "pattern": pattern },
    })
}

fn greater_than_equal_error(name: &str, value: i64, bound: i64) -> Value {
    json!({
        "type": "greater_than_equal",
        "loc": ["body", name],
        "msg": format!("Input should be greater than or equal to {bound}"),
        "input": value,
        "ctx": { "ge": bound },
    })
}

fn extra_field(map: &Map<String, Value>, errors: &mut Vec<Value>) -> Option<Option<String>> {
    let value_error = |text: &str| -> Value {
        json!({
            "type": "value_error",
            "loc": ["body", "extra"],
            "msg": format!("Value error, {text}"),
            "input": map.get("extra").cloned().unwrap_or(Value::Null),
            "ctx": { "error": {} },
        })
    };
    match map.get("extra") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(Value::String(text)) if text.is_empty() => Some(Some("{}".to_string())),
        Some(Value::String(text)) => match serde_json::from_str::<Value>(text) {
            Ok(Value::Object(_)) => Some(Some(text.clone())),
            Ok(_) => {
                errors.push(value_error(
                    "The `extra` field must be a valid JSON object (e.g., {'key': 'value'})",
                ));
                None
            }
            Err(_) => {
                errors.push(value_error(
                    "The `extra` field must be a valid JSON object (e.g., {'key': 'value'}), but encountered non-JSON in `extra` field",
                ));
                None
            }
        },
        Some(value) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "extra",
                "Input should be a valid string",
                value,
            ));
            None
        }
    }
}

fn connection_id_error(map: &Map<String, Value>, errors: &mut Vec<Value>) -> Option<String> {
    match map.get("connection_id") {
        None => {
            errors.push(missing_field("connection_id", map));
            None
        }
        Some(Value::String(text)) => {
            if text.chars().count() > 200 {
                errors.push(string_too_long_error("connection_id", text, 200));
                return None;
            }
            let valid = !text.is_empty()
                && text.chars().all(|character| {
                    character.is_alphanumeric() || matches!(character, '_' | '.' | '-')
                });
            if !valid {
                errors.push(pattern_mismatch_error("connection_id", text, "^[\\w.-]+$"));
                return None;
            }
            Some(text.clone())
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "connection_id",
                "Input should be a valid string",
                other,
            ));
            None
        }
    }
}

fn team_name_error(
    errors: &mut Vec<Value>,
    map: &Map<String, Value>,
    team_name: &Option<Option<String>>,
) {
    if errors.is_empty()
        && !airflow_config::multi_team()
        && team_name.as_ref().is_some_and(|value| value.is_some())
    {
        errors.push(airflow_dags::api_error::model_error(
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator.",
            &Value::Object(map.clone()),
            false,
        ));
    }
}

// ---------------------------------------------------------------------------------------------
// Single-resource bodies
// ---------------------------------------------------------------------------------------------

#[derive(Debug)]
pub struct PoolPatchInput {
    pub pool: Option<Option<String>>,
    pub slots: Option<Option<i64>>,
    pub description: Option<Option<String>>,
    pub include_deferred: Option<Option<bool>>,
    pub team_name: Option<Option<String>>,
    pub update_mask: Option<Vec<String>>,
}

impl PoolPatchInput {
    pub fn present(&self) -> std::collections::HashSet<&'static str> {
        let mut present = std::collections::HashSet::new();
        if self.pool.is_some() {
            present.insert("pool");
        }
        if self.slots.is_some() {
            present.insert("slots");
        }
        if self.description.is_some() {
            present.insert("description");
        }
        if self.include_deferred.is_some() {
            present.insert("include_deferred");
        }
        if self.team_name.is_some() {
            present.insert("team_name");
        }
        present
    }
}

#[derive(Debug)]
pub struct VariableInput {
    pub key: String,
    pub value: String,
    pub description: Option<Option<String>>,
    pub team_name: Option<Option<String>>,
    pub update_mask: Option<Vec<String>>,
}

#[derive(Debug)]
pub struct ConnectionInput {
    pub connection_id: String,
    pub conn_type: String,
    pub description: Option<Option<String>>,
    pub host: Option<Option<String>>,
    pub login: Option<Option<String>>,
    pub password: Option<String>,
    pub schema: Option<Option<String>>,
    pub port: Option<Option<i32>>,
    pub extra: Option<Option<String>>,
    pub team_name: Option<Option<String>>,
    pub update_mask: Option<Vec<String>>,
}

impl ConnectionInput {
    pub fn present(&self) -> std::collections::HashSet<&'static str> {
        let mut present = std::collections::HashSet::new();
        present.insert("connection_id");
        present.insert("conn_type");
        if self.description.is_some() {
            present.insert("description");
        }
        if self.host.is_some() {
            present.insert("host");
        }
        if self.login.is_some() {
            present.insert("login");
        }
        if self.password.is_some() {
            present.insert("password");
        }
        if self.schema.is_some() {
            present.insert("schema");
        }
        if self.port.is_some() {
            present.insert("port");
        }
        if self.extra.is_some() {
            present.insert("extra");
        }
        if self.team_name.is_some() {
            present.insert("team_name");
        }
        present
    }
}

#[derive(Debug)]
pub enum TeamBody {
    PoolPost {
        name: String,
        slots: i64,
        description: Option<String>,
        include_deferred: bool,
        team_name: Option<String>,
    },
    PoolPatch(PoolPatchInput),
    VariablePost {
        key: String,
        value: String,
        description: Option<String>,
        team_name: Option<String>,
    },
    VariablePatch(VariableInput),
    ConnectionPost(ConnectionInput),
    ConnectionPatch(ConnectionInput),
}

pub fn parse_pool_post(map: &Map<String, Value>) -> Result<TeamBody, ApiError> {
    let mut errors = Vec::new();
    let name = match map.get("name") {
        None => {
            errors.push(missing_field("name", map));
            None
        }
        Some(Value::String(text)) => {
            if text.chars().count() > 256 {
                errors.push(string_too_long_error("name", text, 256));
                None
            } else if !text.chars().any(|c| !c.is_whitespace()) {
                errors.push(pattern_mismatch_error("name", text, "\\S"));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "name",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let slots = match map.get("slots") {
        None => {
            errors.push(missing_field("slots", map));
            None
        }
        Some(Value::Null) => {
            errors.push(airflow_dags::api_error::field_error(
                "int_type",
                "slots",
                "Input should be a valid integer",
                &Value::Null,
            ));
            None
        }
        Some(value) => match json_int(value) {
            Some(number) if number >= -1 => Some(number),
            Some(number) => {
                errors.push(greater_than_equal_error("slots", number, -1));
                None
            }
            None => {
                errors.push(int_value_error("slots", value));
                None
            }
        },
    };
    let description = string_field(map, "description", &mut errors);
    let include_deferred = match map.get("include_deferred") {
        None => Some(false),
        Some(Value::Null) => {
            errors.push(airflow_dags::api_error::field_error(
                "bool_type",
                "include_deferred",
                "Input should be a valid boolean",
                &Value::Null,
            ));
            None
        }
        Some(value) => match parse_bool_value(value) {
            Some(flag) => Some(flag),
            None => {
                errors.push(bool_value_error("include_deferred", value));
                None
            }
        },
    };
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "name",
            "slots",
            "description",
            "include_deferred",
            "team_name",
        ],
    ));
    team_name_error(&mut errors, map, &team_name);
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(TeamBody::PoolPost {
        name: name.unwrap_or_default(),
        slots: slots.unwrap_or_default(),
        description: description.flatten(),
        include_deferred: include_deferred.unwrap_or(false),
        team_name: team_name.flatten(),
    })
}

pub fn parse_pool_patch(
    map: &Map<String, Value>,
    update_mask: Option<Vec<String>>,
) -> Result<TeamBody, ApiError> {
    let mut errors = Vec::new();
    let pool = string_field(map, "pool", &mut errors);
    let slots = int_field(map, "slots", &mut errors);
    if let Some(Some(slots)) = slots
        && slots < -1
    {
        errors.push(greater_than_equal_error("slots", slots, -1));
    }
    let description = string_field(map, "description", &mut errors);
    let include_deferred = bool_field(map, "include_deferred", &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "pool",
            "slots",
            "description",
            "include_deferred",
            "team_name",
        ],
    ));
    team_name_error(&mut errors, map, &team_name);
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(TeamBody::PoolPatch(PoolPatchInput {
        pool,
        slots,
        description,
        include_deferred,
        team_name,
        update_mask,
    }))
}

pub fn parse_variable_input(
    map: &Map<String, Value>,
    patch: bool,
    update_mask: Option<Vec<String>>,
) -> Result<TeamBody, ApiError> {
    let mut errors = Vec::new();
    let key = match map.get("key") {
        None => {
            errors.push(missing_field("key", map));
            None
        }
        Some(Value::String(text)) => {
            if text.chars().count() > 250 {
                errors.push(string_too_long_error("key", text, 250));
                None
            } else if !text.chars().any(|c| !c.is_whitespace()) {
                errors.push(pattern_mismatch_error("key", text, "\\S"));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "key",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let value = match map.get("value") {
        None => {
            errors.push(missing_field("value", map));
            None
        }
        Some(Value::String(text)) => Some(text.clone()),
        Some(other) => Some(airflow_conn::python_json_pretty(other)),
    };
    let description = string_field(map, "description", &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &["key", "value", "description", "team_name"],
    ));
    team_name_error(&mut errors, map, &team_name);
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    let (key, value) = (key.unwrap_or_default(), value.unwrap_or_default());
    if patch {
        Ok(TeamBody::VariablePatch(VariableInput {
            key,
            value,
            description,
            team_name,
            update_mask,
        }))
    } else {
        Ok(TeamBody::VariablePost {
            key,
            value,
            description: description.flatten(),
            team_name: team_name.flatten(),
        })
    }
}

pub fn parse_connection_input(
    map: &Map<String, Value>,
    update_mask: Option<Vec<String>>,
) -> Result<ConnectionInput, ApiError> {
    connection_input(map, update_mask, &[], |_| {})
}

/// The fields `ConnectionTestRequestBody` adds to `ConnectionBody`.
#[derive(Debug, Default)]
pub struct ConnectionTestOptions {
    pub commit_on_success: bool,
    pub executor: Option<String>,
    pub queue: Option<String>,
}

pub fn parse_connection_test_request(
    map: &Map<String, Value>,
) -> Result<(ConnectionInput, ConnectionTestOptions), ApiError> {
    let mut options = ConnectionTestOptions::default();
    let own = ["commit_on_success", "executor", "queue"];
    let input = connection_input(map, None, &own, |errors| {
        match map.get("commit_on_success") {
            Some(Value::Null) => errors.push(bool_value_error("commit_on_success", &Value::Null)),
            _ => {
                options.commit_on_success = bool_field(map, "commit_on_success", errors)
                    .flatten()
                    .unwrap_or_default();
            }
        }
        options.executor = string_field(map, "executor", errors).flatten();
        options.queue = string_field(map, "queue", errors).flatten();
    })?;
    Ok((input, options))
}

fn connection_input(
    map: &Map<String, Value>,
    update_mask: Option<Vec<String>>,
    own_fields: &[&str],
    own_errors: impl FnOnce(&mut Vec<Value>),
) -> Result<ConnectionInput, ApiError> {
    let mut errors = Vec::new();
    let connection_id = connection_id_error(map, &mut errors);
    let conn_type = match map.get("conn_type") {
        None => {
            errors.push(missing_field("conn_type", map));
            None
        }
        Some(Value::String(text)) => Some(text.clone()),
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "conn_type",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let description = string_field(map, "description", &mut errors);
    let host = string_field(map, "host", &mut errors);
    let login = string_field(map, "login", &mut errors);
    let schema = string_field(map, "schema", &mut errors);
    let port = match int_field(map, "port", &mut errors) {
        None => None,
        Some(None) => Some(None),
        Some(Some(number)) => match i32::try_from(number) {
            Ok(port) => Some(Some(port)),
            Err(_) => {
                errors.push(airflow_dags::api_error::field_error(
                    "int_type",
                    "port",
                    "Input should be a valid integer",
                    &json!(number),
                ));
                None
            }
        },
    };
    let password = string_field(map, "password", &mut errors);
    let extra = extra_field(map, &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    own_errors(&mut errors);
    let mut fields = vec![
        "connection_id",
        "conn_type",
        "description",
        "host",
        "login",
        "password",
        "schema",
        "port",
        "extra",
        "team_name",
    ];
    fields.extend_from_slice(own_fields);
    errors.extend(airflow_dags::api_error::extra_errors(map, &fields));
    team_name_error(&mut errors, map, &team_name);
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(ConnectionInput {
        connection_id: connection_id.unwrap_or_default(),
        conn_type: conn_type.unwrap_or_default(),
        description,
        host,
        login,
        password: password.flatten(),
        schema,
        port,
        extra,
        team_name,
        update_mask,
    })
}

// ---------------------------------------------------------------------------------------------
// Bulk bodies (`BulkBody[PoolBody|VariableBody|ConnectionBody]`)
// ---------------------------------------------------------------------------------------------

#[derive(Debug)]
pub struct ParsedBulkAction<T> {
    pub action: ActionKind,
    pub on_existence: BulkOnExistence,
    pub on_non_existence: BulkOnNonExistence,
    pub update_mask: Option<Vec<String>>,
    pub entities: Vec<T>,
    pub keys: Vec<String>,
}

pub type ParsedVariableAction = ParsedBulkAction<RestVariableEntity>;
pub type ParsedConnectionAction = ParsedBulkAction<ConnectionBulkBody>;
pub type ParsedPoolAction = ParsedBulkAction<RestPoolEntity>;

fn parse_bulk_variable_entity(map: &Map<String, Value>) -> Result<RestVariableEntity, Vec<Value>> {
    let mut errors = Vec::new();
    let key = match map.get("key") {
        None => {
            errors.push(missing_field("key", map));
            None
        }
        Some(Value::String(text)) => {
            if text.chars().count() > 250 {
                errors.push(string_too_long_error("key", text, 250));
                None
            } else if !text.chars().any(|c| !c.is_whitespace()) {
                errors.push(pattern_mismatch_error("key", text, "\\S"));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "key",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let value = match map.get("value") {
        None => {
            errors.push(missing_field("value", map));
            None
        }
        Some(Value::String(text)) => Some(text.clone()),
        Some(other) => Some(airflow_conn::python_json_pretty(other)),
    };
    let description = string_field(map, "description", &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &["key", "value", "description", "team_name"],
    ));
    team_name_error(&mut errors, map, &team_name);
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(RestVariableEntity {
        key: key.unwrap_or_default(),
        value: value.unwrap_or_default(),
        description,
        team_name,
    })
}

fn parse_bulk_connection_entity(
    map: &Map<String, Value>,
) -> Result<ConnectionBulkBody, Vec<Value>> {
    let mut errors = Vec::new();
    let connection_id = connection_id_error(map, &mut errors);
    let conn_type = match map.get("conn_type") {
        None => {
            errors.push(missing_field("conn_type", map));
            None
        }
        Some(Value::String(text)) => Some(text.clone()),
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "conn_type",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let description = string_field(map, "description", &mut errors);
    let host = string_field(map, "host", &mut errors);
    let login = string_field(map, "login", &mut errors);
    let schema = string_field(map, "schema", &mut errors);
    let port = match int_field(map, "port", &mut errors) {
        None => None,
        Some(None) => Some(None),
        Some(Some(number)) => match i32::try_from(number) {
            Ok(port) => Some(Some(port)),
            Err(_) => {
                errors.push(airflow_dags::api_error::field_error(
                    "int_type",
                    "port",
                    "Input should be a valid integer",
                    &json!(number),
                ));
                None
            }
        },
    };
    let password = string_field(map, "password", &mut errors);
    let extra = extra_field(map, &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "connection_id",
            "conn_type",
            "description",
            "host",
            "login",
            "password",
            "schema",
            "port",
            "extra",
            "team_name",
        ],
    ));
    team_name_error(&mut errors, map, &team_name);
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(ConnectionBulkBody {
        connection_id: connection_id.unwrap_or_default(),
        conn_type: conn_type.unwrap_or_default(),
        description,
        host,
        login,
        schema,
        port,
        password,
        extra,
        team_name,
    })
}

fn parse_bulk_pool_entity(map: &Map<String, Value>) -> Result<RestPoolEntity, Vec<Value>> {
    let mut errors = Vec::new();
    let name = match map.get("name") {
        None => {
            errors.push(missing_field("name", map));
            None
        }
        Some(Value::String(text)) => {
            if text.chars().count() > 256 {
                errors.push(string_too_long_error("name", text, 256));
                None
            } else if !text.chars().any(|c| !c.is_whitespace()) {
                errors.push(pattern_mismatch_error("name", text, "\\S"));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "name",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let slots = match map.get("slots") {
        None => {
            errors.push(missing_field("slots", map));
            None
        }
        Some(Value::Null) => {
            errors.push(airflow_dags::api_error::field_error(
                "int_type",
                "slots",
                "Input should be a valid integer",
                &Value::Null,
            ));
            None
        }
        Some(value) => match json_int(value) {
            Some(number) if number >= -1 => Some(number),
            Some(number) => {
                errors.push(greater_than_equal_error("slots", number, -1));
                None
            }
            None => {
                errors.push(int_value_error("slots", value));
                None
            }
        },
    };
    let description = string_field(map, "description", &mut errors);
    let include_deferred = match map.get("include_deferred") {
        None => None,
        Some(Value::Null) => {
            errors.push(airflow_dags::api_error::field_error(
                "bool_type",
                "include_deferred",
                "Input should be a valid boolean",
                &Value::Null,
            ));
            None
        }
        Some(value) => match parse_bool_value(value) {
            Some(flag) => Some(flag),
            None => {
                errors.push(bool_value_error("include_deferred", value));
                None
            }
        },
    };
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "name",
            "slots",
            "description",
            "include_deferred",
            "team_name",
        ],
    ));
    team_name_error(&mut errors, map, &team_name);
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(RestPoolEntity {
        name: name.unwrap_or_default(),
        slots: slots.unwrap_or_default(),
        description,
        include_deferred,
        team_name,
    })
}

fn map_on_existence(value: OnExistence) -> BulkOnExistence {
    match value {
        OnExistence::Fail => BulkOnExistence::Fail,
        OnExistence::Skip => BulkOnExistence::Skip,
        OnExistence::Overwrite => BulkOnExistence::Overwrite,
    }
}

fn map_on_non_existence(value: OnNonExistence) -> BulkOnNonExistence {
    match value {
        OnNonExistence::Fail => BulkOnNonExistence::Fail,
        OnNonExistence::Skip => BulkOnNonExistence::Skip,
    }
}

fn duplicate_errors(mut errors: Vec<Value>) -> ApiError {
    let copy = errors.clone();
    errors.extend(copy);
    airflow_dags::api_error::unprocessable(errors)
}

fn parse_bulk_envelope(bytes: &[u8]) -> Result<airflow_dags::bulk::BulkBodyParts, ApiError> {
    match airflow_dags::bulk::parse_bulk_body(bytes) {
        Ok(parts) => Ok(parts),
        Err(ApiError::Unprocessable(Value::Array(errors))) => Err(duplicate_errors(errors)),
        Err(error) => Err(error),
    }
}

fn invalid_delete_entity(entity: &Value, prefix: &[Value], errors: &mut Vec<Value>) {
    let mut one = [json!({
        "type": "string_type",
        "loc": ["body"],
        "msg": "Input should be a valid string",
        "input": entity,
    })];
    airflow_dags::bulk::shift_locs(&mut one, prefix);
    errors.push(one[0].clone());
}

fn invalid_entity(entity: &Value, prefix: &[Value], errors: &mut Vec<Value>) {
    let mut one = [json!({
        "type": "model_attributes_type",
        "loc": ["body"],
        "msg": "Input should be a valid dictionary or object to extract fields from",
        "input": entity,
    })];
    airflow_dags::bulk::shift_locs(&mut one, prefix);
    errors.push(one[0].clone());
}

pub fn parse_variable_actions(bytes: &[u8]) -> Result<Vec<ParsedVariableAction>, ApiError> {
    use airflow_dags::bulk::RawBulkItem;
    let parts = parse_bulk_envelope(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut keys = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (entity_index, entity) in list.iter().enumerate() {
                let prefix = raw.entity_prefix(entity_index);
                if action == ActionKind::Delete {
                    if let Some(text) = entity.as_str() {
                        keys.push(text.to_string());
                    } else if let Value::Object(map) = entity {
                        match parse_bulk_variable_entity(map) {
                            Ok(parsed) => keys.push(parsed.key),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        }
                    } else {
                        invalid_delete_entity(entity, &prefix, &mut action_errors);
                    }
                } else {
                    match entity {
                        Value::Object(map) => match parse_bulk_variable_entity(map) {
                            Ok(parsed) => entities.push(parsed),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        },
                        other => invalid_entity(other, &prefix, &mut action_errors),
                    }
                }
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(ParsedVariableAction {
            action,
            on_existence: map_on_existence(raw.action_on_existence),
            on_non_existence: map_on_non_existence(raw.action_on_non_existence),
            update_mask: raw.update_mask,
            entities,
            keys,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        return Err(duplicate_errors(errors));
    }
    Ok(actions)
}

pub fn parse_connection_actions(bytes: &[u8]) -> Result<Vec<ParsedConnectionAction>, ApiError> {
    use airflow_dags::bulk::RawBulkItem;
    let parts = parse_bulk_envelope(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut keys = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (entity_index, entity) in list.iter().enumerate() {
                let prefix = raw.entity_prefix(entity_index);
                if action == ActionKind::Delete {
                    if let Some(text) = entity.as_str() {
                        keys.push(text.to_string());
                    } else if let Value::Object(map) = entity {
                        match parse_bulk_connection_entity(map) {
                            Ok(parsed) => keys.push(parsed.connection_id),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        }
                    } else {
                        invalid_delete_entity(entity, &prefix, &mut action_errors);
                    }
                } else {
                    match entity {
                        Value::Object(map) => match parse_bulk_connection_entity(map) {
                            Ok(parsed) => entities.push(parsed),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        },
                        other => invalid_entity(other, &prefix, &mut action_errors),
                    }
                }
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(ParsedConnectionAction {
            action,
            on_existence: map_on_existence(raw.action_on_existence),
            on_non_existence: map_on_non_existence(raw.action_on_non_existence),
            update_mask: raw.update_mask,
            entities,
            keys,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        return Err(duplicate_errors(errors));
    }
    Ok(actions)
}

pub fn parse_pool_actions(bytes: &[u8]) -> Result<Vec<ParsedPoolAction>, ApiError> {
    use airflow_dags::bulk::RawBulkItem;
    let parts = parse_bulk_envelope(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut keys = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (entity_index, entity) in list.iter().enumerate() {
                let prefix = raw.entity_prefix(entity_index);
                if action == ActionKind::Delete {
                    if let Some(text) = entity.as_str() {
                        keys.push(text.to_string());
                    } else if let Value::Object(map) = entity {
                        match parse_bulk_pool_entity(map) {
                            Ok(parsed) => keys.push(parsed.name),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        }
                    } else {
                        invalid_delete_entity(entity, &prefix, &mut action_errors);
                    }
                } else {
                    match entity {
                        Value::Object(map) => match parse_bulk_pool_entity(map) {
                            Ok(parsed) => entities.push(parsed),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        },
                        other => invalid_entity(other, &prefix, &mut action_errors),
                    }
                }
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(ParsedPoolAction {
            action,
            on_existence: map_on_existence(raw.action_on_existence),
            on_non_existence: map_on_non_existence(raw.action_on_non_existence),
            update_mask: raw.update_mask,
            entities,
            keys,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        return Err(duplicate_errors(errors));
    }
    Ok(actions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn team_names_accept_null_and_reject_invalid_values() {
        let pool = |value: Value| {
            let mut map = json!({"name": "p", "slots": 1});
            if !value.is_null() {
                map["team_name"] = value;
            }
            parse_pool_post(map.as_object().unwrap())
        };
        assert!(matches!(
            pool(json!(null)),
            Ok(TeamBody::PoolPost {
                team_name: None,
                ..
            })
        ));
        assert!(pool(json!(123)).is_err());
        assert!(pool(json!("x".repeat(51))).is_err());
        let connection = parse_connection_input(
            json!({"connection_id": "c", "conn_type": "http", "team_name": null})
                .as_object()
                .unwrap(),
            None,
        )
        .expect("valid connection");
        assert_eq!(connection.team_name, Some(None));
    }

    #[test]
    fn variable_non_string_values_serialize_pretty_and_unknown_fields_fail() {
        let body = json!({"key": "k", "value": {"a": 1}, "team_name": null});
        let parsed = parse_variable_input(body.as_object().unwrap(), false, None).expect("shape");
        assert!(matches!(
            parsed,
            TeamBody::VariablePost { value, team_name: None, .. }
                if value == "{\n  \"a\": 1\n}"
        ));
        let unknown = json!({"key": "k", "value": "v", "extra": 1});
        assert!(parse_variable_input(unknown.as_object().unwrap(), false, None).is_err());
        let bad_team = json!({"key": "k", "value": "v", "team_name": 123});
        assert!(parse_variable_input(bad_team.as_object().unwrap(), false, None).is_err());
    }

    #[test]
    fn bulk_pool_entities_keep_presence_and_reject_unknown_fields() {
        let actions = parse_pool_actions(
            br#"{"actions":[{"action":"create","entities":[{"name":"p","slots":1},{"name":"q","slots":2,"description":null,"include_deferred":false}]},{"action":"delete","entities":["p"]}]}"#,
        )
        .expect("valid pool actions");
        assert_eq!(actions.len(), 2);
        assert_eq!(actions[0].entities[0].include_deferred, None);
        assert_eq!(actions[0].entities[0].description, None);
        assert_eq!(actions[0].entities[1].description, Some(None));
        assert_eq!(actions[0].entities[1].include_deferred, Some(false));
        assert_eq!(actions[0].entities[1].team_name, None);
        assert_eq!(actions[1].keys, vec!["p".to_string()]);

        let error = parse_pool_actions(
            br#"{"actions":[{"action":"create","entities":[{"name":"p","slots":1,"x":2}]}]}"#,
        )
        .expect_err("unknown field");
        let airflow_dags::ApiError::Unprocessable(errors) = error else {
            panic!("expected 422");
        };
        assert_eq!(errors.as_array().expect("array").len(), 2);
    }

    #[test]
    fn malformed_bulk_envelopes_duplicate_body_errors() {
        for bytes in [b"".as_slice(), b"[1]".as_slice()] {
            let error = parse_pool_actions(bytes).expect_err("invalid envelope");
            let airflow_dags::ApiError::Unprocessable(errors) = error else {
                panic!("expected 422");
            };
            assert_eq!(errors.as_array().expect("array").len(), 2);
        }
    }

    #[test]
    fn bulk_pool_update_requires_include_deferred_on_presence() {
        let actions = parse_pool_actions(
            br#"{"actions":[{"action":"update","entities":[{"name":"p","slots":2}]}]}"#,
        )
        .expect("valid body");
        assert_eq!(actions[0].entities[0].include_deferred, None);
        let named = parse_pool_actions(
            br#"{"actions":[{"action":"create","entities":[{"name":"p","slots":2,"include_deferred":true}]}]}"#,
        )
        .expect("valid body");
        assert_eq!(named[0].entities[0].include_deferred, Some(true));
    }
}
