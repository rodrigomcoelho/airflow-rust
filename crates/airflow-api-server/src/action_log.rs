//! Audit rows for the native write endpoints.
//!
//! Source: `api_fastapi/logging/decorators.py:233-364`. The reference logs an action **before** the
//! route runs (so a 404/422 is audited too), with the query/path parameters and the JSON body as
//! `extra` and the FAB user as owner. The `log` row's `map_index` is filled by an ORM event from
//! the addressed attempt (`models/log.py:215-234`); this module sets it while resolving the same
//! attempt.

use std::collections::HashMap;

use serde_json::{Map, Value};
use sqlx::Row;

/// Fields the reference never copies into `extra` (`decorators.py:281-289`).
const SKIP: [&str; 8] = [
    "csrf_token",
    "_csrf_token",
    "is_paused",
    "dag_id",
    "task_id",
    "dag_run_id",
    "run_id",
    "logical_date",
];

/// Events the reference skips when the body asks for a dry run (`decorators.py:243`).
const DRY_RUN_EVENTS: [&str; 2] = ["clear_dag_run", "post_clear_task_instances"];

/// The replacement `secrets_masker` writes.
const MASK: &str = "***";

/// `SecretsMasker.MAX_RECURSION_DEPTH` (`secrets_masker.py:203`).
const MAX_REDACTION_DEPTH: usize = 5;

/// Field names deemed sensitive (`secrets_masker.py:51-76`).
const SENSITIVE_FIELDS: [&str; 22] = [
    "access_key",
    "access_token",
    "api_key",
    "apikey",
    "auth_header",
    "authorization",
    "bearer",
    "connection_string",
    "dsn",
    "passphrase",
    "passwd",
    "password",
    "private_key",
    "proxy",
    "proxy_password",
    "proxies",
    "secret",
    "service_account",
    "service_key",
    "token",
    "keyfile_dict",
    "webhook_url",
];

pub struct Action<'a> {
    pub event: &'a str,
    pub method: &'a str,
    pub query: &'a str,
    pub path_params: &'a HashMap<String, String>,
    pub body: &'a [u8],
}

/// `record` for a handler that already read the request body.
pub async fn record_parts(
    event: &str,
    method: &str,
    query: &str,
    path_params: &HashMap<String, String>,
    body: &[u8],
    user_id: Option<&str>,
) {
    record(
        Action {
            event,
            method,
            query,
            path_params,
            body,
        },
        user_id,
    )
    .await;
}

fn decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let hex = |at: usize| {
            bytes
                .get(at)
                .and_then(|byte| char::from(*byte).to_digit(16))
        };
        if bytes[index] == b'%'
            && let (Some(high), Some(low)) = (hex(index + 1), hex(index + 2))
        {
            out.push((high * 16 + low) as u8);
            index += 3;
        } else if bytes[index] == b'+' {
            out.push(b' ');
            index += 1;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| value.to_string())
}

fn parse_body(body: &[u8]) -> Option<Map<String, Value>> {
    let value: Value = serde_json::from_slice(body).ok()?;
    match value {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

/// Python's `json.dumps` spacing: `{"k": v, "k2": v2}`, not serde's compact form. `log.extra` is
/// returned verbatim by `GET /eventLogs`, so the bytes are part of the contract.
fn python_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let fields: Vec<String> = map
                .iter()
                .map(|(key, value)| {
                    format!(
                        "{}: {}",
                        serde_json::to_string(key).unwrap_or_default(),
                        python_json(value)
                    )
                })
                .collect();
            format!("{{{}}}", fields.join(", "))
        }
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(python_json).collect();
            format!("[{}]", items.join(", "))
        }
        other => other.to_string(),
    }
}

fn is_dry_run(event: &str, body: &Option<Map<String, Value>>) -> bool {
    if !DRY_RUN_EVENTS.contains(&event) {
        return false;
    }
    body.as_ref()
        .and_then(|map| map.get("dry_run"))
        .map(|value| value != &Value::Bool(false))
        .unwrap_or(true)
}

/// The user's `(username, display_name)`: the FAB row, or the Simple username itself for both
/// (`simple/user.py:39`, `models/base_user.py:39`).
async fn owner(
    pool: &sqlx::PgPool,
    user_id: Option<&str>,
) -> Result<(Option<String>, Option<String>), sqlx::Error> {
    if airflow_auth::simple::enabled()
        && let Some(name) = user_id
    {
        return Ok((Some(name.to_string()), Some(name.to_string())));
    }
    let Some(id) = user_id.and_then(|value| value.parse::<i32>().ok()) else {
        return Ok((Some("anonymous".to_string()), None));
    };
    let row = sqlx::query("select username, first_name, last_name from ab_user where id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await?;
    Ok(match row {
        Some(row) => (
            row.try_get("username")?,
            Some(format!(
                "{} {}",
                row.try_get::<Option<String>, _>("first_name")?
                    .unwrap_or_default(),
                row.try_get::<Option<String>, _>("last_name")?
                    .unwrap_or_default()
            )),
        ),
        None => (Some("anonymous".to_string()), None),
    })
}

/// The one live attempt a task-scoped request addresses, if it names exactly one.
async fn addressed_attempt(
    pool: &sqlx::PgPool,
    path_params: &HashMap<String, String>,
    query: &str,
) -> Result<Option<(String, i32)>, sqlx::Error> {
    let (Some(dag_id), Some(run_id), Some(task_id)) = (
        path_params.get("dag_id"),
        path_params.get("dag_run_id"),
        path_params.get("task_id"),
    ) else {
        return Ok(None);
    };
    let map_index = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(key, _)| *key == "map_index")
        .and_then(|(_, value)| decode(value).parse::<i32>().ok())
        .unwrap_or(-1);
    let rows = sqlx::query(
        "select id::text, region_index from task_instance where dag_id = $1 and run_id = $2 and task_id = $3 and working_set and region_index = $4 limit 2",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(map_index)
    .fetch_all(pool)
    .await?;
    if rows.len() != 1 {
        return Ok(None);
    }
    Ok(Some((rows[0].get("id"), rows[0].get("region_index"))))
}

/// `SecretsMasker.should_hide_value_for_key` (`secrets_masker.py:588-602`): a substring match on the
/// separator-normalised lowercase name and on its camelCase-split form.
fn hide_value_for_key(name: &str) -> bool {
    let normalized = normalize_name(name, false);
    let split = normalize_name(name, true);
    SENSITIVE_FIELDS
        .iter()
        .any(|field| normalized.contains(field) || split.contains(field))
}

/// Lowercase, non-word runs to `_`, and (when `split_camel`) `privateKey`/`APIKey` → `private_Key`
/// before lowercasing (`secrets_masker.py:85-87,596-598`).
fn normalize_name(name: &str, split_camel: bool) -> String {
    let chars: Vec<char> = name.trim().chars().collect();
    let mut out = String::with_capacity(chars.len() + 4);
    let mut after_non_word = false;
    for (index, &c) in chars.iter().enumerate() {
        if split_camel && c.is_ascii_uppercase() {
            let previous = index.checked_sub(1).map(|at| chars[at]);
            let next = chars.get(index + 1).copied();
            let boundary = match (previous, next) {
                (Some(p), _) if p.is_ascii_lowercase() || p.is_ascii_digit() => true,
                (Some(p), Some(n)) if p.is_ascii_uppercase() && n.is_ascii_lowercase() => true,
                _ => false,
            };
            if boundary {
                out.push('_');
                after_non_word = false;
            }
        }
        if c.is_alphanumeric() || c == '_' {
            out.extend(c.to_lowercase());
            after_non_word = false;
        } else if !after_non_word {
            out.push('_');
            after_non_word = true;
        }
    }
    out
}

/// `SecretsMasker._redact` (`secrets_masker.py:362-427`): a sensitive key hides its whole value;
/// every object and array is walked so a nested key is still caught.
fn redact(value: &Value, name: &str, depth: usize) -> Value {
    if hide_value_for_key(name) {
        return redact_all(value, depth);
    }
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, sub)| (key.clone(), redact(sub, key, depth + 1)))
                .collect(),
        ),
        Value::Array(items) => {
            Value::Array(items.iter().map(|sub| redact(sub, "", depth + 1)).collect())
        }
        other => other.clone(),
    }
}

/// `SecretsMasker._redact_all` (`secrets_masker.py:336-360`): every string, and anything deeper than
/// the recursion limit, becomes the mask; other scalars are kept.
fn redact_all(value: &Value, depth: usize) -> Value {
    if depth > MAX_REDACTION_DEPTH {
        return Value::String(MASK.to_string());
    }
    match value {
        Value::String(_) => Value::String(MASK.to_string()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, sub)| (key.clone(), redact_all(sub, depth + 1)))
                .collect(),
        ),
        Value::Array(items) => {
            Value::Array(items.iter().map(|sub| redact_all(sub, depth + 1)).collect())
        }
        other => other.clone(),
    }
}

/// `_mask_variable_entity` (`decorators.py:149-169`): the value is masked under any key name, so a
/// secret stored in a Variable never reaches the audit log.
fn mask_variable_fields(map: &Map<String, Value>) -> Map<String, Value> {
    map.iter()
        .map(|(key, value)| {
            let value = if matches!(key.as_str(), "val" | "value") {
                Value::String(MASK.to_string())
            } else {
                value.clone()
            };
            (key.clone(), value)
        })
        .collect()
}

/// `_mask_connection_entity` (`decorators.py:100-133`): a sensitive field is masked by name and the
/// `extra` JSON keeps only the keys of its values, which can hide under any name.
fn mask_connection_fields(map: &Map<String, Value>) -> Map<String, Value> {
    map.iter()
        .map(|(key, value)| {
            if key == "extra" && value.as_str().is_some_and(|text| !text.is_empty()) {
                let masked = match value.as_str().map(serde_json::from_str::<Value>) {
                    Some(Ok(Value::Object(extra))) => Value::Object(
                        extra
                            .keys()
                            .map(|key| (key.clone(), Value::String(MASK.to_string())))
                            .collect(),
                    ),
                    Some(Ok(_)) => Value::String(
                        "Expected JSON object in `extra` field, got non-dict JSON".into(),
                    ),
                    _ => Value::String("Encountered non-JSON in `extra` field".into()),
                };
                return (key.clone(), masked);
            }
            (key.clone(), redact(value, key, 0))
        })
        .collect()
}

/// `_mask_xcom_fields` (`decorators.py:187-199`): the payload is masked whatever its key.
fn mask_xcom_fields(map: &Map<String, Value>) -> Map<String, Value> {
    map.iter()
        .map(|(key, value)| {
            let value = if key == "value" {
                Value::String(MASK.to_string())
            } else {
                value.clone()
            };
            (key.clone(), value)
        })
        .collect()
}

/// The `extra` column of the audit row, after `secrets_masker`: query and path values are redacted
/// by name, the body by key, and the Variable/Connection/XCom families get their own entity masking
/// (`decorators.py:265-300`). Returns whether `is_paused` was named, which the caller re-adds.
fn masked_extra(
    event: &str,
    query: &str,
    path_params: &HashMap<String, String>,
    body: Option<&Map<String, Value>>,
) -> (Map<String, Value>, bool) {
    let mut extra: Map<String, Value> = Map::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode(key);
        if !SKIP.contains(&key.as_str()) {
            let value = Value::String(decode(value));
            extra.insert(key.clone(), redact(&value, &key, 0));
        }
    }
    for (key, value) in path_params {
        if !SKIP.contains(&key.as_str()) {
            let value = Value::String(value.clone());
            extra.insert(key.clone(), redact(&value, key, 0));
        }
    }
    let has_is_paused = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .any(|(key, _)| key == "is_paused")
        || body.is_some_and(|map| map.contains_key("is_paused"));
    let masked_body: Option<Map<String, Value>> = body.map(|map| {
        map.iter()
            .map(|(key, value)| (key.clone(), redact(value, key, 0)))
            .collect()
    });
    // The reference swaps the entity in for these families (a body replaces the query/path fields)
    // so a secret whose key name carries no hint is still hidden.
    if event.contains("variable") {
        let entity = body.cloned().unwrap_or_else(|| extra.clone());
        return (mask_variable_fields(&entity), has_is_paused);
    }
    if event.contains("connection") {
        let entity = body.cloned().unwrap_or_else(|| extra.clone());
        return (mask_connection_fields(&entity), has_is_paused);
    }
    let mut merged = extra;
    if let Some(masked_body) = &masked_body {
        for (key, value) in masked_body {
            merged.insert(key.clone(), value.clone());
        }
    }
    if event.contains("xcom") {
        return (mask_xcom_fields(&merged), has_is_paused);
    }
    (merged, has_is_paused)
}

/// Insert the audit row; a database failure must never fail the request it audits.
pub async fn record(action: Action<'_>, user_id: Option<&str>) {
    let Some(pool) = airflow_db::pool().await else {
        return;
    };
    let body = parse_body(action.body);
    if is_dry_run(action.event, &body) {
        return;
    }

    let (mut extra, has_is_paused) = masked_extra(
        action.event,
        action.query,
        action.path_params,
        body.as_ref(),
    );
    if has_is_paused
        && let Some(value) = body
            .as_ref()
            .and_then(|map| map.get("is_paused"))
            .cloned()
            .or_else(|| {
                action
                    .query
                    .split('&')
                    .filter_map(|pair| pair.split_once('='))
                    .find(|(key, _)| *key == "is_paused")
                    .map(|(_, value)| Value::String(decode(value)))
            })
    {
        extra.insert("is_paused".into(), value);
    }
    extra.insert("method".into(), Value::String(action.method.to_string()));

    let (owner, owner_display) = owner(pool, user_id).await.unwrap_or((None, None));
    let attempt = addressed_attempt(pool, action.path_params, action.query)
        .await
        .unwrap_or(None);
    let (task_instance_id, map_index) = match attempt {
        Some((id, index)) => (Some(id), Some(index)),
        None => (None, None),
    };
    // `scope = path_params + body`: a bulk endpoint (clear) names its run only in the body.
    let body_text = |key: &str| {
        body.as_ref()
            .and_then(|map| map.get(key))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let dag_id = body_text("dag_id").or_else(|| action.path_params.get("dag_id").cloned());
    let task_id = body_text("task_id").or_else(|| action.path_params.get("task_id").cloned());
    let run_id = body_text("run_id")
        .or_else(|| body_text("dag_run_id"))
        .or_else(|| action.path_params.get("dag_run_id").cloned());

    let _ = sqlx::query(
        r#"
        insert into log (dttm, dag_id, task_id, map_index, event, run_id, owner, owner_display_name,
                         extra, task_instance_id)
        values (now(), $1, $2, $3, $4, $5, $6, $7, $8, $9::uuid)
        "#,
    )
    .bind(dag_id)
    .bind(task_id)
    .bind(map_index)
    .bind(action.event)
    .bind(run_id)
    .bind(owner)
    .bind(owner_display)
    .bind(python_json(&Value::Object(extra)))
    .bind(task_instance_id)
    .execute(pool)
    .await
    .map(|_| ())
    .map_err(|err| eprintln!("airflow: audit log failed: {err}"));
}

/// FAB's `get_display_name`: `"{first_name} {last_name}"`, the `triggering_user_name` of a
/// backfill (`providers/fab/.../models/__init__.py:365-367`).
pub async fn user_display_name(user_id: Option<&str>) -> Option<String> {
    let pool = airflow_db::pool().await?;
    owner(pool, user_id)
        .await
        .ok()
        .and_then(|(_, display)| display)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dry_run_only_skips_the_configured_events() {
        let body = parse_body(br#"{"dry_run": true}"#);
        assert!(is_dry_run("post_clear_task_instances", &body));
        assert!(!is_dry_run("patch_dag", &body));
        assert!(!is_dry_run(
            "post_clear_task_instances",
            &parse_body(br#"{"dry_run": false}"#)
        ));
        assert!(is_dry_run("post_clear_task_instances", &None));
    }

    #[test]
    fn percent_decoding() {
        assert_eq!(decode("a%20b+c"), "a b c");
    }

    #[test]
    fn audit_extra_masks_secrets() {
        let body = parse_body(
            br#"{"connection_id":"c","conn_type":"http","password":"hunter2","extra":"{\"a\":1,\"api_key\":\"k\"}"}"#,
        )
        .expect("body");
        let (extra, _) = masked_extra("post_connection", "", &HashMap::new(), Some(&body));
        assert_eq!(extra["password"], Value::String(MASK.into()));
        assert_eq!(
            extra["extra"],
            serde_json::json!({"a": MASK, "api_key": MASK})
        );
        assert_eq!(extra["conn_type"], Value::String("http".into()));

        let body =
            parse_body(br#"{"key":"k","value":"hunter2","description":"kept"}"#).expect("body");
        let (extra, _) = masked_extra("post_variable", "", &HashMap::new(), Some(&body));
        assert_eq!(extra["value"], Value::String(MASK.into()));
        assert_eq!(extra["description"], Value::String("kept".into()));

        let (extra, _) = masked_extra(
            "patch_dag_run",
            "dag_id=canary",
            &HashMap::new(),
            Some(&parse_body(br#"{"note":"n","conf":{"api_token":"t"}}"#).expect("body")),
        );
        assert_eq!(extra["conf"], serde_json::json!({"api_token": MASK}));
        assert_eq!(extra["note"], Value::String("n".into()));
    }
}
