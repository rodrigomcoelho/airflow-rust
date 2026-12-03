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

/// The user's `(username, display_name)` from the FAB table.
async fn owner(
    pool: &sqlx::PgPool,
    user_id: Option<&str>,
) -> Result<(Option<String>, Option<String>), sqlx::Error> {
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

/// Insert the audit row; a database failure must never fail the request it audits.
pub async fn record(action: Action<'_>, user_id: Option<&str>) {
    let Some(pool) = airflow_db::pool().await else {
        return;
    };
    let body = parse_body(action.body);
    if is_dry_run(action.event, &body) {
        return;
    }

    let mut extra: Map<String, Value> = Map::new();
    for pair in action.query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode(key);
        if !SKIP.contains(&key.as_str()) {
            extra.insert(key, Value::String(decode(value)));
        }
    }
    for (key, value) in action.path_params {
        if !SKIP.contains(&key.as_str()) {
            extra.insert(key.clone(), Value::String(value.clone()));
        }
    }
    let mut has_is_paused = action
        .query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .any(|(key, _)| key == "is_paused");
    if let Some(map) = &body {
        // The reference's skip list only filters query/path parameters; the whole body is merged.
        for (key, value) in map {
            extra.insert(key.clone(), value.clone());
            if key == "is_paused" {
                has_is_paused = true;
            }
        }
    }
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
}

/// FAB's `get_display_name`: `"{first_name} {last_name}"`, the `triggering_user_name` of a
/// backfill (`providers/fab/.../models/__init__.py:365-367`).
pub async fn user_display_name(user_id: Option<&str>) -> Option<String> {
    let pool = airflow_db::pool().await?;
    owner(pool, user_id).await.ok().and_then(|(_, display)| display)
}
