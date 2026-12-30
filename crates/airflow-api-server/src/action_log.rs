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
use uuid::Uuid;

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

pub struct Action<'a> {
    pub event: &'a str,
    pub method: &'a str,
    pub query: &'a str,
    pub path_params: &'a HashMap<String, String>,
    pub body: &'a [u8],
}

/// The body bytes `action_logging()` would read: the reference parses a JSON body even on handlers
/// that declare none (`decorators.py:239-243`), only when the request declares JSON.
pub async fn json_body(req: axum::extract::Request) -> axum::body::Bytes {
    let json = req
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/json"));
    if !json {
        return axum::body::Bytes::new();
    }
    axum::body::to_bytes(req.into_body(), 1 << 20)
        .await
        .unwrap_or_default()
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
        .map(python_truthy)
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

/// Reference `request.query_params`: percent/plus decoded, repeated keys keep their last value.
fn query_params(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (decode(key), decode(value))
        })
        .collect()
}

/// Reference `params = {**query, **path, **body}` in the decorator's order (`decorators.py:265`).
/// JSON values keep their types so `int()`/`UUID()`/truthiness follow Python below.
fn action_params(
    query: &str,
    path_params: &HashMap<String, String>,
    body: Option<&Map<String, Value>>,
) -> HashMap<String, Value> {
    let mut params: HashMap<String, Value> = query_params(query)
        .into_iter()
        .map(|(key, value)| (key, Value::String(value)))
        .collect();
    for (key, value) in path_params {
        params.insert(key.clone(), Value::String(value.clone()));
    }
    if let Some(map) = body {
        for (key, value) in map {
            params.insert(key.clone(), value.clone());
        }
    }
    params
}

/// Python truthiness for the values `params` can hold.
fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|float| float != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

/// Python decimal `int(text)`: surrounding whitespace, an optional sign, and single underscores
/// between digits.
fn python_int_str(text: &str) -> Option<i64> {
    let text = text.trim();
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", text.strip_prefix('+').unwrap_or(text)),
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
    {
        return None;
    }
    let mut cleaned = String::with_capacity(digits.len() + sign.len());
    cleaned.push_str(sign);
    cleaned.extend(digits.chars().filter(|c| *c != '_'));
    cleaned.parse().ok()
}

/// Python `int(value)`, narrowed to the SQL coordinate type.
fn python_int(value: &Value) -> Option<i32> {
    let integer = match value {
        Value::Bool(flag) => {
            if *flag {
                1
            } else {
                0
            }
        }
        Value::Number(number) => match number.as_i64() {
            Some(integer) => integer,
            None => number.as_f64().filter(|f| f.is_finite())?.trunc() as i64,
        },
        Value::String(text) => python_int_str(text)?,
        _ => return None,
    };
    i32::try_from(integer).ok()
}

/// Python `UUID(str)`: drops `urn:`/`uuid:` anywhere, trims braces at the ends, and removes every
/// hyphen before parsing 32 hex digits (`uuid.py:UUID.__init__`).
fn python_uuid(text: &str) -> Option<Uuid> {
    let text = text.replace("urn:", "").replace("uuid:", "");
    let hex = text.trim_matches(|c| c == '{' || c == '}').replace('-', "");
    if hex.len() != 32 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Uuid::parse_str(&hex).ok()
}

/// A path/query/body value written to a Log string column.
fn log_column_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// `scope.get("run_id") or scope.get("dag_run_id")` with Python truthiness.
fn pick_run_id(scope: &HashMap<String, Value>) -> Option<String> {
    ["run_id", "dag_run_id"]
        .iter()
        .find_map(|key| scope.get(*key).filter(|value| python_truthy(value)))
        .and_then(log_column_text)
}

/// `public_map_index_expression` (`models/task_coordinates.py:106-112`).
const PUBLIC_MAP_INDEX: &str = "(case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid \
     or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id) \
     then ti.region_index else -1 end)";

enum CoordinateFilter {
    PublicIndex(i32),
    Region(Uuid, Option<i32>),
}

/// `build_coordinate_filters` + the `int()`/`UUID()` parsing `_find_addressed_attempt` does.
fn coordinate_filter(params: &HashMap<String, Value>) -> Option<CoordinateFilter> {
    let map_index = match params.get("map_index") {
        None => -1,
        Some(value) => python_int(value)?,
    };
    let region_id = match params.get("region_id") {
        None => None,
        Some(value) if !python_truthy(value) => None,
        Some(Value::String(text)) => Some(python_uuid(text)?),
        // `UUID(str(<non-string>))` raises, which the decorator turns into no attempt.
        Some(_) => return None,
    };
    let region_index = match params.get("region_index") {
        None | Some(Value::Null) => None,
        Some(value) => Some(python_int(value)?),
    };
    if region_index.is_some() && region_id.is_none() {
        return None;
    }
    match region_id {
        None => Some(CoordinateFilter::PublicIndex(map_index)),
        Some(id) => Some(CoordinateFilter::Region(id, region_index)),
    }
}

/// The one live attempt a task-scoped request addresses, if it names exactly one
/// (`_find_addressed_attempt`, `decorators.py:201-234`) and its real public `map_index`.
async fn addressed_attempt(
    pool: &sqlx::PgPool,
    path_params: &HashMap<String, String>,
    params: &HashMap<String, Value>,
) -> Result<Option<(String, Option<i32>)>, sqlx::Error> {
    let (Some(dag_id), Some(run_id), Some(task_id)) = (
        path_params.get("dag_id"),
        path_params.get("dag_run_id"),
        path_params.get("task_id"),
    ) else {
        return Ok(None);
    };
    let Some(filter) = coordinate_filter(params) else {
        return Ok(None);
    };
    let rows = match filter {
        CoordinateFilter::PublicIndex(map_index) => {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "select ti.id::text as id, {PUBLIC_MAP_INDEX} as public_map_index \
                 from task_instance ti \
                 where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set \
                   and {PUBLIC_MAP_INDEX} = $4 limit 2"
            )))
            .bind(dag_id)
            .bind(run_id)
            .bind(task_id)
            .bind(map_index)
            .fetch_all(pool)
            .await?
        }
        CoordinateFilter::Region(region_id, region_index) => {
            let sql = if region_index.is_some() {
                format!(
                    "select ti.id::text as id, {PUBLIC_MAP_INDEX} as public_map_index \
                     from task_instance ti \
                     where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set \
                       and ti.region_id = $4 and ti.region_index = $5 limit 2"
                )
            } else {
                format!(
                    "select ti.id::text as id, {PUBLIC_MAP_INDEX} as public_map_index \
                     from task_instance ti \
                     where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set \
                       and ti.region_id = $4 limit 2"
                )
            };
            let query = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(dag_id)
                .bind(run_id)
                .bind(task_id)
                .bind(region_id);
            let query = match region_index {
                Some(index) => query.bind(index),
                None => query,
            };
            query.fetch_all(pool).await?
        }
    };
    single_attempt(&rows)
}

fn single_attempt(
    rows: &[sqlx::postgres::PgRow],
) -> Result<Option<(String, Option<i32>)>, sqlx::Error> {
    if rows.len() != 1 {
        return Ok(None);
    }
    let id: String = rows[0].try_get("id")?;
    let index: Option<i32> = rows[0].try_get("public_map_index")?;
    Ok(Some((id, index)))
}

/// Reference `TEAM_NAME_PATTERN` (`models/team.py:45`).
fn valid_team_name(name: &str) -> bool {
    let count = name.chars().count();
    (3..=50).contains(&count)
        && !name.contains("__")
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

type TeamEntries = std::collections::HashMap<String, (std::time::Instant, Option<String>)>;

type TeamCache = std::sync::Mutex<TeamEntries>;

/// The keys come from requests, existing Dag or not, so the cache has a ceiling.
const TEAM_CACHE_LIMIT: usize = 10_000;

/// Make room for one more entry: drop the expired ones, or everything when all are fresh.
fn trim_team_cache(cache: &mut TeamEntries, ttl: std::time::Duration, limit: usize) {
    if cache.len() < limit {
        return;
    }
    cache.retain(|_, (at, _)| at.elapsed() < ttl);
    if cache.len() >= limit {
        cache.clear();
    }
}

fn team_cache() -> &'static TeamCache {
    static CACHE: std::sync::OnceLock<TeamCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn team_cache_ttl() -> std::time::Duration {
    let seconds = airflow_config::get("core", "team_name_cache_ttl")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(30);
    std::time::Duration::from_secs(seconds.max(0) as u64)
}

fn cached_dag_team(dag_id: &str) -> Option<Option<String>> {
    let ttl = team_cache_ttl();
    if ttl.is_zero() {
        return None;
    }
    let cache = team_cache().lock().ok()?;
    let (at, team) = cache.get(dag_id)?;
    (at.elapsed() < ttl).then(|| team.clone())
}

fn store_dag_team(dag_id: &str, team: Option<String>) -> Option<String> {
    let ttl = team_cache_ttl();
    if ttl.is_zero() {
        return team;
    }
    if let Ok(mut cache) = team_cache().lock() {
        let expired = cache.get(dag_id).is_none_or(|(at, _)| at.elapsed() >= ttl);
        if expired {
            trim_team_cache(&mut cache, ttl, TEAM_CACHE_LIMIT);
            cache.insert(
                dag_id.to_string(),
                (std::time::Instant::now(), team.clone()),
            );
            return team;
        }
        return cache.get(dag_id).and_then(|(_, stored)| stored.clone());
    }
    team
}

async fn dag_team(
    pool: &sqlx::PgPool,
    dag_id: Option<&str>,
) -> Result<Option<String>, sqlx::Error> {
    let Some(dag_id) = dag_id.filter(|dag_id| !dag_id.is_empty()) else {
        return Ok(None);
    };
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    // `DagModel.get_team_name` caches per dag_id for `[core] team_name_cache_ttl` (default 30s),
    // including None, so a second audit row after a Dag delete keeps the first team.
    if let Some(team) = cached_dag_team(dag_id) {
        return Ok(team);
    }
    let team: Option<String> = sqlx::query_scalar(
        "select bt.team_name from dag d \
           join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
          where d.dag_id = $1 limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await?;
    Ok(store_dag_team(dag_id, team))
}

/// `_resolve_team_name` (`decorators.py:204-231`) plus the `Log` before-insert hook for a Dag
/// (`models/log.py:174-203`), so the audit row carries the team the reference stamps on it.
async fn resolve_team_name(
    pool: &sqlx::PgPool,
    params: &HashMap<String, Value>,
    dag_id: Option<&str>,
) -> Result<Option<String>, sqlx::Error> {
    // `params` merges query/path/body, so a non-string team_name shadows them; only a JSON
    // string is a team name to the reference (`isinstance(team_name, str)`).
    if let Some(Value::String(name)) = params.get("team_name") {
        if valid_team_name(name) {
            return Ok(Some(name.clone()));
        }
        // An invalid string logs none before the handler rejects it; the Log hook still stamps
        // a Dag-scoped row from its Dag.
        return dag_team(pool, dag_id).await;
    }
    if dag_id.is_some_and(|dag_id| !dag_id.is_empty()) {
        return dag_team(pool, dag_id).await;
    }
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    for (param, sql) in [
        (
            "pool_name",
            "select team_name from slot_pool where pool = $1 limit 1",
        ),
        (
            "variable_key",
            "select team_name from variable where key = $1 limit 1",
        ),
        (
            "connection_id",
            "select team_name from connection where conn_id = $1 limit 1",
        ),
    ] {
        let Some(resource_id) = params.get(param).filter(|value| !value.is_null()) else {
            continue;
        };
        // The reference returns the first present resource's team, even when the lookup is None.
        let team: Option<Option<String>> = match resource_id {
            Value::String(resource_id) => {
                sqlx::query_scalar(sql)
                    .bind(resource_id)
                    .fetch_optional(pool)
                    .await?
            }
            _ => return Ok(None),
        };
        return Ok(team.flatten());
    }
    Ok(None)
}

/// `SecretsMasker._redact` (`secrets_masker.py:362-427`) shared with `airflow-conn` so the redaction
/// library and the audit log agree on sensitive names.
fn redact(value: &Value, name: &str, _depth: usize) -> Value {
    airflow_conn::redact_value(value, name)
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

/// `_mask_bulk_entities` (`decorators.py:60-95`): a `BulkBody` carries the entities two levels
/// down; non-bulk bodies return `None`.
fn mask_bulk_entities(
    map: &Map<String, Value>,
    mask_entity: impl Fn(&Map<String, Value>) -> Map<String, Value>,
) -> Option<Map<String, Value>> {
    let actions = map.get("actions")?.as_array()?;
    let masked_actions: Vec<Value> = actions
        .iter()
        .map(|action| {
            let Some(action_map) = action.as_object() else {
                return action.clone();
            };
            let Some(entities) = action_map.get("entities").and_then(Value::as_array) else {
                return action.clone();
            };
            let masked_entities: Vec<Value> = entities
                .iter()
                .map(|entity| match entity.as_object() {
                    Some(entity_map) => Value::Object(mask_entity(entity_map)),
                    None => entity.clone(),
                })
                .collect();
            let mut out = action_map.clone();
            out.insert("entities".to_string(), Value::Array(masked_entities));
            Value::Object(out)
        })
        .collect();
    let mut out = map.clone();
    out.insert("actions".to_string(), Value::Array(masked_actions));
    Some(out)
}

/// `_mask_connection_entity` (`decorators.py:100-133`): a sensitive field is masked by name and the
/// `extra` JSON keeps only the keys of its values, which can hide under any name.
fn mask_connection_fields(map: &Map<String, Value>) -> Map<String, Value> {
    map.iter()
        .map(|(key, value)| {
            if key == "extra" && python_truthy(value) {
                let masked = match value {
                    Value::String(text) if !text.is_empty() => {
                        match serde_json::from_str::<Value>(text) {
                            Ok(Value::Object(extra)) => Value::Object(
                                extra
                                    .keys()
                                    .map(|key| (key.clone(), Value::String(MASK.to_string())))
                                    .collect(),
                            ),
                            Ok(_) => Value::String(
                                "Expected JSON object in `extra` field, got non-dict JSON".into(),
                            ),
                            Err(_) => Value::String("Encountered non-JSON in `extra` field".into()),
                        }
                    }
                    Value::String(_) => redact(value, key, 0),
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
        let entity = match body {
            Some(map) if !map.is_empty() => map.clone(),
            _ => extra.clone(),
        };
        let masked = mask_bulk_entities(&entity, mask_variable_fields)
            .unwrap_or_else(|| mask_variable_fields(&entity));
        return (masked, has_is_paused);
    }
    if event.contains("connection") {
        let entity = match body {
            Some(map) if !map.is_empty() => map.clone(),
            _ => extra.clone(),
        };
        let masked = mask_bulk_entities(&entity, mask_connection_fields)
            .unwrap_or_else(|| mask_connection_fields(&entity));
        return (masked, has_is_paused);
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

    let params = action_params(action.query, action.path_params, body.as_ref());
    let (owner, owner_display) = owner(pool, user_id).await.unwrap_or((None, None));
    let attempt = addressed_attempt(pool, action.path_params, &params)
        .await
        .unwrap_or(None);
    let (task_instance_id, map_index) = match attempt {
        Some((id, index)) => (Some(id), index),
        None => (None, None),
    };
    // `scope = path_params + body`: a bulk endpoint (clear) names its run only in the body, and
    // the reference applies Python truthiness when reading `run_id`/`dag_id` from it.
    let mut scope: HashMap<String, Value> = action
        .path_params
        .iter()
        .map(|(key, value)| (key.clone(), Value::String(value.clone())))
        .collect();
    if let Some(map) = &body {
        for (key, value) in map {
            scope.insert(key.clone(), value.clone());
        }
    }
    let dag_id = scope.get("dag_id").and_then(log_column_text);
    let task_id = scope.get("task_id").and_then(log_column_text);
    let run_id = pick_run_id(&scope);
    let resolved_dag = scope
        .get("dag_id")
        .filter(|value| python_truthy(value))
        .and_then(log_column_text);
    let team_name = resolve_team_name(pool, &params, resolved_dag.as_deref())
        .await
        .unwrap_or(None);

    let _ = sqlx::query(
        r#"
        insert into log (dttm, dag_id, task_id, map_index, event, run_id, owner, owner_display_name,
                         extra, task_instance_id, team_name)
        values (now(), $1, $2, $3, $4, $5, $6, $7, $8, $9::uuid, $10)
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
    .bind(team_name)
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
    fn coordinate_filters_follow_the_addressed_attempt() {
        let text = |pairs: &[(&str, &str)]| -> HashMap<String, Value> {
            pairs
                .iter()
                .map(|(key, value)| (key.to_string(), Value::String(value.to_string())))
                .collect()
        };
        let values = |pairs: &[(&str, Value)]| -> HashMap<String, Value> {
            pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.clone()))
                .collect()
        };
        assert!(matches!(
            coordinate_filter(&text(&[])),
            Some(CoordinateFilter::PublicIndex(-1))
        ));
        assert!(matches!(
            coordinate_filter(&text(&[("map_index", "2")])),
            Some(CoordinateFilter::PublicIndex(2))
        ));
        assert!(coordinate_filter(&text(&[("map_index", "x")])).is_none());
        // Python `int()` accepts single underscores between digits.
        assert!(matches!(
            coordinate_filter(&text(&[("map_index", "1_0")])),
            Some(CoordinateFilter::PublicIndex(10))
        ));
        for invalid in ["_1", "1_", "1__0"] {
            assert!(coordinate_filter(&text(&[("map_index", invalid)])).is_none());
        }
        // Python `int()` on JSON numbers/bools truncates and accepts `True` as 1.
        assert!(matches!(
            coordinate_filter(&values(&[("map_index", serde_json::json!(2.9))])),
            Some(CoordinateFilter::PublicIndex(2))
        ));
        assert!(matches!(
            coordinate_filter(&values(&[("map_index", serde_json::json!(true))])),
            Some(CoordinateFilter::PublicIndex(1))
        ));
        assert!(coordinate_filter(&values(&[("map_index", Value::Null)])).is_none());
        let id = Uuid::parse_str("00000000-0000-4000-8000-000000000001").expect("uuid");
        assert!(matches!(
            coordinate_filter(&text(&[
                ("region_id", "00000000-0000-4000-8000-000000000001"),
                ("region_index", "3")
            ])),
            Some(CoordinateFilter::Region(region, Some(3))) if region == id
        ));
        assert!(matches!(
            coordinate_filter(&text(&[(
                "region_id",
                "00000000-0000-4000-8000-000000000001"
            )])),
            Some(CoordinateFilter::Region(_, None))
        ));
        // `UUID()` does not trim whitespace but ignores hyphens and optional braces/URN prefix.
        assert!(
            coordinate_filter(&text(&[(
                "region_id",
                " 00000000-0000-4000-8000-000000000001"
            )]))
            .is_none()
        );
        for shape in [
            "0000-0000-0000-4000-8000-000000000001",
            "{00000000-0000-4000-8000-000000000001}",
            "urn:uuid:00000000-0000-4000-8000-000000000001",
        ] {
            assert!(matches!(
                coordinate_filter(&text(&[("region_id", shape)])),
                Some(CoordinateFilter::Region(region, None)) if region == id
            ));
        }
        // `region_index` without `region_id` raises in `build_coordinate_filters`: no attempt.
        assert!(coordinate_filter(&text(&[("region_index", "3")])).is_none());
        assert!(coordinate_filter(&text(&[("region_id", "nope")])).is_none());
        // `int(params.get("map_index", -1))` is evaluated first even with valid region filters.
        assert!(
            coordinate_filter(&text(&[
                ("map_index", "x"),
                ("region_id", "00000000-0000-4000-8000-000000000001"),
                ("region_index", "0")
            ]))
            .is_none()
        );
        // An empty string or falsy JSON `region_id` falls back to the public map index.
        assert!(matches!(
            coordinate_filter(&text(&[("map_index", "2"), ("region_id", "")])),
            Some(CoordinateFilter::PublicIndex(2))
        ));
        assert!(matches!(
            coordinate_filter(&values(&[
                ("map_index", serde_json::json!(2)),
                ("region_id", serde_json::json!(0))
            ])),
            Some(CoordinateFilter::PublicIndex(2))
        ));
        // A JSON null `region_index` is omitted like Python `None`; an empty string fails `int()`.
        assert!(matches!(
            coordinate_filter(&values(&[
                ("map_index", serde_json::json!(2)),
                ("region_id", Value::Null),
                ("region_index", Value::Null)
            ])),
            Some(CoordinateFilter::PublicIndex(2))
        ));
        assert!(matches!(
            coordinate_filter(&values(&[
                (
                    "region_id",
                    serde_json::json!("00000000-0000-4000-8000-000000000001")
                ),
                ("region_index", Value::Null)
            ])),
            Some(CoordinateFilter::Region(_, None))
        ));
        assert!(coordinate_filter(&text(&[("map_index", "2"), ("region_index", "")])).is_none());
    }

    #[test]
    fn scope_value_truthiness_matches_python() {
        let scope = |pairs: &[(&str, Value)]| -> HashMap<String, Value> {
            pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.clone()))
                .collect()
        };
        let dag_run = ("dag_run_id", serde_json::json!("path_run"));
        assert_eq!(
            pick_run_id(&scope(&[dag_run.clone(), ("run_id", serde_json::json!(0))])),
            Some("path_run".to_string())
        );
        assert_eq!(
            pick_run_id(&scope(&[
                ("dag_run_id", serde_json::json!("path_run")),
                ("run_id", serde_json::json!(""))
            ])),
            Some("path_run".to_string())
        );
        assert_eq!(
            pick_run_id(&scope(&[
                ("dag_run_id", serde_json::json!("path_run")),
                ("run_id", Value::Null)
            ])),
            Some("path_run".to_string())
        );
        assert_eq!(
            pick_run_id(&scope(&[
                ("dag_run_id", serde_json::json!("path_run")),
                ("run_id", serde_json::json!("body_run"))
            ])),
            Some("body_run".to_string())
        );
        assert_eq!(
            pick_run_id(&scope(&[("run_id", serde_json::json!(5))])),
            Some("5".to_string())
        );
    }

    #[test]
    fn team_names_use_the_reference_pattern() {
        assert!(valid_team_name("team_a"));
        assert!(valid_team_name("a-b_1"));
        assert!(!valid_team_name("ab"));
        assert!(!valid_team_name("Team_a"));
        assert!(!valid_team_name("team__a"));
        assert!(!valid_team_name(&"a".repeat(51)));
    }

    #[test]
    fn action_params_merge_query_path_and_body_in_order() {
        let path = HashMap::from([
            ("dag_id".to_string(), "dag".to_string()),
            ("map_index".to_string(), "1".to_string()),
        ]);
        let body = parse_body(br#"{"map_index":2.5,"region_id":null,"flag":true,"note":"n"}"#)
            .expect("body");
        let params = action_params("map_index=0&limit=2", &path, Some(&body));
        assert_eq!(params.get("map_index"), Some(&serde_json::json!(2.5)));
        assert_eq!(params.get("region_id"), Some(&Value::Null));
        assert_eq!(params.get("flag"), Some(&serde_json::json!(true)));
        assert_eq!(params.get("dag_id"), Some(&serde_json::json!("dag")));
        assert_eq!(params.get("limit"), Some(&serde_json::json!("2")));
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

        let (extra, _) = masked_extra(
            "patch_connection_dummy",
            "",
            &HashMap::new(),
            Some(
                &parse_body(
                    br#"{"kube_config":"secret","kubeConfigPath":"/k","routingKey":"rk","extra__aws__app_key":"ak","oauth":"o"}"#,
                )
                .expect("body"),
            ),
        );
        assert_eq!(extra["kube_config"], Value::String(MASK.into()));
        assert_eq!(extra["kubeConfigPath"], Value::String("/k".into()));
        assert_eq!(extra["routingKey"], Value::String(MASK.into()));
        assert_eq!(extra["extra__aws__app_key"], Value::String(MASK.into()));
        assert_eq!(extra["oauth"], Value::String(MASK.into()));

        let (extra, _) = masked_extra(
            "patch_dag_dummy",
            "",
            &HashMap::new(),
            Some(
                &parse_body(
                    br#"{"keytab":"kt","kube_config_path":"/k","service_principal_oauth":"x","credential":"c"}"#,
                )
                .expect("body"),
            ),
        );
        assert_eq!(extra["keytab"], Value::String(MASK.into()));
        assert_eq!(extra["credential"], Value::String(MASK.into()));
        assert_eq!(extra["kube_config_path"], Value::String("/k".into()));
        assert_eq!(extra["service_principal_oauth"], Value::String("x".into()));
    }

    #[test]
    fn bulk_audit_extra_masks_nested_entities() {
        let body = parse_body(
            br#"{"actions":[{"action":"create","entities":[{"key":"k","value":"hunter2"}]}]}"#,
        )
        .expect("body");
        let (extra, _) = masked_extra("bulk_variables", "", &HashMap::new(), Some(&body));
        assert_eq!(
            extra["actions"][0]["entities"][0]["value"],
            Value::String(MASK.into())
        );
        let body = parse_body(
            br#"{"actions":[{"action":"update","entities":[{"connection_id":"c","conn_type":"http","password":"hunter2","extra":"{\"nested\":{\"secret\":\"s\"}}"}]}]}"#,
        )
        .expect("body");
        let (extra, _) = masked_extra("bulk_connections", "", &HashMap::new(), Some(&body));
        let entity = &extra["actions"][0]["entities"][0];
        assert_eq!(entity["password"], Value::String(MASK.into()));
        assert_eq!(entity["extra"], serde_json::json!({"nested": MASK}));
    }

    #[test]
    fn dag_team_cache_has_a_ceiling() {
        let ttl = std::time::Duration::from_secs(30);
        let now = std::time::Instant::now();
        let mut cache: TeamEntries = ["a", "b"]
            .into_iter()
            .map(|id| (id.to_string(), (now, None)))
            .collect();
        trim_team_cache(&mut cache, ttl, 3);
        assert_eq!(cache.len(), 2);
        trim_team_cache(&mut cache, ttl, 2);
        assert!(cache.is_empty());
    }

    #[test]
    fn dag_team_cache_keeps_the_first_value() {
        let dag = "test-team-cache-dag";
        assert_eq!(cached_dag_team(dag), None);
        assert_eq!(
            store_dag_team(dag, Some("team_a".into())),
            Some("team_a".into())
        );
        assert_eq!(cached_dag_team(dag), Some(Some("team_a".into())));
        assert_eq!(
            store_dag_team(dag, Some("team_b".into())),
            Some("team_a".into())
        );
        assert_eq!(cached_dag_team(dag), Some(Some("team_a".into())));
        let expired_dag = "test-team-cache-expired-dag";
        team_cache().lock().expect("cache").insert(
            expired_dag.to_string(),
            (
                std::time::Instant::now() - std::time::Duration::from_secs(60),
                Some("team_old".into()),
            ),
        );
        assert_eq!(
            store_dag_team(expired_dag, Some("team_new".into())),
            Some("team_new".into())
        );
        assert_eq!(cached_dag_team(expired_dag), Some(Some("team_new".into())));
    }
}
