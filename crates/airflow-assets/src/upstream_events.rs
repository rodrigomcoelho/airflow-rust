//! `GET /dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents`.
//!
//! Sources: `core_api/routes/public/dag_run.py:275-320` (the join through `dagrun_asset_event`,
//! order by event id, the 404), `core_api/services/public/assets.py:31-71` (the readable-Dag
//! narrowing and the triggering flag) and `core_api/datamodels/assets.py:181-230` (field order).

use std::collections::HashSet;

use chrono::{DateTime, TimeZone, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};

use crate::port::{is_readable, isoformat_z_opt};

/// The event columns the serializer reads, shared by the per-run and the filtered list routes.
const EVENT_COLUMNS: &str = r#"e.id, e.asset_id, a.uri, a.name, a."group", e.extra,
       e.source_task_id, e.source_dag_id, e.source_run_id, e.source_map_index,
       e.source_task_instance_id::text as source_task_instance_id,
       ti.region_id::text as source_region_id, ti.region_index as source_region_index,
       e.timestamp, e.partition_key"#;

#[derive(Debug, Serialize)]
pub struct DagRunRef {
    pub run_id: String,
    pub dag_id: String,
    pub logical_date: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub state: String,
    pub data_interval_start: Option<String>,
    pub data_interval_end: Option<String>,
    pub partition_key: Option<String>,
    pub triggering: bool,
}

#[derive(Debug, Serialize)]
pub struct AssetEvent {
    pub id: i32,
    pub asset_id: i32,
    pub uri: Option<String>,
    pub name: Option<String>,
    pub group: Option<String>,
    pub extra: Option<Value>,
    pub source_task_id: Option<String>,
    pub source_dag_id: Option<String>,
    pub source_run_id: Option<String>,
    pub source_map_index: i32,
    pub source_task_instance_id: Option<String>,
    pub source_region_id: Option<String>,
    pub source_region_index: Option<i32>,
    pub created_dagruns: Vec<DagRunRef>,
    pub timestamp: String,
    pub partition_key: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Collection {
    pub asset_events: Vec<AssetEvent>,
    pub total_entries: i64,
}

impl Collection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("AssetEventCollection always serialises")
    }
}

pub fn missing_run(dag_id: &str, run_id: &str) -> String {
    serde_json::json!({
        "detail": format!("The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found")
    })
    .to_string()
}

fn run_ref(row: &sqlx::postgres::PgRow, triggering: bool) -> Result<DagRunRef, sqlx::Error> {
    Ok(DagRunRef {
        run_id: row.try_get("run_id")?,
        dag_id: row.try_get("dag_id")?,
        logical_date: isoformat_z_opt(row.try_get("logical_date")?),
        start_date: isoformat_z_opt(row.try_get("start_date")?),
        end_date: isoformat_z_opt(row.try_get("end_date")?),
        state: row
            .try_get::<Option<String>, _>("state")?
            .unwrap_or_default(),
        data_interval_start: isoformat_z_opt(row.try_get("data_interval_start")?),
        data_interval_end: isoformat_z_opt(row.try_get("data_interval_end")?),
        partition_key: row.try_get("partition_key")?,
        triggering,
    })
}

/// The event that triggered each run of the given events' created runs: the most recent consumed
/// event by `(timestamp, id)` (`common/db/assets.py:80-116`).
pub(crate) async fn triggering_events(
    pool: &PgPool,
    run_ids: &[i32],
) -> Result<std::collections::HashMap<i32, i32>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select d.dag_run_id, d.event_id
          from dagrun_asset_event d
          join asset_event e on e.id = d.event_id
         where d.dag_run_id = any($1)
           and not exists (
               select 1 from dagrun_asset_event other
                 join asset_event oe on oe.id = other.event_id
                where other.dag_run_id = d.dag_run_id
                  and (oe.timestamp, oe.id) > (e.timestamp, e.id)
           )
        "#,
    )
    .bind(run_ids)
    .fetch_all(pool)
    .await?;
    let mut map = std::collections::HashMap::new();
    for row in &rows {
        map.insert(row.try_get("dag_run_id")?, row.try_get("event_id")?);
    }
    Ok(map)
}

/// `readable_dags` is `None` for the global `DAGs` read; see [`asset_events`].
pub async fn upstream_events(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Option<Collection>, sqlx::Error> {
    let run_pk: Option<i32> =
        sqlx::query_scalar("select id from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    let Some(run_pk) = run_pk else {
        return Ok(None);
    };
    let mut query = QueryBuilder::new(format!(
        "select {EVENT_COLUMNS} from asset_event e \
         join dagrun_asset_event d on d.event_id = e.id \
         left join asset a on a.id = e.asset_id \
         left join task_instance ti on ti.id = e.source_task_instance_id \
         where d.dag_run_id = "
    ));
    query.push_bind(run_pk);
    push_readable(&mut query, readable_dags);
    query.push(" order by e.id");
    let rows = query.build().fetch_all(pool).await?;
    let asset_events = finish(pool, &rows, readable_dags).await?;
    Ok(Some(Collection {
        total_entries: asset_events.len() as i64,
        asset_events,
    }))
}

/// `PermittedAssetEventFilter` (`core_api/security.py:341-355`): events of the readable Dags, plus
/// the ones without a source Dag (created through the API or by a watcher).
fn push_readable(qb: &mut QueryBuilder<Postgres>, readable_dags: Option<&HashSet<String>>) {
    if let Some(ids) = readable_dags {
        qb.push(" and (e.source_dag_id is null or e.source_dag_id = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push("))");
    }
}

/// Serialize event rows: their created runs (ordered by PK, readable Dags only) and the triggering
/// flag.
async fn finish(
    pool: &PgPool,
    rows: &[sqlx::postgres::PgRow],
    readable_dags: Option<&HashSet<String>>,
) -> Result<Vec<AssetEvent>, sqlx::Error> {
    let mut created_pks: Vec<i32> = Vec::new();
    let mut created_by_event: std::collections::HashMap<i32, Vec<sqlx::postgres::PgRow>> =
        std::collections::HashMap::new();
    for event in rows {
        let event_id: i32 = event.try_get("id")?;
        let created = sqlx::query(
            r#"
            select dr.id, dr.dag_id, dr.run_id, dr.logical_date, dr.start_date, dr.end_date,
                   dr.state, dr.data_interval_start, dr.data_interval_end, dr.partition_key
              from dagrun_asset_event d
              join dag_run dr on dr.id = d.dag_run_id
             where d.event_id = $1
             order by dr.id
            "#,
        )
        .bind(event_id)
        .fetch_all(pool)
        .await?;
        let mut runs = Vec::with_capacity(created.len());
        for run in created {
            if is_readable(readable_dags, run.try_get("dag_id")?) {
                created_pks.push(run.try_get("id")?);
                runs.push(run);
            }
        }
        created_by_event.insert(event_id, runs);
    }
    created_pks.sort_unstable();
    created_pks.dedup();
    let triggering = triggering_events(pool, &created_pks).await?;
    let mut asset_events = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i32 = row.try_get("id")?;
        let mut created_dagruns = Vec::new();
        for created in created_by_event.get(&id).into_iter().flatten() {
            let pk: i32 = created.try_get("id")?;
            created_dagruns.push(run_ref(created, triggering.get(&pk) == Some(&id))?);
        }
        asset_events.push(AssetEvent {
            id,
            asset_id: row.try_get("asset_id")?,
            uri: row.try_get("uri")?,
            name: row.try_get("name")?,
            group: row.try_get("group")?,
            extra: row.try_get("extra")?,
            source_task_id: row.try_get("source_task_id")?,
            source_dag_id: row.try_get("source_dag_id")?,
            source_run_id: row.try_get("source_run_id")?,
            source_map_index: row.try_get("source_map_index")?,
            source_task_instance_id: row.try_get("source_task_instance_id")?,
            source_region_id: row.try_get("source_region_id")?,
            source_region_index: row.try_get("source_region_index")?,
            created_dagruns,
            timestamp: isoformat_z_opt(row.try_get::<Option<DateTime<Utc>>, _>("timestamp")?)
                .unwrap_or_default(),
            partition_key: row.try_get("partition_key")?,
        });
    }
    Ok(asset_events)
}

pub struct Params {
    pub source_dag_id: Option<String>,
    pub source_run_id: Option<String>,
    pub source_task_id: Option<String>,
    pub source_task_instance_id: Option<String>,
    pub source_map_index: Option<i64>,
    pub asset_id: Option<i64>,
    pub partition_key: Option<String>,
    pub partition_key_regexp: Option<String>,
    pub name_pattern: Option<String>,
    pub name_prefix_pattern: Option<String>,
    pub extra: Vec<(String, String)>,
    pub timestamp_gte: Option<DateTime<Utc>>,
    pub timestamp_gt: Option<DateTime<Utc>>,
    pub timestamp_lte: Option<DateTime<Utc>>,
    pub timestamp_lt: Option<DateTime<Utc>>,
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(String, bool)>,
}

pub struct QueryError {
    pub status: u16,
    pub body: String,
}

fn query_value(query: &str, name: &str) -> Option<String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (crate::port::percent_decode(key) == name).then(|| crate::port::percent_decode(value))
        })
        .next_back()
}

fn query_number(name: &str, value: &str) -> Result<i64, QueryError> {
    let parsed = value.parse::<i128>().map_err(|_| QueryError {
        status: 422,
        body: serde_json::json!({
            "detail": [{
                "type": "int_parsing",
                "loc": ["query", name],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": value,
            }]
        })
        .to_string(),
    })?;
    if parsed < 0 {
        return Err(QueryError {
            status: 422,
            body: serde_json::json!({
                "detail": [{
                    "type": "greater_than_equal",
                    "loc": ["query", name],
                    "msg": "Input should be greater than or equal to 0",
                    "input": value,
                    "ctx": {"ge": 0},
                }]
            })
            .to_string(),
        });
    }
    Ok(parsed.min(i64::MAX as i128) as i64)
}

/// `FilterParam[int | None]`: any signed integer, no lower bound.
fn query_int(name: &str, value: &str) -> Result<i64, QueryError> {
    value.parse::<i64>().map_err(|_| QueryError {
        status: 422,
        body: serde_json::json!({
            "detail": [{
                "type": "int_parsing",
                "loc": ["query", name],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": value,
            }]
        })
        .to_string(),
    })
}

/// The UUID forms the reference's pydantic field accepts that this port answers natively (the
/// canonical hyphenated form and 32 bare hex digits); any other form stays on the proxy.
fn is_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    let canonical = bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                *byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        });
    canonical || (bytes.len() == 32 && bytes.iter().all(u8::is_ascii_hexdigit))
}

/// The datetime forms the reference's pydantic field accepts that this port answers natively; any
/// other form stays on the proxy (`asset_events_supported`).
fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(value) {
        return Some(parsed.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(value, format) {
            return Some(Utc.from_utc_datetime(&naive));
        }
    }
    None
}

fn query_datetime(name: &str, value: &str) -> Result<DateTime<Utc>, QueryError> {
    parse_datetime(value).ok_or_else(|| QueryError {
        status: 422,
        body: serde_json::json!({
            "detail": [{
                "type": "datetime_parsing",
                "loc": ["query", name],
                "msg": "Input should be a valid datetime, input is too short",
                "input": value,
            }]
        })
        .to_string(),
    })
}

/// `extra` is a repeated `key=value` pair (`common/parameters/filter.py:69-90`).
fn query_extra(query: &str) -> Result<Vec<(String, String)>, QueryError> {
    let mut pairs = Vec::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if crate::port::percent_decode(key) != "extra" {
            continue;
        }
        let value = crate::port::percent_decode(value);
        let Some((key, value)) = value.split_once('=') else {
            return Err(QueryError {
                status: 422,
                body: serde_json::json!({
                    "detail": format!(
                        "Invalid extra parameter format: '{value}'. Expected 'key=value'."
                    )
                })
                .to_string(),
            });
        };
        pairs.push((key.to_string(), value.to_string()));
    }
    Ok(pairs)
}

const ORDER_FIELDS: [&str; 5] = [
    "source_task_id",
    "source_dag_id",
    "source_run_id",
    "source_map_index",
    "timestamp",
];

/// The query parameters `GET /assets/events` answers natively (`routes/public/assets.py:298-345`).
/// Keys the route does not declare are ignored, as FastAPI does. Values pydantic would reject
/// (UUID, datetime) stay on the proxy so the reference's 422 body is the one returned, and so does
/// a regexp whose Python `re.compile` answer [`plain_regexp`] cannot vouch for.
pub fn asset_events_supported(query: &str) -> bool {
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = crate::port::percent_decode(key);
        let value = crate::port::percent_decode(value);
        let parsed = match key.as_str() {
            "source_task_instance_id" => is_uuid(&value),
            "timestamp_gte" | "timestamp_gt" | "timestamp_lte" | "timestamp_lt" => {
                parse_datetime(&value).is_some()
            }
            "partition_key_regexp_pattern" => plain_regexp(&value),
            _ => true,
        };
        if !parsed {
            return false;
        }
    }
    true
}

/// Whether the pattern is in the subset that Python's `re.compile` and PostgreSQL both accept:
/// literals, `.`, anchors, `|`, `(...)`, `(?:...)`, simple classes, punctuation and `\d \s \w`
/// escapes, and single quantifiers. The reference validates with Python and matches in the database,
/// so inside this subset the answer needs no Python.
fn plain_regexp(pattern: &str) -> bool {
    let mut chars = pattern.chars().peekable();
    let (mut depth, mut atom) = (0usize, false);
    while let Some(c) = chars.next() {
        atom = match c {
            '\\' => match chars.next() {
                Some(e) if e.is_ascii_punctuation() || "dswDSW".contains(e) => true,
                _ => return false,
            },
            '[' => {
                if !plain_class(&mut chars) {
                    return false;
                }
                true
            }
            '(' => {
                if chars.next_if_eq(&'?').is_some() && chars.next() != Some(':') {
                    return false;
                }
                depth += 1;
                false
            }
            ')' => {
                if depth == 0 {
                    return false;
                }
                depth -= 1;
                true
            }
            '|' | '^' | '$' => false,
            '*' | '+' | '?' | '{' => {
                if !atom || (c == '{' && !plain_bounds(&mut chars)) {
                    return false;
                }
                chars.next_if_eq(&'?');
                false
            }
            ']' | '}' => return false,
            _ => true,
        };
    }
    depth == 0
}

/// The rest of a `[...]` class. A `-` is a range between two literals, or first or last.
fn plain_class(chars: &mut std::iter::Peekable<std::str::Chars>) -> bool {
    chars.next_if_eq(&'^');
    // The literal that may start a range.
    let (mut low, mut first) = (None, true);
    while let Some(c) = chars.next() {
        match c {
            ']' => return !first,
            '[' => return false,
            '\\' => {
                match chars.next() {
                    Some(e) if e.is_ascii_punctuation() || "dsw".contains(e) => {}
                    _ => return false,
                }
                low = None;
            }
            '-' if !first && chars.peek() != Some(&']') => match (low.take(), chars.next()) {
                (Some(low), Some(high)) if !"\\[]-".contains(high) && low <= high => {}
                _ => return false,
            },
            c => low = Some(c),
        }
        first = false;
    }
    false
}

/// The rest of `{m}`, `{m,}` or `{m,n}`, up to PostgreSQL's 255.
fn plain_bounds(chars: &mut std::iter::Peekable<std::str::Chars>) -> bool {
    let mut body = String::new();
    loop {
        match chars.next() {
            Some('}') => break,
            Some(c) => body.push(c),
            None => return false,
        }
    }
    let bound = |text: &str| {
        (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
            .then(|| text.parse::<u8>().ok())
            .flatten()
    };
    match body.split_once(',') {
        None => bound(&body).is_some(),
        Some((low, "")) => bound(low).is_some(),
        Some((low, high)) => matches!((bound(low), bound(high)), (Some(l), Some(h)) if l <= h),
    }
}

/// `[api] regexp_query_timeout` in milliseconds; `None` leaves regexp filters disabled.
fn regexp_timeout_millis() -> Option<i64> {
    airflow_config::get("api", "regexp_query_timeout")
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|seconds| *seconds > 0.0)
        .map(|seconds| (seconds * 1000.0).max(1.0) as i64)
}

pub fn parse(query: &str) -> Result<Params, QueryError> {
    // The reference refuses in the parameter's dependency, before any other check.
    let partition_key_regexp = query_value(query, "partition_key_regexp_pattern");
    if partition_key_regexp.is_some() && regexp_timeout_millis().is_none() {
        return Err(QueryError {
            status: 400,
            body: serde_json::json!({
                "detail": "Regexp query filters are disabled. Set [api] regexp_query_timeout to a positive number of seconds to enable them."
            })
            .to_string(),
        });
    }
    let mut order = Vec::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if crate::port::percent_decode(key) == "order_by" {
            for requested in crate::port::percent_decode(value).split(',') {
                let requested = requested.trim();
                let (name, descending) = match requested.strip_prefix('-') {
                    Some(rest) => (rest, true),
                    None => (requested, false),
                };
                if !ORDER_FIELDS.contains(&name) {
                    return Err(QueryError {
                        status: 400,
                        body: serde_json::json!({
                            "detail": format!(
                                "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                            )
                        })
                        .to_string(),
                    });
                }
                order.push((name.to_string(), descending));
            }
        }
    }
    let limit = match query_value(query, "limit") {
        Some(value) => query_number("limit", &value)?.min(100),
        None => 50,
    };
    let offset = match query_value(query, "offset") {
        Some(value) => query_number("offset", &value)?,
        None => 0,
    };
    let source_task_instance_id = match query_value(query, "source_task_instance_id") {
        Some(value) if is_uuid(&value) => Some(value),
        Some(value) => {
            return Err(QueryError {
                status: 422,
                body: serde_json::json!({
                    "detail": [{
                        "type": "uuid_parsing",
                        "loc": ["query", "source_task_instance_id"],
                        "msg": "Input should be a valid UUID",
                        "input": value,
                    }]
                })
                .to_string(),
            });
        }
        None => None,
    };
    let datetime = |name: &str| match query_value(query, name) {
        Some(value) => query_datetime(name, &value).map(Some),
        None => Ok(None),
    };
    Ok(Params {
        source_dag_id: query_value(query, "source_dag_id"),
        source_run_id: query_value(query, "source_run_id"),
        source_task_id: query_value(query, "source_task_id"),
        source_task_instance_id,
        source_map_index: match query_value(query, "source_map_index") {
            Some(value) => Some(query_int("source_map_index", &value)?),
            None => None,
        },
        asset_id: match query_value(query, "asset_id") {
            Some(value) => Some(query_int("asset_id", &value)?),
            None => None,
        },
        partition_key: query_value(query, "partition_key"),
        partition_key_regexp,
        name_pattern: query_value(query, "name_pattern"),
        name_prefix_pattern: query_value(query, "name_prefix_pattern"),
        extra: query_extra(query)?,
        timestamp_gte: datetime("timestamp_gte")?,
        timestamp_gt: datetime("timestamp_gt")?,
        timestamp_lte: datetime("timestamp_lte")?,
        timestamp_lt: datetime("timestamp_lt")?,
        limit,
        offset,
        order,
    })
}

fn order_clause(order: &[(String, bool)]) -> String {
    let mut clauses: Vec<String> = if order.is_empty() {
        vec!["e.timestamp asc".to_string()]
    } else {
        order
            .iter()
            .map(|(name, descending)| {
                format!("e.{name} {}", if *descending { "desc" } else { "asc" })
            })
            .collect()
    };
    if !order.iter().any(|(name, _)| name == "id") {
        let descending = order.first().is_some_and(|(_, descending)| *descending);
        clauses.push(format!("e.id {}", if descending { "desc" } else { "asc" }));
    }
    clauses.join(", ")
}

/// `_SearchParam` (`common/parameters/search.py:160-192`): `|` splits into an OR of `ILIKE`
/// substrings, and an exact `~` means "match everything".
fn push_name_pattern(qb: &mut QueryBuilder<Postgres>, value: &str) {
    let value = if value == "~" { "%" } else { value };
    let terms = or_terms(value);
    if terms.is_empty() {
        qb.push(" and a.name ILIKE ")
            .push_bind(format!("%{value}%"));
        return;
    }
    qb.push(" and (");
    for (index, term) in terms.iter().enumerate() {
        if index > 0 {
            qb.push(" or ");
        }
        qb.push("a.name ILIKE ").push_bind(format!("%{term}%"));
    }
    qb.push(")");
}

fn or_terms(value: &str) -> Vec<String> {
    if !value.contains('|') {
        return Vec::new();
    }
    value
        .split('|')
        .map(str::trim)
        .filter(|term| !term.is_empty())
        .map(str::to_string)
        .collect()
}

/// `_PrefixPatternParam` (`common/parameters/search.py:34-152`): the trailing non-alphanumeric
/// characters are dropped, the range is `>= lower` and `< bumped(lower)`, and `substr` narrows the
/// widened range back. An exact `~` matches every non-null name.
fn push_prefix_pattern(qb: &mut QueryBuilder<Postgres>, value: &str) {
    let value = if value == "~" { "" } else { value };
    let terms = or_terms(value);
    if terms.is_empty() {
        qb.push(" and ");
        push_prefix_clause(qb, value);
        return;
    }
    qb.push(" and (");
    for (index, term) in terms.iter().enumerate() {
        if index > 0 {
            qb.push(" or ");
        }
        push_prefix_clause(qb, term);
    }
    qb.push(")");
}

fn push_prefix_clause(qb: &mut QueryBuilder<Postgres>, term: &str) {
    let lower: String = term
        .trim_end_matches(|character: char| !character.is_alphanumeric())
        .to_string();
    if lower.is_empty() {
        qb.push("a.name is not null");
        return;
    }
    qb.push("(a.name >= ").push_bind(lower.clone());
    if let Some(upper) = prefix_upper(&lower) {
        qb.push(" and a.name < ").push_bind(upper);
    }
    qb.push(" and substr(a.name, 1, ")
        .push_bind(lower.chars().count() as i32)
        .push(") = ")
        .push_bind(lower)
        .push(")");
}

/// `_prefix_range_upper`: bump the last alphanumeric character, dropping it while the bump leaves
/// the alphanumeric range (`"a9"` yields `"b"`, `"z"` yields none).
fn prefix_upper(term: &str) -> Option<String> {
    let mut chars: Vec<char> = term.chars().collect();
    loop {
        let last = *chars.last()?;
        let Some(bumped) = (last as u32).checked_add(1).and_then(char::from_u32) else {
            chars.pop();
            continue;
        };
        if !bumped.is_alphanumeric() {
            chars.pop();
            continue;
        }
        let mut out: String = chars[..chars.len() - 1].iter().collect();
        out.push(bumped);
        return Some(out);
    }
}

fn push_filters(qb: &mut QueryBuilder<Postgres>, params: &Params) {
    if let Some(value) = &params.source_dag_id {
        qb.push(" and e.source_dag_id = ").push_bind(value.clone());
    }
    if let Some(value) = &params.source_run_id {
        qb.push(" and e.source_run_id = ").push_bind(value.clone());
    }
    if let Some(value) = &params.source_task_id {
        qb.push(" and e.source_task_id = ").push_bind(value.clone());
    }
    if let Some(value) = &params.source_task_instance_id {
        qb.push(" and e.source_task_instance_id = ")
            .push_bind(value.clone())
            .push("::uuid");
    }
    if let Some(value) = params.source_map_index {
        qb.push(" and e.source_map_index = ").push_bind(value);
    }
    if let Some(value) = params.asset_id {
        qb.push(" and e.asset_id = ").push_bind(value);
    }
    if let Some(value) = &params.partition_key {
        qb.push(" and e.partition_key = ").push_bind(value.clone());
    }
    if let Some(value) = &params.partition_key_regexp {
        qb.push(" and e.partition_key ~ ").push_bind(value.clone());
    }
    if let Some(value) = &params.name_pattern {
        push_name_pattern(qb, value);
    }
    if let Some(value) = &params.name_prefix_pattern {
        push_prefix_pattern(qb, value);
    }
    if !params.extra.is_empty() {
        let map: serde_json::Map<String, Value> = params
            .extra
            .iter()
            .map(|(key, value)| (key.clone(), Value::String(value.clone())))
            .collect();
        qb.push(" and e.extra::jsonb @> ")
            .push_bind(sqlx::types::Json(Value::Object(map)));
    }
    if let Some(value) = params.timestamp_gte {
        qb.push(" and e.timestamp >= ").push_bind(value);
    }
    if let Some(value) = params.timestamp_gt {
        qb.push(" and e.timestamp > ").push_bind(value);
    }
    if let Some(value) = params.timestamp_lte {
        qb.push(" and e.timestamp <= ").push_bind(value);
    }
    if let Some(value) = params.timestamp_lt {
        qb.push(" and e.timestamp < ").push_bind(value);
    }
}

/// The filtered event list. `readable_dags` narrows the rows, the total and the created runs;
/// `None` is the global `DAGs` read.
pub async fn asset_events(
    pool: &PgPool,
    params: &Params,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Collection, sqlx::Error> {
    let mut count = QueryBuilder::new(
        "select count(*) from asset_event e left join asset a on a.id = e.asset_id where true",
    );
    push_filters(&mut count, params);
    push_readable(&mut count, readable_dags);
    // The regexp engine runs in the database, so its runtime is bounded or it is a ReDoS
    // (`apply_regex_query_timeout`).
    let mut tx = pool.begin().await?;
    if params.partition_key_regexp.is_some()
        && let Some(millis) = regexp_timeout_millis()
    {
        sqlx::query("select set_config('statement_timeout', $1, true)")
            .bind(format!("{millis}ms"))
            .execute(&mut *tx)
            .await?;
    }
    let total_entries: i64 = count.build_query_scalar().fetch_one(&mut *tx).await?;

    let mut list = QueryBuilder::new(format!(
        "select {EVENT_COLUMNS} from asset_event e left join asset a on a.id = e.asset_id \
         left join task_instance ti on ti.id = e.source_task_instance_id where true"
    ));
    push_filters(&mut list, params);
    push_readable(&mut list, readable_dags);
    list.push(" order by ")
        .push(order_clause(&params.order))
        .push(" limit ")
        .push_bind(params.limit)
        .push(" offset ")
        .push_bind(params.offset);
    let rows = list.build().fetch_all(&mut *tx).await?;
    tx.commit().await?;
    let asset_events = finish(pool, &rows, readable_dags).await?;
    Ok(Collection {
        total_entries,
        asset_events,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_and_match_all_name_filters_are_kept() {
        let params = parse("name_pattern=&name_prefix_pattern=~")
            .ok()
            .expect("valid params");
        assert_eq!(params.name_pattern.as_deref(), Some(""));
        assert_eq!(params.name_prefix_pattern.as_deref(), Some("~"));
        assert!(asset_events_supported(
            "name_pattern=&name_prefix_pattern=~"
        ));

        let params = parse("name_prefix_pattern=").ok().expect("valid params");
        assert_eq!(params.name_prefix_pattern.as_deref(), Some(""));
    }

    #[test]
    fn only_patterns_python_also_accepts_are_native() {
        for pattern in [
            "",
            "2026-11-19",
            "^p\\|.*$",
            "(?:a|b)+?c{2,3}",
            "[^a-z0-9_-]\\d*",
            "[-a]",
        ] {
            assert!(plain_regexp(pattern), "{pattern}");
        }
        for pattern in [
            "(",
            ")",
            "*a",
            "a**",
            "a*+",
            "(?P<n>a)",
            "(?i)a",
            "\\",
            "\\1",
            "\\m",
            "[",
            "[]",
            "[z-a]",
            "[a-c-e]",
            "[\\d-z]",
            "[[:alpha:]]",
            "a{3,2}",
            "a{256}",
            "a{",
            "^*",
        ] {
            assert!(!plain_regexp(pattern), "{pattern}");
        }
        assert!(asset_events_supported(
            "partition_key_regexp_pattern=%5Ep&unknown=1"
        ));
        assert!(!asset_events_supported("partition_key_regexp_pattern=%28"));
    }
}
