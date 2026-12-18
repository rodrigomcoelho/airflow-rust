//! `GET …/taskInstances/{task_id}/xcomEntries`.
//!
//! Source: `core_api/routes/public/xcom.py:74,180-200` (prefix, limit/offset, no `order_by`) and
//! the `XComCollectionResponse` datamodel. The list does not include `value`; only the detail does.
//!
//! `task_display_name` lives in the serialized Dag (`data->'dag'->'tasks'[*]->'__var'`); it falls
//! back to `task_id`, which is what the serialized form stores when the names are equal.

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::dag_list::{ListError, ListParams, parse_params_query, validation_error};
use crate::query::{bool_parsing, bool_value, last as query_last, pairs as query_pairs};
use crate::stringify;
use crate::task_scope::SENTINEL;

const ORDER_FIELDS: [&str; 0] = [];

/// The query keys the native list applies; anything else defers to the reference.
pub(crate) const APPLIED_KEYS: &[&str] = &["limit", "offset", "map_index", "exclude_internal_keys"];

/// `LOOP_XCOM_PREFIX` (`models/dynamic_region.py:56`).
const LOOP_XCOM_PREFIX: &str = "_airflow_loop_";

/// `public_map_index_expression` over the list query's `task_instance t` alias.
const PUBLIC_MAP_INDEX: &str = "(case when t.region_id = '00000000-0000-0000-0000-000000000000'::uuid \
     or exists (select 1 from dynamic_region r where r.id = t.region_id and r.node_id = t.task_id) \
     then t.region_index else -1 end)";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct XcomDetailOptions {
    pub deserialize: bool,
    pub stringify: bool,
}

#[derive(Debug)]
pub struct XcomListParams {
    pub list: ListParams,
    pub map_index: Option<i32>,
    pub exclude_internal_keys: bool,
}

#[derive(Debug, Serialize)]
pub struct XcomEntry {
    pub key: String,
    pub timestamp: Option<String>,
    pub logical_date: Option<String>,
    pub map_index: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_index: Option<i32>,
    pub task_id: String,
    pub dag_id: String,
    pub run_id: String,
    pub dag_display_name: String,
    pub task_display_name: String,
    pub run_after: Option<String>,
    pub team_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct XcomCollection {
    pub xcom_entries: Vec<XcomEntry>,
    pub total_entries: i64,
}

impl XcomCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("XcomCollection always serialises")
    }
}

pub fn parse_xcom_params(query: &str) -> Result<XcomListParams, ListError> {
    let parsed = parse_params_query(
        query,
        &ORDER_FIELDS,
        &["map_index", "exclude_internal_keys"],
    )?;
    let mut errors = parsed.validation;
    let pairs = query_pairs(query);
    let mut map_index = None;
    if let Some(raw) = query_last(&pairs, "map_index") {
        match raw.parse::<i32>() {
            Ok(value) if value >= -1 => map_index = Some(value),
            Ok(_) => errors.push(crate::query::greater_than_equal("map_index", raw, -1)),
            Err(_) => errors.push(crate::query::int_parsing("map_index", raw)),
        }
    }
    let exclude_internal_keys = match query_last(&pairs, "exclude_internal_keys") {
        None => false,
        Some(raw) => match bool_value(raw) {
            Some(value) => value,
            None => {
                errors.push(bool_parsing("exclude_internal_keys", raw));
                false
            }
        },
    };
    if !errors.is_empty() {
        return Err(validation_error(errors));
    }
    if let Some(name) = parsed.order_error {
        return Err(ListError::Disallowed(name));
    }
    Ok(XcomListParams {
        list: parsed.params,
        map_index,
        exclude_internal_keys,
    })
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

/// `~` is the match-all alias: omit that scope from the query.
fn xcom_scope<'a>(
    dag_id: &'a str,
    run_id: &'a str,
    task_id: &'a str,
) -> (Vec<String>, Vec<&'a str>) {
    let mut clauses = Vec::new();
    let mut binds = Vec::new();
    for (column, value) in [
        ("t.dag_id", (dag_id != "~").then_some(dag_id)),
        ("t.run_id", (run_id != "~").then_some(run_id)),
        ("t.task_id", (task_id != "~").then_some(task_id)),
    ] {
        if let Some(value) = value {
            binds.push(value);
            clauses.push(format!("{column} = ${}", binds.len()));
        }
    }
    (clauses, binds)
}

pub async fn entries(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    params: &XcomListParams,
) -> Result<XcomCollection, sqlx::Error> {
    let (mut clauses, scope_binds) = xcom_scope(dag_id, run_id, task_id);
    if params.map_index.is_some() {
        clauses.push(format!("{PUBLIC_MAP_INDEX} = ${}", scope_binds.len() + 1));
    }
    if params.exclude_internal_keys {
        clauses.push(format!(
            "left(x.key, {}) <> '{LOOP_XCOM_PREFIX}'",
            LOOP_XCOM_PREFIX.len()
        ));
    }
    let where_clause = if clauses.is_empty() {
        String::new()
    } else {
        format!("where {}", clauses.join(" and "))
    };
    let count_sql = format!(
        "select count(*) from xcom_v2 x join task_instance t on t.id = x.task_instance_id {where_clause}"
    );
    let mut count = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql));
    for value in &scope_binds {
        count = count.bind(*value);
    }
    if let Some(value) = params.map_index {
        count = count.bind(value);
    }
    let total_entries: i64 = count.fetch_one(pool).await?;

    let bind_count = scope_binds.len() + usize::from(params.map_index.is_some());
    let limit_at = bind_count + 1;
    let offset_at = bind_count + 2;
    let sql = format!(
        r#"
        select x.key, x.timestamp, dr.logical_date, {PUBLIC_MAP_INDEX} as map_index, t.task_id,
               t.dag_id, t.run_id,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               coalesce(
                   (select task->'__var'->>'task_display_name'
                    from serialized_dag sd, jsonb_array_elements(sd.data->'dag'->'tasks') as task
                    where sd.dag_id = t.dag_id
                      and task->'__var'->>'task_id' = t.task_id),
                   t.task_id
               ) as task_display_name,
               dr.run_after
        from xcom_v2 x
        join task_instance t on t.id = x.task_instance_id
        join dag_run dr on dr.dag_id = t.dag_id and dr.run_id = t.run_id
        join dag d on d.dag_id = t.dag_id
        {where_clause}
        order by t.dag_id, t.task_id, t.run_id, t.region_id, t.region_index, x.key, x.id
        limit ${limit_at} offset ${offset_at}
        "#
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for value in &scope_binds {
        query = query.bind(*value);
    }
    if let Some(value) = params.map_index {
        query = query.bind(value);
    }
    let rows = query
        .bind(params.list.limit)
        .bind(params.list.offset)
        .fetch_all(pool)
        .await?;

    let mut xcom_entries = Vec::with_capacity(rows.len());
    for row in &rows {
        xcom_entries.push(XcomEntry {
            key: row.try_get("key")?,
            timestamp: isoformat_z(row.try_get("timestamp")?),
            logical_date: isoformat_z(row.try_get("logical_date")?),
            map_index: row.try_get("map_index")?,
            region_id: None,
            region_index: None,
            task_id: row.try_get("task_id")?,
            dag_id: row.try_get("dag_id")?,
            run_id: row.try_get("run_id")?,
            dag_display_name: row.try_get("dag_display_name")?,
            task_display_name: row.try_get("task_display_name")?,
            run_after: isoformat_z(row.try_get("run_after")?),
            team_name: None,
        });
    }

    Ok(XcomCollection {
        xcom_entries,
        total_entries,
    })
}

#[derive(Debug, Serialize)]
pub struct XcomDetail {
    #[serde(flatten)]
    pub entry: XcomEntry,
    pub value: serde_json::Value,
}

impl XcomDetail {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("XcomDetail always serialises")
    }
}

#[derive(Debug, Clone, Copy)]
enum DetailLookup {
    /// `xcom_detail` for the UI server function: the stored index on any region row.
    Legacy(i32),
    /// `get_xcom_entry` with a resolved `TaskScope` coordinate.
    Scope { region_id: Uuid, region_index: i32 },
}

async fn query_detail(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    lookup: DetailLookup,
    options: XcomDetailOptions,
) -> Result<Option<XcomDetail>, String> {
    let (bind_region_id, bind_region_index) = match lookup {
        DetailLookup::Legacy(map_index) => (None, map_index),
        DetailLookup::Scope {
            region_id,
            region_index,
        } => (Some(region_id.to_string()), region_index),
    };
    let row = sqlx::query(
        r#"
        select x.key, x.value, x.timestamp, dr.logical_date,
               (case when t.region_id = '00000000-0000-0000-0000-000000000000'::uuid
                      or exists (select 1 from dynamic_region r
                                 where r.id = t.region_id and r.node_id = t.task_id)
                     then t.region_index else -1 end) as map_index,
               t.region_id::text as region_id, t.region_index as raw_region_index,
               t.task_id, t.dag_id, t.run_id,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               coalesce(
                   (select task->'__var'->>'task_display_name'
                    from serialized_dag sd, jsonb_array_elements(sd.data->'dag'->'tasks') as task
                    where sd.dag_id = t.dag_id
                      and task->'__var'->>'task_id' = t.task_id),
                   t.task_id
               ) as task_display_name,
               dr.run_after
        from xcom_v2 x
        join task_instance t on t.id = x.task_instance_id
        join dag_run dr on dr.dag_id = t.dag_id and dr.run_id = t.run_id
        join dag d on d.dag_id = t.dag_id
        where t.dag_id = $1 and t.run_id = $2 and t.task_id = $3
          and x.key = $4
          and t.working_set
          and ($5::uuid is null
               or t.region_id = $5::uuid
               or ($5::uuid = '00000000-0000-0000-0000-000000000000'::uuid
                   and exists (select 1 from dynamic_region r
                               where r.id = t.region_id and r.dag_id = $1 and r.run_id = $2
                                 and r.node_id = $3 and r.parent_region_id is null)))
          and t.region_index = $6
        order by x.timestamp desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(key)
    .bind(bind_region_id.map(|id| id.to_string()))
    .bind(bind_region_index)
    .fetch_optional(pool)
    .await
    .map_err(|err| err.to_string())?;
    let Some(row) = row else { return Ok(None) };
    let raw_region_id: String = row.try_get("region_id").map_err(|err| err.to_string())?;
    let raw_region_index: i32 = row
        .try_get("raw_region_index")
        .map_err(|err| err.to_string())?;
    let has_region = raw_region_id != SENTINEL.to_string();
    let raw_value: Option<Value> = row.try_get("value").map_err(|err| err.to_string())?;
    let value = detail_value(raw_value.unwrap_or(Value::Null), options)?;
    Ok(Some(XcomDetail {
        entry: XcomEntry {
            key: row.try_get("key").map_err(|err| err.to_string())?,
            timestamp: isoformat_z(row.try_get("timestamp").map_err(|err| err.to_string())?),
            logical_date: isoformat_z(row.try_get("logical_date").map_err(|err| err.to_string())?),
            map_index: row.try_get("map_index").map_err(|err| err.to_string())?,
            region_id: has_region.then(|| raw_region_id.clone()),
            region_index: has_region.then_some(raw_region_index),
            task_id: row.try_get("task_id").map_err(|err| err.to_string())?,
            dag_id: row.try_get("dag_id").map_err(|err| err.to_string())?,
            run_id: row.try_get("run_id").map_err(|err| err.to_string())?,
            dag_display_name: row
                .try_get("dag_display_name")
                .map_err(|err| err.to_string())?,
            task_display_name: row
                .try_get("task_display_name")
                .map_err(|err| err.to_string())?,
            run_after: isoformat_z(row.try_get("run_after").map_err(|err| err.to_string())?),
            team_name: None,
        },
        value,
    }))
}

/// `get_xcom_entry`: `deserialize` parses a stored string payload once and stringifies; `stringify`
/// then renders the value with `str()`; `None` stays JSON `null`.
fn detail_value(raw: Value, options: XcomDetailOptions) -> Result<Value, String> {
    let value = if options.deserialize {
        let parsed = match &raw {
            Value::String(text) => {
                serde_json::from_str::<Value>(text).unwrap_or_else(|_| raw.clone())
            }
            _ => raw,
        };
        stringify::stringify(&parsed)?
    } else {
        raw
    };
    if options.stringify && !value.is_null() {
        Ok(Value::String(stringify::python_str(&value)))
    } else {
        Ok(value)
    }
}

/// `get_xcom_entry` with the resolved public scope and query options.
pub async fn xcom_detail_scoped(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    region_id: Uuid,
    region_index: i32,
    options: XcomDetailOptions,
) -> Result<Option<XcomDetail>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    query_detail(
        pool,
        dag_id,
        run_id,
        task_id,
        key,
        DetailLookup::Scope {
            region_id,
            region_index,
        },
        options,
    )
    .await
}

/// The UI server-function detail: raw stored value for the stored index (any region).
pub async fn xcom_detail(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
) -> Result<Option<XcomDetail>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    query_detail(
        pool,
        dag_id,
        run_id,
        task_id,
        key,
        DetailLookup::Legacy(map_index),
        XcomDetailOptions::default(),
    )
    .await
}

pub async fn xcom_entries(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    params: &XcomListParams,
) -> Result<XcomCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    entries(pool, dag_id, run_id, task_id, params)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_scope_drops_the_dag_run_and_task_filters() {
        let (clauses, binds) = xcom_scope("~", "~", "~");
        assert!(clauses.is_empty());
        assert!(binds.is_empty());

        let (clauses, binds) = xcom_scope("canary", "~", "consume");
        assert!(clauses.iter().any(|clause| clause == "t.dag_id = $1"));
        assert!(!clauses.iter().any(|clause| clause.starts_with("t.run_id")));
        assert!(clauses.iter().any(|clause| clause == "t.task_id = $2"));
        assert_eq!(binds, vec!["canary", "consume"]);
    }

    #[test]
    fn envelope_key_order() {
        let body = XcomCollection {
            xcom_entries: vec![XcomEntry {
                key: "return_value".into(),
                timestamp: None,
                logical_date: None,
                map_index: -1,
                region_id: None,
                region_index: None,
                task_id: "produce".into(),
                dag_id: "canary".into(),
                run_id: "run".into(),
                dag_display_name: "canary".into(),
                task_display_name: "produce".into(),
                run_after: None,
                team_name: None,
            }],
            total_entries: 1,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"xcom_entries":[{"key":"return_value","timestamp":null,"logical_date":null,"map_index":-1,"task_id":"produce","dag_id":"canary","run_id":"run","dag_display_name":"canary","task_display_name":"produce","run_after":null,"team_name":null}],"total_entries":1}"#
        );
    }

    #[test]
    fn unknown_order_is_rejected() {
        assert!(parse_xcom_params("order_by=key").is_err());
    }

    #[test]
    fn detail_value_composes_deserialize_and_stringify() {
        let raw_object = serde_json::json!({"a": [1, 2]});
        assert_eq!(
            detail_value(raw_object.clone(), XcomDetailOptions::default()).unwrap(),
            raw_object
        );
        assert_eq!(
            detail_value(
                raw_object.clone(),
                XcomDetailOptions {
                    deserialize: false,
                    stringify: true
                }
            )
            .unwrap(),
            serde_json::json!("{'a': [1, 2]}")
        );
        assert_eq!(
            detail_value(
                raw_object.clone(),
                XcomDetailOptions {
                    deserialize: true,
                    stringify: false
                }
            )
            .unwrap(),
            raw_object
        );
        assert_eq!(
            detail_value(
                raw_object,
                XcomDetailOptions {
                    deserialize: true,
                    stringify: true
                }
            )
            .unwrap(),
            serde_json::json!("{'a': [1, 2]}")
        );

        // Only a JSONB string is parsed by `deserialize`; a stored object is already native.
        let encoded = serde_json::json!("{\"a\": 1}");
        assert_eq!(
            detail_value(encoded.clone(), XcomDetailOptions::default()).unwrap(),
            encoded
        );
        assert_eq!(
            detail_value(
                encoded.clone(),
                XcomDetailOptions {
                    deserialize: false,
                    stringify: true
                }
            )
            .unwrap(),
            encoded
        );
        assert_eq!(
            detail_value(
                encoded.clone(),
                XcomDetailOptions {
                    deserialize: true,
                    stringify: false
                }
            )
            .unwrap(),
            serde_json::json!({"a": 1})
        );
        assert_eq!(
            detail_value(
                encoded,
                XcomDetailOptions {
                    deserialize: true,
                    stringify: true
                }
            )
            .unwrap(),
            serde_json::json!("{'a': 1}")
        );

        // A numeric string becomes a number only on deserialize; null stays null in both modes.
        let number_string = serde_json::json!("42");
        assert_eq!(
            detail_value(
                number_string.clone(),
                XcomDetailOptions {
                    deserialize: true,
                    stringify: false
                }
            )
            .unwrap(),
            serde_json::json!(42)
        );
        for options in [
            XcomDetailOptions::default(),
            XcomDetailOptions {
                deserialize: true,
                stringify: true,
            },
            XcomDetailOptions {
                deserialize: false,
                stringify: true,
            },
        ] {
            assert_eq!(detail_value(Value::Null, options).unwrap(), Value::Null);
        }
        assert_eq!(
            detail_value(
                serde_json::json!({
                    "__classname__": "airflow.sdk.definitions.asset.AssetAlias",
                    "__version__": 0,
                    "__data__": {"name": "x", "group": "asset"}
                }),
                XcomDetailOptions {
                    deserialize: true,
                    stringify: false
                }
            )
            .unwrap(),
            serde_json::json!("AssetAlias(name='x', group='asset')")
        );
    }

    #[test]
    fn exclude_internal_keys_is_a_pydantic_bool_after_limit_and_offset() {
        assert!(
            !parse_xcom_params("")
                .expect("default")
                .exclude_internal_keys
        );
        assert!(
            parse_xcom_params("exclude_internal_keys=true")
                .expect("true")
                .exclude_internal_keys
        );
        assert!(
            !parse_xcom_params("exclude_internal_keys=YES&exclude_internal_keys=Off")
                .expect("last wins")
                .exclude_internal_keys
        );
        let err = parse_xcom_params("limit=-1&exclude_internal_keys=bogus").expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: serde_json::Value =
            serde_json::from_str(&err.body()).expect("the error body is valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail.len(), 2);
        assert_eq!(detail[0]["loc"], serde_json::json!(["query", "limit"]));
        assert_eq!(
            detail[1]["loc"],
            serde_json::json!(["query", "exclude_internal_keys"])
        );
        assert_eq!(detail[1]["type"], "bool_parsing");

        let err =
            parse_xcom_params("map_index=-2&exclude_internal_keys=bogus").expect_err("invalid");
        let body: serde_json::Value =
            serde_json::from_str(&err.body()).expect("the error body is valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail[0]["loc"], serde_json::json!(["query", "map_index"]));
        assert_eq!(detail[0]["type"], "greater_than_equal");
        assert_eq!(detail[0]["ctx"], serde_json::json!({ "ge": -1 }));
        assert_eq!(
            detail[1]["loc"],
            serde_json::json!(["query", "exclude_internal_keys"])
        );
        assert_eq!(
            parse_xcom_params("map_index=0&map_index=-1")
                .expect("last wins")
                .map_index,
            Some(-1)
        );
    }
}
