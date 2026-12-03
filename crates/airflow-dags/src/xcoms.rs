//! `GET …/taskInstances/{task_id}/xcomEntries`.
//!
//! Source: `core_api/routes/public/xcom.py:74,180-200` (prefix, limit/offset, no `order_by`) and
//! the `XComCollectionResponse` datamodel. The list does not include `value`; only the detail does.
//!
//! `task_display_name` lives in the serialized Dag (`data->'dag'->'tasks'[*]->'__var'`); it falls
//! back to `task_id`, which is what the serialized form stores when the names are equal.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::dag_list::{ListParams, parse_params_allowing};

const ORDER_FIELDS: [&str; 0] = [];

#[derive(Debug, Serialize)]
pub struct XcomEntry {
    pub key: String,
    pub timestamp: Option<String>,
    pub logical_date: Option<String>,
    pub map_index: i32,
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

pub fn parse_xcom_params(query: &str) -> Result<ListParams, crate::dag_list::ListError> {
    parse_params_allowing(query, &ORDER_FIELDS)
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
    params: &ListParams,
) -> Result<XcomCollection, sqlx::Error> {
    let (clauses, binds) = xcom_scope(dag_id, run_id, task_id);
    let where_clause = if clauses.is_empty() {
        String::new()
    } else {
        format!("where {}", clauses.join(" and "))
    };
    let count_sql = format!(
        "select count(*) from xcom_v2 x join task_instance t on t.id = x.task_instance_id {where_clause}"
    );
    let mut count = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql));
    for value in &binds {
        count = count.bind(*value);
    }
    let total_entries: i64 = count.fetch_one(pool).await?;

    let limit_at = binds.len() + 1;
    let offset_at = limit_at + 1;
    let sql = format!(
        r#"
        select x.key, x.timestamp, dr.logical_date, t.region_index as map_index, t.task_id,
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
        limit ${limit_at} offset ${offset_at}
        "#
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for value in &binds {
        query = query.bind(*value);
    }
    let rows = query
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    let mut xcom_entries = Vec::with_capacity(rows.len());
    for row in &rows {
        xcom_entries.push(XcomEntry {
            key: row.try_get("key")?,
            timestamp: isoformat_z(row.try_get("timestamp")?),
            logical_date: isoformat_z(row.try_get("logical_date")?),
            map_index: row.try_get("map_index")?,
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

/// `get_xcom_entry` (`routes/public/xcom.py:96-165`) with `deserialize=false`: the raw jsonb value
/// of the newest matching row. `deserialize`/`stringify` are proxied until the SDK stringifier is
/// ported.
pub async fn detail(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
) -> Result<Option<XcomDetail>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select x.key, x.value, x.timestamp, dr.logical_date, t.region_index as map_index,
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
          and x.key = $4 and t.region_index = $5
        order by x.timestamp desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(key)
    .bind(map_index)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(XcomDetail {
        entry: XcomEntry {
            key: row.try_get("key")?,
            timestamp: isoformat_z(row.try_get("timestamp")?),
            logical_date: isoformat_z(row.try_get("logical_date")?),
            map_index: row.try_get("map_index")?,
            task_id: row.try_get("task_id")?,
            dag_id: row.try_get("dag_id")?,
            run_id: row.try_get("run_id")?,
            dag_display_name: row.try_get("dag_display_name")?,
            task_display_name: row.try_get("task_display_name")?,
            run_after: isoformat_z(row.try_get("run_after")?),
            team_name: None,
        },
        value: row.try_get("value")?,
    }))
}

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
    detail(pool, dag_id, run_id, task_id, key, map_index)
        .await
        .map_err(|err| err.to_string())
}

pub async fn xcom_entries(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    params: &ListParams,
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
}
