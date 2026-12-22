//! XCom reads and writes for the Execution API (`api_fastapi/execution_api/routes/xcoms.py`).
//!
//! Sources: `execution_api/routes/xcoms.py:326-390` (`/item/{offset}`), `:404-479` (slice),
//! `:487-530` (HEAD), `:531-648` (GET with `offset`/`previous_iteration`), `:655-792` (POST),
//! `:794-828` (DELETE); `models/xcom.py:320-406` (`get_many`), `:641-700` (`select_producers`),
//! `:151-217` (`set_for_attempt`/`delete_for_attempts`).
//!
//! Scope: legacy coordinates (no dynamic region, no loop). `previous_iteration` therefore keeps
//! the reference's 400 for a task outside a loop instead of guessing an iteration; loop/region
//! reads and the `xcom_v1` legacy store are not covered.

use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::port::{ExecutionError, reject_reserved_xcom_key};

/// `SENTINEL_REGION_ID`: the region of a task instance that lives in no dynamic region.
const SENTINEL: &str = "'00000000-0000-0000-0000-000000000000'";
/// `XCOM_RETURN_KEY`.
const RETURN_KEY: &str = "return_value";
/// `public_map_index_expression` for a plain row (`task_coordinates.py:106-112`).
const PUBLIC_INDEX: &str = "case when ti.region_id = '00000000-0000-0000-0000-000000000000' then ti.region_index else -1 end";
const FROM: &str = "
        from xcom_v2 x
        join task_instance ti on ti.id = x.task_instance_id
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id";

/// Python's `repr` for the ids and keys interpolated into the reference's messages.
fn py_repr(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::new();
    out.push(quote);
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

fn not_found(
    key: &str,
    selector: &str,
    task_id: &str,
    run_id: &str,
    dag_id: &str,
) -> ExecutionError {
    ExecutionError::NotFound(serde_json::json!({
        "reason": "not_found",
        "message": format!(
            "XCom with key={} {selector} not found for task {} in DAG run {} of {}",
            py_repr(key), py_repr(task_id), py_repr(run_id), py_repr(dag_id)
        ),
    }))
}

/// `previous_iteration` is only meaningful inside a loop; without loop support the reference's
/// own errors for a non-loop task are the exact answer.
fn check_previous_iteration(
    previous_iteration: bool,
    include_prior_dates: bool,
) -> Result<(), ExecutionError> {
    if previous_iteration && include_prior_dates {
        return Err(ExecutionError::BadRequest(
            "previous_iteration cannot be combined with prior dates".to_string(),
        ));
    }
    if previous_iteration {
        return Err(ExecutionError::BadRequest(
            "Previous-iteration lookup requires a shared loop scope".to_string(),
        ));
    }
    Ok(())
}

fn where_clause(include_prior_dates: bool, map_index: Option<i32>) -> String {
    let map = if map_index.is_some() {
        " and ti.region_index = $5"
    } else {
        ""
    };
    if include_prior_dates {
        format!(
            "ti.dag_id = $1 and ti.task_id = $3 and ti.region_id = {SENTINEL} and x.key = $4
             and coalesce(dr.logical_date, dr.run_after) <=
                 (select coalesce(cur.logical_date, cur.run_after) from dag_run cur
                   where cur.dag_id = $1 and cur.run_id = $2){map}"
        )
    } else {
        format!(
            "ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3
             and ti.region_id = {SENTINEL} and x.key = $4{map}"
        )
    }
}

/// One XCom row of a producer, in producer order.
struct SeqRow {
    value: Value,
}

/// Every XCom row for the producers, ordered by map index (`_XComRead.get_order`).
async fn sequence_rows(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    include_prior_dates: bool,
) -> Result<Vec<SeqRow>, ExecutionError> {
    let sql = format!(
        "select x.value{FROM} where {} order by ti.region_index",
        where_clause(include_prior_dates, None)
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(key)
        .fetch_all(pool)
        .await?;
    rows.iter()
        .map(|row| {
            Ok(SeqRow {
                value: row.try_get("value")?,
            })
        })
        .collect()
}

fn select_sequence(rows: Vec<SeqRow>, offset: i64, skip_null: bool) -> Option<Value> {
    let values: Vec<Value> = rows
        .into_iter()
        .map(|row| row.value)
        .filter(|value| !skip_null || !value.is_null())
        .collect();
    let index = if offset >= 0 {
        usize::try_from(offset).ok()?
    } else {
        let from_end = usize::try_from(-1 - offset).ok()?;
        values.len().checked_sub(from_end + 1)?
    };
    values.get(index).cloned()
}

/// `GET /execution/xcoms/.../{key}`: one value, or one element of the sequence when `offset` is
/// given (`offset` drops the `map_index` filter and skips null values).
#[expect(clippy::too_many_arguments)]
pub async fn get(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
    include_prior_dates: bool,
    offset: Option<i64>,
    previous_iteration: bool,
) -> Result<Value, ExecutionError> {
    check_previous_iteration(previous_iteration, include_prior_dates)?;
    if let Some(offset) = offset {
        let rows = sequence_rows(pool, dag_id, run_id, task_id, key, include_prior_dates).await?;
        let selector = format!("offset={offset}");
        return match select_sequence(rows, offset, true) {
            Some(value) => Ok(serde_json::json!({ "key": key, "value": value })),
            None => Err(not_found(key, &selector, task_id, run_id, dag_id)),
        };
    }
    let sql = format!(
        "select x.value{FROM} where {} order by dr.logical_date desc, x.timestamp desc limit 1",
        where_clause(include_prior_dates, Some(map_index))
    );
    let value: Option<Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(key)
        .bind(map_index)
        .fetch_optional(pool)
        .await?;
    match value {
        Some(value) => Ok(serde_json::json!({ "key": key, "value": value })),
        None => Err(not_found(
            key,
            &format!("map_index={map_index}"),
            task_id,
            run_id,
            dag_id,
        )),
    }
}

/// `GET .../{key}/item/{offset}`: the bare value at a sequence position.
pub async fn get_item(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    offset: i64,
    previous_iteration: bool,
) -> Result<Value, ExecutionError> {
    check_previous_iteration(previous_iteration, false)?;
    let rows = sequence_rows(pool, dag_id, run_id, task_id, key, false).await?;
    let selector = format!("offset={offset}");
    select_sequence(rows, offset, true)
        .ok_or_else(|| not_found(key, &selector, task_id, run_id, dag_id))
}

/// `HEAD .../{key}`: the number of matching values in `Content-Range` (`map_indexes N`).
pub async fn head_count(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: Option<i32>,
    previous_iteration: bool,
) -> Result<i64, ExecutionError> {
    if map_index.is_some() {
        return Err(ExecutionError::Refused(serde_json::json!({
            "reason": "invalid_request",
            "message": "Cannot specify map_index in a HEAD request",
        })));
    }
    check_previous_iteration(previous_iteration, false)?;
    let sql = format!(
        "select count(*) from (select x.value{FROM} where {}) counted",
        where_clause(false, None)
    );
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(key)
        .fetch_one(pool)
        .await?;
    Ok(count)
}

/// `GET .../{key}/slice`: every value in producer order, then Python's slice semantics.
#[expect(clippy::too_many_arguments)]
pub async fn get_slice(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    start: Option<i64>,
    stop: Option<i64>,
    step: Option<i64>,
    include_prior_dates: bool,
    previous_iteration: bool,
) -> Result<Value, ExecutionError> {
    check_previous_iteration(previous_iteration, include_prior_dates)?;
    let rows = sequence_rows(pool, dag_id, run_id, task_id, key, include_prior_dates).await?;
    let values: Vec<Value> = rows.into_iter().map(|row| row.value).collect();
    Ok(Value::Array(crate::port::py_slice(
        &values, start, stop, step,
    )))
}

/// Resolve the task instance a write targets (`_find_writer_id`): the caller when its public map
/// index matches, else the single live producer.
async fn writer(
    pool: &PgPool,
    token_id: &str,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
) -> Result<Option<String>, ExecutionError> {
    let caller = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select id::text as id, {PUBLIC_INDEX} as public_index
           from task_instance ti
          where ti.id = $1::uuid and ti.dag_id = $2 and ti.run_id = $3 and ti.task_id = $4"
    )))
    .bind(token_id)
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .fetch_optional(pool)
    .await?;
    let caller_matches = caller.as_ref().is_some_and(|row| {
        row.try_get::<i32, _>("public_index")
            .is_ok_and(|index| index == map_index)
    });
    if let Some(row) = caller.filter(|_| caller_matches) {
        return Ok(Some(row.try_get("id")?));
    }
    let ids = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select ti.id::text as id
           from task_instance ti
          where ti.working_set and ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3
            and {PUBLIC_INDEX} = $4
          limit 2"
    )))
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(map_index)
    .fetch_all(pool)
    .await?;
    match ids.len() {
        0 => Ok(None),
        1 => Ok(Some(ids[0].try_get("id")?)),
        _ => Err(ExecutionError::Conflict(serde_json::json!(format!(
            "More than one live task instance matches {dag_id}.{task_id} in run {run_id}"
        )))),
    }
}

/// `[core] max_map_length` (`conf.getint("core", "max_map_length", fallback=1024)`).
fn max_map_length() -> i64 {
    airflow_config::get("core", "max_map_length")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(1024)
}

/// `routes/xcoms.py:719-739`: only `return_value` may carry a length, and it must fit the config.
fn validate_mapped_length(
    key: &str,
    mapped_length: Option<i32>,
    max_map_length: i64,
) -> Result<(), ExecutionError> {
    let Some(length) = mapped_length else {
        return Ok(());
    };
    if key != RETURN_KEY {
        return Err(ExecutionError::Refused(serde_json::json!({
            "reason": "invalid_mapped_length_key",
            "message": format!("mapped_length is only valid for the {} key.", py_repr(RETURN_KEY)),
        })));
    }
    if i64::from(length) > max_map_length {
        return Err(ExecutionError::Refused(serde_json::json!({
            "reason": "unmappable_return_value_length",
            "message": "pushed value is too large to map as a downstream's dependency",
        })));
    }
    Ok(())
}

/// `POST .../{key}`: validate `mapped_length`, resolve the writer and upsert the attempt's row.
#[expect(clippy::too_many_arguments)]
pub async fn set(
    pool: &PgPool,
    token_id: &str,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    value: &Value,
    map_index: i32,
    dag_result: bool,
    mapped_length: Option<i32>,
) -> Result<(), ExecutionError> {
    reject_reserved_xcom_key(key)?;
    if key.is_empty() {
        return Err(ExecutionError::Refused(serde_json::json!({
            "reason": "invalid_key",
            "message": "XCom key must be a non-empty string.",
        })));
    }
    validate_mapped_length(key, mapped_length, max_map_length())?;
    let Some(writer) = writer(pool, token_id, dag_id, run_id, task_id, map_index).await? else {
        return Err(ExecutionError::NotFound(serde_json::json!({
            "reason": "not_found",
            "message": format!(
                "Task Instance {} not found in {}",
                py_repr(task_id), py_repr(run_id)
            ),
        })));
    };
    sqlx::query(
        r#"
        insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result, mapped_length)
        values ($1, $2::uuid, $3, $4, now(), $5, $6)
        on conflict (task_instance_id, key) do update
           set value = excluded.value, "timestamp" = excluded."timestamp",
               dag_result = excluded.dag_result, mapped_length = excluded.mapped_length
        "#,
    )
    .bind(uuid::Uuid::now_v7())
    .bind(&writer)
    .bind(key)
    .bind(value)
    .bind(dag_result)
    .bind(mapped_length)
    .execute(pool)
    .await?;
    Ok(())
}

/// `DELETE .../{key}`: delete the writer's row and answer with the reference's message.
pub async fn delete(
    pool: &PgPool,
    token_id: &str,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
) -> Result<Value, ExecutionError> {
    reject_reserved_xcom_key(key)?;
    if let Some(writer) = writer(pool, token_id, dag_id, run_id, task_id, map_index).await? {
        sqlx::query("delete from xcom_v2 where task_instance_id = $1::uuid and key = $2")
            .bind(&writer)
            .bind(key)
            .execute(pool)
            .await?;
    }
    Ok(serde_json::json!({ "message": format!("XCom with key: {key} successfully deleted.") }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn python_repr_quotes_like_the_reference_messages() {
        assert_eq!(py_repr("plain"), "'plain'");
        assert_eq!(py_repr("it's"), "\"it's\"");
        assert_eq!(py_repr("a\\b"), "'a\\\\b'");
        assert_eq!(py_repr("line\nbreak"), "'line\\nbreak'");
    }

    #[test]
    fn sequence_offsets_count_from_the_end_when_negative() {
        let rows = || {
            [10, 20, 30]
                .into_iter()
                .map(|value| SeqRow {
                    value: serde_json::json!(value),
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            select_sequence(rows(), 0, false),
            Some(serde_json::json!(10))
        );
        assert_eq!(
            select_sequence(rows(), 2, false),
            Some(serde_json::json!(30))
        );
        assert_eq!(
            select_sequence(rows(), -1, false),
            Some(serde_json::json!(30))
        );
        assert_eq!(
            select_sequence(rows(), -3, false),
            Some(serde_json::json!(10))
        );
        assert_eq!(select_sequence(rows(), 3, false), None);
        assert_eq!(select_sequence(rows(), -4, false), None);
    }

    #[test]
    fn offset_reads_skip_null_values() {
        let rows = vec![
            SeqRow {
                value: serde_json::json!(1),
            },
            SeqRow { value: Value::Null },
            SeqRow {
                value: serde_json::json!(2),
            },
        ];
        assert_eq!(select_sequence(rows, 1, true), Some(serde_json::json!(2)));
    }

    #[test]
    fn mapped_length_is_checked_before_storage() {
        let error = validate_mapped_length("other", Some(1), 3).expect_err("wrong key");
        assert_eq!(error.status(), 400);
        assert_eq!(
            error.body(),
            r#"{"detail":{"reason":"invalid_mapped_length_key","message":"mapped_length is only valid for the 'return_value' key."}}"#
        );
        let error = validate_mapped_length(RETURN_KEY, Some(4), 3).expect_err("too long");
        assert_eq!(
            error.body(),
            r#"{"detail":{"reason":"unmappable_return_value_length","message":"pushed value is too large to map as a downstream's dependency"}}"#
        );
        assert!(validate_mapped_length(RETURN_KEY, Some(3), 3).is_ok());
        assert!(validate_mapped_length(RETURN_KEY, None, 0).is_ok());
    }
}
