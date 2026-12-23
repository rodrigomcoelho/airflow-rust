//! XCom reads and writes for the Execution API (`api_fastapi/execution_api/routes/xcoms.py`).
//!
//! Sources: `execution_api/routes/xcoms.py:326-390` (`/item/{offset}`), `:404-479` (slice),
//! `:487-530` (HEAD), `:531-648` (GET with `offset`/`previous_iteration`), `:655-792` (POST),
//! `:794-828` (DELETE); `models/xcom.py:320-406` (`get_many`), `:641-700` (`select_producers`),
//! `:151-217` (`set_for_attempt`/`delete_for_attempts`); `models/dynamic_region.py:672-719`
//! (`_filter_producers`) and `models/task_coordinates.py:856-905` (`select_producer_ids`).
//!
//! Scope: top-level producers. A task's own expansion region (a `dynamic_region` row with no
//! parent) is read like the reference; any regional row that is not in such a region (a loop or a
//! nested region) is refused with 501 instead of silently returning nothing. `previous_iteration`
//! is likewise only answered for a task with no regions (the reference's 400) and refused when
//! regions exist, because loop iteration selection is not ported.

use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::port::{ExecutionError, reject_reserved_xcom_key};

/// `SENTINEL_REGION_ID`: the region of a task instance that lives in no dynamic region.
const SENTINEL: &str = "'00000000-0000-0000-0000-000000000000'";
/// `XCOM_RETURN_KEY`.
const RETURN_KEY: &str = "return_value";
/// `public_map_index_expression` for the shapes this port resolves (`task_coordinates.py:106-112`).
const PUBLIC_INDEX: &str = "case when ti.region_id = '00000000-0000-0000-0000-000000000000'
        or exists (select 1 from dynamic_region pr where pr.id = ti.region_id and pr.parent_region_id is null)
      then ti.region_index else -1 end";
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

fn ti_not_found(archived: bool) -> ExecutionError {
    if archived {
        ExecutionError::Gone(serde_json::json!({
            "reason": "not_found",
            "message": "Task Instance not found in the working set; its attempt has been archived",
        }))
    } else {
        ExecutionError::NotFound(serde_json::json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        }))
    }
}

/// A shape with regions this port cannot resolve (a loop or a nested region) is refused, never
/// answered with an empty result.
fn unported(shape: &str) -> ExecutionError {
    ExecutionError::NotPorted(format!(
        "{shape} is not ported; only a task's own top-level region is resolved"
    ))
}

/// The producer predicate of `_filter_producers` with `top_level_only`, plus the prior-date region
/// filter (`public_region_filter`) when reading older runs.
fn producer_filter(include_prior_dates: bool, map_index: Option<i32>) -> String {
    let map = if map_index.is_some() {
        " and ti.region_index = $5"
    } else {
        ""
    };
    let region = format!(
        "(ti.region_id = {SENTINEL}
          or exists (select 1 from dynamic_region r
                      where r.id = ti.region_id and r.node_id = ti.task_id
                        and r.parent_region_id is null))"
    );
    if include_prior_dates {
        format!(
            "ti.dag_id = $1 and ti.task_id = $3 and ti.working_set is true and {region} and x.key = $4
             and coalesce(dr.logical_date, dr.run_after) <=
                 (select coalesce(cur.logical_date, cur.run_after) from dag_run cur
                   where cur.dag_id = $1 and cur.run_id = $2){map}"
        )
    } else {
        format!(
            "ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set is true
             and {region} and x.key = $4{map}"
        )
    }
}

/// Refuse loop/nested-region rows before a read can look like an empty one.
async fn guard_regions(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    include_prior_dates: bool,
) -> Result<(), ExecutionError> {
    // With prior dates the read spans older runs only, so a newer loop run must not refuse it.
    let sql = if include_prior_dates {
        r#"
        select exists(
            select 1 from task_instance ti
              join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
             where ti.dag_id = $1 and ti.task_id = $3 and ti.working_set
               and coalesce(dr.logical_date, dr.run_after) <=
                   (select coalesce(cur.logical_date, cur.run_after) from dag_run cur
                     where cur.dag_id = $1 and cur.run_id = $2)
               and ti.region_id <> '00000000-0000-0000-0000-000000000000'
               and not exists (select 1 from dynamic_region r
                                where r.id = ti.region_id and r.parent_region_id is null))
        "#
    } else {
        r#"
        select exists(
            select 1 from task_instance ti
             where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3
               and ti.working_set
               and ti.region_id <> '00000000-0000-0000-0000-000000000000'
               and not exists (select 1 from dynamic_region r
                                where r.id = ti.region_id and r.parent_region_id is null))
        "#
    };
    let nested: bool = sqlx::query_scalar(sql)
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .fetch_one(pool)
        .await?;
    if nested {
        return Err(unported("a loop or nested region"));
    }
    Ok(())
}

/// `previous_iteration` is only meaningful inside a loop. The reference answers 400 outside
/// one; a loop is refused by [`guard_regions`] because its region cannot be selected here.
async fn check_previous_iteration(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    previous_iteration: bool,
    include_prior_dates: bool,
) -> Result<(), ExecutionError> {
    if !previous_iteration {
        return Ok(());
    }
    if include_prior_dates {
        return Err(ExecutionError::BadRequest(
            "previous_iteration cannot be combined with prior dates".to_string(),
        ));
    }
    guard_regions(pool, dag_id, run_id, task_id, false).await?;
    Err(ExecutionError::BadRequest(
        "Previous-iteration lookup requires a shared loop scope".to_string(),
    ))
}

/// `_get_sliced_query_or_empty` / Python's `slice.indices`: the ascending window that covers the
/// requested slice. The caller fetches that window and keeps every `step`-th item.
fn slice_window(
    length: i64,
    start: Option<i64>,
    stop: Option<i64>,
    step: Option<i64>,
) -> Option<(i64, i64, i64)> {
    // `step = params.step or 1`: a 0 step is the default step in the reference route.
    let step = step.filter(|step| *step != 0).unwrap_or(1);
    if step > 0 {
        let normalize = |value: i64| {
            if value < 0 {
                value.saturating_add(length).clamp(0, length)
            } else {
                value.clamp(0, length)
            }
        };
        let start = normalize(start.unwrap_or(0));
        let stop = normalize(stop.unwrap_or(length));
        (start < stop).then_some((start, stop, step))
    } else {
        let normalize = |value: i64| {
            if value < 0 {
                value.saturating_add(length).clamp(-1, length - 1)
            } else {
                value.clamp(-1, length - 1)
            }
        };
        let start = match start {
            None => length - 1,
            Some(value) => normalize(value),
        };
        let stop = match stop {
            None => -1,
            Some(value) => normalize(value),
        };
        (start > stop).then_some((start, stop, step))
    }
}

/// Count the XCom rows for the producers (`get_query_count`).
async fn count(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    include_prior_dates: bool,
) -> Result<i64, ExecutionError> {
    let sql = format!(
        "select count(*) from (select x.value{FROM} where {}) counted",
        producer_filter(include_prior_dates, None)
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

/// One page of the sequence, ordered by map index in `descending` direction.
#[expect(clippy::too_many_arguments)]
async fn page(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    include_prior_dates: bool,
    descending: bool,
    skip_sql_null: bool,
    offset: i64,
    limit: i64,
) -> Result<Vec<Value>, ExecutionError> {
    let direction = if descending { "desc" } else { "asc" };
    let null_filter = if skip_sql_null {
        " and x.value is not null"
    } else {
        ""
    };
    let sql = format!(
        "select x.value{FROM} where {}{null_filter}
         order by ti.region_index {direction}
         offset $5 limit $6",
        producer_filter(include_prior_dates, None)
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(key)
        .bind(offset)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    rows.iter()
        .map(|row| {
            Ok(row
                .try_get::<Option<Value>, _>("value")?
                .unwrap_or(Value::Null))
        })
        .collect()
}

/// `GET /execution/xcoms/.../{key}`: one value, or one element of the sequence when `offset` is
/// given (`offset` drops the `map_index` filter and skips SQL NULL values).
#[expect(clippy::too_many_arguments)]
pub async fn get(
    pool: &PgPool,
    token_id: &str,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
    include_prior_dates: bool,
    offset: Option<i64>,
    previous_iteration: bool,
    identify_archived: bool,
) -> Result<Value, ExecutionError> {
    check_previous_iteration(
        pool,
        dag_id,
        run_id,
        task_id,
        previous_iteration,
        include_prior_dates,
    )
    .await?;
    guard_regions(pool, dag_id, run_id, task_id, include_prior_dates).await?;
    if offset.is_none() && !include_prior_dates {
        // The archived-attempt check runs before any read, on the caller's own row.
        let caller = sqlx::query(sqlx::AssertSqlSafe(format!(
            "select ti.working_set from task_instance ti
              where ti.id = $1::uuid and ti.dag_id = $2 and ti.run_id = $3 and ti.task_id = $4
                and {PUBLIC_INDEX} = $5 limit 1"
        )))
        .bind(token_id)
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(map_index)
        .fetch_optional(pool)
        .await?;
        if let Some(row) = caller {
            let working_set: Option<bool> = row.try_get("working_set")?;
            if working_set.is_none() {
                return Err(ti_not_found(identify_archived));
            }
        }
    }
    if let Some(offset) = offset {
        let descending = offset < 0;
        let index = if descending { -1 - offset } else { offset };
        let values = page(
            pool,
            dag_id,
            run_id,
            task_id,
            key,
            include_prior_dates,
            descending,
            true,
            index,
            1,
        )
        .await?;
        let selector = format!("offset={offset}");
        return match values.into_iter().next() {
            Some(value) => Ok(serde_json::json!({ "key": key, "value": value })),
            None => Err(not_found(key, &selector, task_id, run_id, dag_id)),
        };
    }
    let sql = format!(
        "select x.value{FROM} where {} order by dr.logical_date desc, x.timestamp desc limit 1",
        producer_filter(include_prior_dates, Some(map_index))
    );
    let value: Option<Option<Value>> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(key)
        .bind(map_index)
        .fetch_optional(pool)
        .await?;
    match value {
        Some(value) => Ok(serde_json::json!({ "key": key, "value": value.unwrap_or(Value::Null) })),
        None => Err(not_found(
            key,
            &format!("map_index={map_index}"),
            task_id,
            run_id,
            dag_id,
        )),
    }
}

/// `GET .../{key}/item/{offset}`: the bare value at a sequence position. Unlike the offset GET
/// there is no null filter at all (`routes/xcoms.py:326-390`).
pub async fn get_item(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    offset: i64,
    previous_iteration: bool,
) -> Result<Value, ExecutionError> {
    check_previous_iteration(pool, dag_id, run_id, task_id, previous_iteration, false).await?;
    guard_regions(pool, dag_id, run_id, task_id, false).await?;
    let descending = offset < 0;
    let index = if descending { -1 - offset } else { offset };
    let values = page(
        pool, dag_id, run_id, task_id, key, false, descending, false, index, 1,
    )
    .await?;
    let selector = format!("offset={offset}");
    values
        .into_iter()
        .next()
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
    check_previous_iteration(pool, dag_id, run_id, task_id, previous_iteration, false).await?;
    guard_regions(pool, dag_id, run_id, task_id, false).await?;
    count(pool, dag_id, run_id, task_id, key, false).await
}

/// `GET .../{key}/slice`: the window is fetched with SQL `offset`/`limit`, then the step is applied.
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
    check_previous_iteration(
        pool,
        dag_id,
        run_id,
        task_id,
        previous_iteration,
        include_prior_dates,
    )
    .await?;
    guard_regions(pool, dag_id, run_id, task_id, include_prior_dates).await?;
    let length = count(pool, dag_id, run_id, task_id, key, include_prior_dates).await?;
    let Some((first, last, step)) = slice_window(length, start, stop, step) else {
        return Ok(Value::Array(Vec::new()));
    };
    let values = if step > 0 {
        let rows = page(
            pool,
            dag_id,
            run_id,
            task_id,
            key,
            include_prior_dates,
            false,
            false,
            first,
            last - first,
        )
        .await?;
        rows.into_iter().step_by(step as usize).collect()
    } else {
        let rows = page(
            pool,
            dag_id,
            run_id,
            task_id,
            key,
            include_prior_dates,
            false,
            false,
            last + 1,
            first - last,
        )
        .await?;
        rows.into_iter().rev().step_by((-step) as usize).collect()
    };
    Ok(Value::Array(values))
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

    /// The values a slice returns from the SQL window this module fetches.
    fn sliced(length: i64, start: Option<i64>, stop: Option<i64>, step: Option<i64>) -> Vec<i64> {
        let Some((first, last, step)) = slice_window(length, start, stop, step) else {
            return Vec::new();
        };
        if step > 0 {
            (first..last).step_by(step as usize).collect()
        } else {
            (last + 1..=first).rev().step_by((-step) as usize).collect()
        }
    }

    #[test]
    fn python_repr_quotes_like_the_reference_messages() {
        assert_eq!(py_repr("plain"), "'plain'");
        assert_eq!(py_repr("it's"), "\"it's\"");
        assert_eq!(py_repr("a\\b"), "'a\\\\b'");
        assert_eq!(py_repr("line\nbreak"), "'line\\nbreak'");
    }

    #[test]
    fn slice_windows_clamp_like_python() {
        assert_eq!(sliced(3, Some(1), None, Some(i64::MAX)), vec![1]);
        assert_eq!(sliced(3, Some(i64::MIN), None, None), vec![0, 1, 2]);
        assert_eq!(sliced(3, Some(-2), Some(10), None), vec![1, 2]);
        assert_eq!(sliced(3, Some(2), Some(-10), Some(-1)), vec![2, 1, 0]);
        assert_eq!(sliced(3, Some(1), Some(-10), Some(-1)), vec![1, 0]);
        assert_eq!(sliced(3, Some(-1), Some(-3), Some(-1)), vec![2, 1]);
        assert_eq!(sliced(3, Some(-100), None, Some(-1)), Vec::<i64>::new());
        assert_eq!(sliced(3, None, None, Some(0)), vec![0, 1, 2]);
        assert_eq!(sliced(0, None, None, None), Vec::<i64>::new());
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
