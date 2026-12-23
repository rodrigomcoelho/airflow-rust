//! The `dag`/`import_error`/staleness writes the manager owns besides the per-document writes.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use airflow_dagrow::NextRun;
use serde_json::Value;
use sqlx::PgPool;

/// `DagModelOperation.deactivate_deleted_dags` (`manager.py:1054-1079`): a file that no longer
/// exists marks its DAGs stale instead of deleting them.
pub async fn mark_stale(
    pool: &PgPool,
    bundle_name: &str,
    live: &[String],
) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar(
        r#"
        update dag set is_stale = true
         where bundle_name = $1 and not is_stale
           and relative_fileloc is not null and not (relative_fileloc = any($2))
        returning dag_id
        "#,
    )
    .bind(bundle_name)
    .bind(live)
    .fetch_all(pool)
    .await
}

type StaleDagRow = (
    String,
    Option<String>,
    Option<String>,
    Option<chrono::DateTime<chrono::Utc>>,
);

/// `DagFileProcessorManager.deactivate_stale_dags` (`manager.py:461-559`): DAGs whose bundle is
/// inactive (or NULL) or whose `last_parsed_time` is more than `stale_dag_threshold` behind the
/// file's last parse finish are marked stale.
pub async fn stale_after_threshold(
    pool: &PgPool,
    active_bundles: &[String],
    file_finished: &HashMap<(String, String), chrono::DateTime<chrono::Utc>>,
    threshold: f64,
) -> sqlx::Result<Vec<String>> {
    let rows: Vec<StaleDagRow> = sqlx::query_as(
        "select dag_id, bundle_name, relative_fileloc, last_parsed_time \
         from dag where not is_stale",
    )
    .fetch_all(pool)
    .await?;
    // Truncating toward zero matches the integer config seconds in the reference.
    let threshold = chrono::Duration::milliseconds((threshold.max(0.0) * 1000.0) as i64);
    let mut stale = Vec::new();
    for (dag_id, bundle_name, relative, last_parsed) in rows {
        let Some(bundle_name) = bundle_name else {
            stale.push(dag_id);
            continue;
        };
        if !active_bundles.iter().any(|name| name == &bundle_name) {
            stale.push(dag_id);
            continue;
        }
        let Some(relative) = relative else {
            continue;
        };
        let Some(last_parsed) = last_parsed else {
            continue;
        };
        let finished = file_finished_time(file_finished, &bundle_name, &relative);
        if finished.is_some_and(|finished| last_parsed + threshold < finished) {
            stale.push(dag_id);
        }
    }
    if stale.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_scalar(
        "update dag set is_stale = true \
         where dag_id = any($1) and not is_stale returning dag_id",
    )
    .bind(&stale)
    .fetch_all(pool)
    .await
}

fn file_finished_time(
    file_finished: &HashMap<(String, String), chrono::DateTime<chrono::Utc>>,
    bundle_name: &str,
    relative: &str,
) -> Option<chrono::DateTime<chrono::Utc>> {
    for candidate in Path::new(relative).ancestors() {
        let key = candidate.to_string_lossy();
        if key.is_empty() {
            break;
        }
        if let Some(finished) = file_finished.get(&(bundle_name.to_string(), key.to_string())) {
            return Some(*finished);
        }
    }
    None
}

/// `_update_import_errors` (`collection.py:386-478`): clear errors of every parsed definition
/// that has no error, upsert each error keyed by its own bundle-relative filename and flag the
/// matching DAGs.
pub async fn import_errors(
    pool: &PgPool,
    bundle_name: &str,
    files_parsed: &[String],
    errors: &[(String, String)],
) -> sqlx::Result<()> {
    let error_keys: HashSet<&str> = errors
        .iter()
        .map(|(filename, _)| filename.as_str())
        .collect();
    let clear: Vec<&String> = files_parsed
        .iter()
        .filter(|filename| !error_keys.contains(filename.as_str()))
        .collect();
    if !clear.is_empty() {
        let names: Vec<&str> = clear.into_iter().map(String::as_str).collect();
        sqlx::query("delete from import_error where bundle_name = $1 and filename = any($2)")
            .bind(bundle_name)
            .bind(&names)
            .execute(pool)
            .await?;
    }
    for (filename, stacktrace) in errors {
        sqlx::query("delete from import_error where bundle_name = $1 and filename = $2")
            .bind(bundle_name)
            .bind(filename)
            .execute(pool)
            .await?;
        sqlx::query(
            r#"
            insert into import_error (timestamp, filename, source_reference, bundle_name, stacktrace)
            values (now(), $1, $2, $3, $4)
            "#,
        )
        .bind(filename)
        .bind(filename)
        .bind(bundle_name)
        .bind(stacktrace)
        .execute(pool)
        .await?;
        sqlx::query(
            "update dag set has_import_errors = true, is_stale = true \
             where bundle_name = $1 and relative_fileloc = $2",
        )
        .bind(bundle_name)
        .bind(filename)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// `collection.py:833-835`: the columns `calculate_dagrun_date_fields` writes.
pub async fn upsert_next_run(pool: &PgPool, dag_id: &str, next: &NextRun) -> sqlx::Result<()> {
    sqlx::query(
        r#"
        update dag
           set next_dagrun = $2, next_dagrun_data_interval_start = $3,
               next_dagrun_data_interval_end = $4, next_dagrun_create_after = $5,
               next_dagrun_partition_key = $6, next_dagrun_partition_date = $7
         where dag_id = $1
        "#,
    )
    .bind(dag_id)
    .bind(next.logical_date)
    .bind(next.data_interval_start)
    .bind(next.data_interval_end)
    .bind(next.create_after)
    .bind(&next.partition_key)
    .bind(next.partition_date)
    .execute(pool)
    .await?;
    Ok(())
}

/// `_RunInfo.calculate` (`collection.py:130-206`) for one dag: the latest automated run, as the
/// native/child timetable computation expects it. Partitioned timetables pick the latest
/// `partition_key is not null` run ordered by `partition_date`/`run_after`; non-schedulable
/// Null timetables have no reference run.
pub async fn next_run_rows(pool: &PgPool) -> sqlx::Result<Vec<(String, Option<Value>)>> {
    let rows = sqlx::query(
        r#"
        select d.dag_id,
               case
                 when d.timetable_type in ('NullTimetable', 'PartitionedAtRuntime') then null
                 when d.timetable_partitioned then (
                   select json_build_object(
                            'run_after', r.run_after, 'data_interval_start', r.data_interval_start,
                            'data_interval_end', r.data_interval_end, 'logical_date', r.logical_date,
                            'partition_key', r.partition_key, 'partition_date', r.partition_date)
                     from dag_run r
                    where r.dag_id = d.dag_id and r.run_type in ('scheduled', 'backfill')
                      and r.partition_key is not null
                    order by r.partition_date is null, r.partition_date desc, r.run_after desc
                    limit 1)
                 else (
                   select json_build_object(
                            'run_after', r.run_after, 'data_interval_start', r.data_interval_start,
                            'data_interval_end', r.data_interval_end, 'logical_date', r.logical_date,
                            'partition_key', r.partition_key, 'partition_date', r.partition_date)
                     from dag_run r
                    where r.dag_id = d.dag_id and r.run_type in ('scheduled', 'backfill')
                      and r.logical_date = (
                        select max(latest.logical_date)
                          from dag_run latest
                         where latest.dag_id = d.dag_id
                           and latest.run_type in ('scheduled', 'backfill'))
                    limit 1)
               end as reference_run
          from dag d
         order by d.dag_id
        "#,
    )
    .fetch_all(pool)
    .await?;
    use sqlx::Row;
    Ok(rows
        .iter()
        .map(|row| {
            (
                row.get::<String, _>("dag_id"),
                row.try_get::<Option<Value>, _>("reference_run")
                    .unwrap_or(None),
            )
        })
        .collect())
}

/// Warning types `update_dag_parsing_results_in_db` owns (`collection.py:616-621`).
pub const WARNING_TYPES: [&str; 4] = [
    "duplicate dag id",
    "non-existent pool",
    "runtime varying value",
    "task group cycle",
];

/// `_update_dag_warnings` (`collection.py:351-384`): set-diff on `(dag_id, warning_type)` — the
/// message of an existing type is refreshed, the others are dropped.
pub async fn replace_warnings(
    pool: &PgPool,
    dag_id: &str,
    warnings: &[(String, String)],
) -> sqlx::Result<()> {
    let types: Vec<&str> = warnings.iter().map(|(kind, _)| kind.as_str()).collect();
    sqlx::query(
        "delete from dag_warning where dag_id = $1 and warning_type = any($2) and not (warning_type = any($3))",
    )
    .bind(dag_id)
    .bind(&WARNING_TYPES[..])
    .bind(&types)
    .execute(pool)
    .await?;
    for (kind, message) in warnings {
        sqlx::query(
            r#"
            insert into dag_warning (dag_id, warning_type, message, timestamp)
            values ($1, $2, $3, now())
            on conflict (dag_id, warning_type) do update
               set message = excluded.message, timestamp = excluded.timestamp
            "#,
        )
        .bind(dag_id)
        .bind(kind)
        .bind(message)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// `_build_duplicate_dag_id_warnings` (`collection.py:314-357`): a dag_id registered from another
/// file (or bundle) warns before this file overwrites it.
pub async fn duplicate_warnings(
    pool: &PgPool,
    bundle_name: &str,
    parsed: &[(String, String)],
) -> sqlx::Result<Vec<(String, String)>> {
    let mut warnings = Vec::new();
    for (dag_id, relative_fileloc) in parsed {
        let existing: Option<(String, Option<String>)> = sqlx::query_as(
            "select bundle_name, relative_fileloc from dag where dag_id = $1 and not is_stale",
        )
        .bind(dag_id)
        .fetch_optional(pool)
        .await?;
        let Some((existing_bundle, existing_file)) = existing else {
            continue;
        };
        if existing_bundle == bundle_name
            && existing_file.as_deref() == Some(relative_fileloc.as_str())
        {
            continue;
        }
        let message = format!(
            "Also registered from '{}' (bundle: '{}'), which is now overwritten by this file. See the FAQ on duplicate dag_id warnings for details.",
            existing_file.unwrap_or_default(),
            existing_bundle
        );
        warnings.push((dag_id.clone(), message));
    }
    Ok(warnings)
}

/// `_claim_priority_files` (`manager.py:691-704`): claim the reparse requests of known bundles and
/// delete them; a request for a bundle this processor does not own stays for its owner.
pub async fn claim_priority_files(
    pool: &PgPool,
    bundle_names: &[String],
) -> sqlx::Result<Vec<(String, String)>> {
    sqlx::query_as(
        "delete from dag_priority_parsing_request where bundle_name = any($1) \
         returning bundle_name, relative_fileloc",
    )
    .bind(bundle_names)
    .fetch_all(pool)
    .await
}

/// One claimed `dag_processor` callback: the request class and its JSON payload, as stored by
/// `DagProcessorCallback` (`models/callback.py:331-350`).
pub struct CallbackRow {
    pub bundle_name: String,
    pub req_class: String,
    pub req_data: String,
}

/// `_fetch_callbacks_from_db` (`manager.py:722-761`): claim the requests of known bundles by
/// priority and delete them, leaving the rest for another processor. `data` is the FAB
/// `ExtendedJSON` envelope (`{"__var": {...}, "__type": "dict"}`).
pub async fn claim_callbacks(
    pool: &PgPool,
    bundle_names: &[String],
    limit: i64,
) -> sqlx::Result<Vec<CallbackRow>> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        r#"
        delete from callback
         where id in (
               select id from callback
                where type = 'dag_processor' and bundle_name = any($1)
                order by priority_weight desc, created_at, id
                limit $2
                  for update skip locked
         )
        returning bundle_name, data #>> '{__var,req_class}', data #>> '{__var,req_data}'
        "#,
    )
    .bind(bundle_names)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(bundle_name, req_class, req_data)| CallbackRow {
            bundle_name,
            req_class,
            req_data,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_scheduler_warning_type_is_not_owned_by_the_dag_processor() {
        // The Rust scheduler records "scheduler unsupported feature" in dag_warning; a reparse
        // must not delete it, which holds because `_update_dag_warnings` only touches this list.
        assert!(!WARNING_TYPES.contains(&"scheduler unsupported feature"));
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGPROC_DSN"]
    async fn replace_warnings_keeps_foreign_warning_types() {
        let dsn = std::env::var("AIRFLOW_DAGPROC_DSN").expect("AIRFLOW_DAGPROC_DSN");
        // One connection, so the temp table is visible to every query of replace_warnings.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
            .expect("connect");
        sqlx::raw_sql(
            r#"
            create temp table dag_warning (
                dag_id varchar(250) not null,
                warning_type varchar(100) not null,
                message text,
                timestamp timestamptz,
                primary key (dag_id, warning_type)
            );
            insert into dag_warning (dag_id, warning_type, message) values
                ('d1', 'scheduler unsupported feature', 'written by the Rust scheduler'),
                ('d1', 'duplicate dag id', 'stale dag-processor warning');
            "#,
        )
        .execute(&pool)
        .await
        .expect("fixture");

        replace_warnings(
            &pool,
            "d1",
            &[("non-existent pool".to_string(), "new warning".to_string())],
        )
        .await
        .expect("replace warnings");

        let types: Vec<String> = sqlx::query_scalar(
            "select warning_type from dag_warning where dag_id = 'd1' order by 1",
        )
        .fetch_all(&pool)
        .await
        .expect("read back");
        assert_eq!(
            types,
            ["non-existent pool", "scheduler unsupported feature"],
            "the scheduler's warning survives and the stale dag-processor one does not"
        );
    }
}
