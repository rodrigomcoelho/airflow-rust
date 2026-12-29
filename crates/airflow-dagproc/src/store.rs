//! The `dag`/`import_error`/staleness writes the manager owns besides the per-document writes.

use std::collections::HashMap;
use std::path::Path;

use airflow_dagrow::NextRun;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};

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

/// `clear_orphaned_import_errors` (`manager.py`): a file that is gone has no error any more.
/// `live` holds the parse units and the definitions inside them.
pub async fn clear_orphaned_import_errors(
    pool: &PgPool,
    bundle_name: &str,
    live: &[String],
) -> sqlx::Result<()> {
    sqlx::query("delete from import_error where bundle_name = $1 and filename <> all($2)")
        .bind(bundle_name)
        .bind(live)
        .execute(pool)
        .await?;
    Ok(())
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
/// matching DAGs. Batched for one file inside its transaction: one delete, one insert, one flag.
pub async fn import_errors(
    tx: &mut Transaction<'_, Postgres>,
    bundle_name: &str,
    files_parsed: &[String],
    errors: &[(String, String)],
) -> sqlx::Result<()> {
    let mut cleared: Vec<&str> = files_parsed.iter().map(String::as_str).collect();
    cleared.extend(errors.iter().map(|(filename, _)| filename.as_str()));
    if !cleared.is_empty() {
        sqlx::query("delete from import_error where bundle_name = $1 and filename = any($2)")
            .bind(bundle_name)
            .bind(&cleared)
            .execute(&mut **tx)
            .await?;
    }
    if errors.is_empty() {
        return Ok(());
    }
    // A filename can only have one row: keep the last traceback, like the reference dict.
    let mut last: HashMap<&str, &str> = HashMap::new();
    for (filename, stacktrace) in errors {
        last.insert(filename.as_str(), stacktrace.as_str());
    }
    let filenames: Vec<&str> = last.keys().copied().collect();
    let stacktraces: Vec<&str> = last.values().copied().collect();
    sqlx::query(
        r#"
        insert into import_error (timestamp, filename, source_reference, bundle_name, stacktrace)
        select now(), v.filename, v.filename, $1, v.stacktrace
          from unnest($2::text[], $3::text[]) as v(filename, stacktrace)
        "#,
    )
    .bind(bundle_name)
    .bind(&filenames)
    .bind(&stacktraces)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "update dag set has_import_errors = true, is_stale = true \
         where bundle_name = $1 and relative_fileloc = any($2)",
    )
    .bind(bundle_name)
    .bind(&filenames)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `collection.py:833-835`: the columns `calculate_dagrun_date_fields` writes, for every Dag of
/// one batch in a single statement.
pub async fn upsert_next_runs(pool: &PgPool, rows: &[(String, NextRun)]) -> sqlx::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    // The scheduler updates `dag` rows too: lock them in one order (dag_id) so the two can
    // never deadlock on a batch.
    let mut rows: Vec<&(String, NextRun)> = rows.iter().collect();
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    rows.dedup_by(|left, right| left.0 == right.0);
    let dag_ids: Vec<String> = rows.iter().map(|(dag_id, _)| dag_id.clone()).collect();
    let next: Vec<&NextRun> = rows.iter().map(|(_, next)| next).collect();
    let mut tx = pool.begin().await?;
    sqlx::query("select dag_id from dag where dag_id = any($1) order by dag_id for update")
        .bind(&dag_ids)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        r#"
        update dag d
           set next_dagrun = v.next_dagrun,
               next_dagrun_data_interval_start = v.next_dagrun_data_interval_start,
               next_dagrun_data_interval_end = v.next_dagrun_data_interval_end,
               next_dagrun_create_after = v.next_dagrun_create_after,
               next_dagrun_partition_key = v.next_dagrun_partition_key,
               next_dagrun_partition_date = v.next_dagrun_partition_date
          from unnest(
                 $1::text[], $2::timestamptz[], $3::timestamptz[], $4::timestamptz[],
                 $5::timestamptz[], $6::text[], $7::timestamptz[]
               ) as v(
                 dag_id, next_dagrun, next_dagrun_data_interval_start,
                 next_dagrun_data_interval_end, next_dagrun_create_after,
                 next_dagrun_partition_key, next_dagrun_partition_date
               )
         where d.dag_id = v.dag_id
        "#,
    )
    .bind(&dag_ids)
    .bind(
        next.iter()
            .map(|next| next.logical_date)
            .collect::<Vec<_>>(),
    )
    .bind(
        next.iter()
            .map(|next| next.data_interval_start)
            .collect::<Vec<_>>(),
    )
    .bind(
        next.iter()
            .map(|next| next.data_interval_end)
            .collect::<Vec<_>>(),
    )
    .bind(
        next.iter()
            .map(|next| next.create_after)
            .collect::<Vec<_>>(),
    )
    .bind(
        next.iter()
            .map(|next| next.partition_key.clone())
            .collect::<Vec<_>>(),
    )
    .bind(
        next.iter()
            .map(|next| next.partition_date)
            .collect::<Vec<_>>(),
    )
    // Same connection as the locks above: a second connection would wait on them forever.
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// `_RunInfo.calculate` (`collection.py:130-206`) for the given Dags: the latest automated run, as
/// the native/child timetable computation expects it. Partitioned timetables pick the latest
/// `partition_key is not null` run ordered by `partition_date`/`run_after`; non-schedulable
/// Null timetables have no reference run. Read per file, when it is written, so a run the
/// scheduler created meanwhile is never missed.
pub async fn next_run_rows(
    pool: &PgPool,
    dag_ids: &[String],
) -> sqlx::Result<Vec<(String, Option<Value>)>> {
    if dag_ids.is_empty() {
        return Ok(Vec::new());
    }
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
         where d.dag_id = any($1)
         order by d.dag_id
        "#,
    )
    .bind(dag_ids)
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

/// `_update_dag_warnings`: replace the managed warnings of every Dag of one file, batched into
/// one delete and one insert inside the file's transaction.
pub async fn replace_warnings(
    tx: &mut Transaction<'_, Postgres>,
    rows: &[(String, Vec<(String, String)>)],
) -> sqlx::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let dag_ids: Vec<&str> = rows.iter().map(|(dag_id, _)| dag_id.as_str()).collect();
    // (dag_id, warning_type) is the primary key: the same pair can come twice (two warnings of
    // one type for a Dag, or the same dag_id twice in one file), and the upsert would fail with
    // "cannot affect row a second time". The last message wins, like `session.merge`.
    let mut kept: Vec<(&str, &str, &str)> = Vec::new();
    let mut position: HashMap<(&str, &str), usize> = HashMap::new();
    for (dag_id, warnings) in rows {
        for (kind, message) in warnings {
            let key = (dag_id.as_str(), kind.as_str());
            match position.get(&key) {
                Some(index) => kept[*index] = (dag_id, kind, message),
                None => {
                    position.insert(key, kept.len());
                    kept.push((dag_id, kind, message));
                }
            }
        }
    }
    let kept_dags: Vec<&str> = kept.iter().map(|(dag_id, _, _)| *dag_id).collect();
    let kept_types: Vec<&str> = kept.iter().map(|(_, kind, _)| *kind).collect();
    let messages: Vec<&str> = kept.iter().map(|(_, _, message)| *message).collect();
    sqlx::query(
        r#"
        delete from dag_warning w
         where w.dag_id = any($1)
           and w.warning_type = any($2)
           and not exists (
             select 1 from unnest($3::text[], $4::text[]) as keep(dag_id, warning_type)
              where keep.dag_id = w.dag_id and keep.warning_type = w.warning_type)
        "#,
    )
    .bind(&dag_ids)
    .bind(&WARNING_TYPES[..])
    .bind(&kept_dags)
    .bind(&kept_types)
    .execute(&mut **tx)
    .await?;
    if kept_dags.is_empty() {
        return Ok(());
    }
    sqlx::query(
        r#"
        insert into dag_warning (dag_id, warning_type, message, timestamp)
        select v.dag_id, v.warning_type, v.message, now()
          from unnest($1::text[], $2::text[], $3::text[]) as v(dag_id, warning_type, message)
        on conflict (dag_id, warning_type) do update
           set message = excluded.message, timestamp = excluded.timestamp
        "#,
    )
    .bind(&kept_dags)
    .bind(&kept_types)
    .bind(&messages)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `_build_duplicate_dag_id_warnings` (`collection.py:314-357`): a dag_id registered from another
/// file (or bundle) warns before this file overwrites it.
pub async fn duplicate_warnings(
    pool: &PgPool,
    bundle_name: &str,
    parsed: &[(String, String)],
) -> sqlx::Result<Vec<(String, String)>> {
    let dag_ids: Vec<&str> = parsed.iter().map(|(dag_id, _)| dag_id.as_str()).collect();
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "select dag_id, bundle_name, relative_fileloc from dag \
         where dag_id = any($1) and not is_stale",
    )
    .bind(&dag_ids)
    .fetch_all(pool)
    .await?;
    let registered: HashMap<String, (String, Option<String>)> = rows
        .into_iter()
        .map(|(dag_id, bundle, file)| (dag_id, (bundle, file)))
        .collect();
    let mut warnings = Vec::new();
    for (dag_id, relative_fileloc) in parsed {
        let Some((existing_bundle, existing_file)) = registered.get(dag_id) else {
            continue;
        };
        if *existing_bundle == bundle_name
            && existing_file.as_deref() == Some(relative_fileloc.as_str())
        {
            continue;
        }
        let message = format!(
            "Also registered from '{}' (bundle: '{}'), which is now overwritten by this file. See the FAQ on duplicate dag_id warnings for details.",
            existing_file.as_deref().unwrap_or_default(),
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

        let mut tx = pool.begin().await.expect("transaction");
        replace_warnings(
            &mut tx,
            &[(
                "d1".to_string(),
                vec![("non-existent pool".to_string(), "new warning".to_string())],
            )],
        )
        .await
        .expect("replace warnings");
        tx.commit().await.expect("commit");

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
