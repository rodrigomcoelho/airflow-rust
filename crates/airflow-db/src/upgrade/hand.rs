//! Revisions whose offline Alembic SQL differs from the online run on PostgreSQL.
//!
//! Every entry is documented in `docs/research/schema-migrations.md`; the generated SQL stays
//! in `assets/upgrade.sql` as reference but is never executed for these revisions.
//!
//! Most hand ports keep the generated DDL and only replace the Python data step the offline
//! renderer could not run (it prints a warning, drops rows or emits a row-by-row loop once).
//! [`splice`] cuts the generated segment at a marker so the DDL around it still comes from the
//! reference.

use std::io::Read;

use chrono::{DateTime, Utc};
use flate2::read::ZlibDecoder;
use serde_json::Value;
use sqlx::{Acquire, Postgres, Row, Transaction};

use super::MigrateError;
use super::pickle;

type Tx<'a> = Transaction<'a, Postgres>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandPort {
    /// d59cbbef95eb: the UUID backfill for task_instance.id loops in batches.
    TaskInstanceUuid,
    /// e39a26ac59f6: offline drops the dag_run.conf data instead of converting it.
    DagRunConf,
    /// 7645189f3479: offline emits the row-by-row try_id loop once (it does nothing).
    TaskInstanceHistoryTryId,
    /// 808787349f22: offline deletes every deadline row instead of converting it.
    DeadlineCallback,
    /// e812941398f4: offline deletes every deadline row instead of creating callbacks.
    DeadlineToCallback,
    /// 8812eb67b63c: offline only prints the manual interval conversion.
    DeadlineInterval,
    /// 55297ae24532: offline skips the deadline_alert extraction from serialized Dags.
    DeadlineAlerts,
    /// 1d6611b6ab7c: offline adds bundle_name without backfilling it.
    CallbackBundleName,
    /// b2f1a9c7d4e0: offline drops the queued asset events instead of rebuilding them.
    AdrqAssetEvent,
    /// e7c2a91bd540: offline skips the source-schema guard the migration relies on.
    UnifyTaskAttemptOwnership,
}

/// Revisions whose generated SQL is replaced by a hand port.
pub const HAND_PORTED: &[&str] = &[
    "d59cbbef95eb",
    "e39a26ac59f6",
    "7645189f3479",
    "808787349f22",
    "e812941398f4",
    "55297ae24532",
    "8812eb67b63c",
    "1d6611b6ab7c",
    "b2f1a9c7d4e0",
    "e7c2a91bd540",
];

pub fn hand_port(revision: &str) -> Option<HandPort> {
    if !HAND_PORTED.contains(&revision) {
        return None;
    }
    match revision {
        "d59cbbef95eb" => Some(HandPort::TaskInstanceUuid),
        "e39a26ac59f6" => Some(HandPort::DagRunConf),
        "7645189f3479" => Some(HandPort::TaskInstanceHistoryTryId),
        "808787349f22" => Some(HandPort::DeadlineCallback),
        "e812941398f4" => Some(HandPort::DeadlineToCallback),
        "55297ae24532" => Some(HandPort::DeadlineAlerts),
        "8812eb67b63c" => Some(HandPort::DeadlineInterval),
        "1d6611b6ab7c" => Some(HandPort::CallbackBundleName),
        "b2f1a9c7d4e0" => Some(HandPort::AdrqAssetEvent),
        "e7c2a91bd540" => Some(HandPort::UnifyTaskAttemptOwnership),
        _ => None,
    }
}

impl HandPort {
    pub async fn run(self, tx: &mut Tx<'_>, generated: &'static str) -> Result<(), MigrateError> {
        match self {
            HandPort::TaskInstanceUuid => task_instance_uuid(tx, generated).await,
            HandPort::DagRunConf => dag_run_conf(tx, generated).await,
            HandPort::TaskInstanceHistoryTryId => task_instance_history_try_id(tx, generated).await,
            HandPort::DeadlineCallback => deadline_callback(tx).await,
            HandPort::DeadlineToCallback => deadline_to_callback(tx, generated).await,
            HandPort::DeadlineAlerts => deadline_alerts(tx, generated).await,
            HandPort::DeadlineInterval => deadline_interval(tx).await,
            HandPort::CallbackBundleName => callback_bundle_name(tx, generated).await,
            HandPort::AdrqAssetEvent => adrq_asset_event(tx, generated).await,
            HandPort::UnifyTaskAttemptOwnership => {
                unify_task_attempt_ownership(tx, generated).await
            }
        }
    }
}

/// Cut `segment` at `marker` into the text before it and the text after it. A missing marker
/// means the generated asset changed shape and the hand port must be reviewed.
fn splice(
    segment: &'static str,
    marker: &str,
) -> Result<(&'static str, &'static str), MigrateError> {
    segment
        .split_once(marker)
        .ok_or_else(|| marker_missing(marker))
}

fn marker_missing(marker: &str) -> MigrateError {
    protocol(format!(
        "hand port marker not found in the generated SQL: {marker:?}"
    ))
}

fn protocol(message: impl Into<String>) -> MigrateError {
    MigrateError::Database(sqlx::Error::Protocol(message.into()))
}

/// `[database] migration_batch_size`, the batch the reference uses for row rewrites.
fn migration_batch_size() -> i64 {
    airflow_config::get("database", "migration_batch_size")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(1000)
}

/// Replace the first `LIMIT <number>` with `LIMIT $1`, so a rendered offline statement takes the
/// configured batch size at runtime like the reference's `bindparams(batch_size=...)`.
fn parameterize_limit(sql: &str) -> Result<String, MigrateError> {
    let start = sql.find("LIMIT ").ok_or_else(|| marker_missing("LIMIT "))? + "LIMIT ".len();
    let digits = sql[start..]
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(sql.len() - start);
    if digits == 0 {
        return Err(marker_missing("LIMIT <number>"));
    }
    Ok(format!(
        "{}LIMIT $1{}",
        &sql[..start - "LIMIT ".len()],
        &sql[start + digits..]
    ))
}

/// `uuid6.uuid7()` as SQL: 48-bit unix milliseconds, version 7, random tail (the same expression
/// the 0138 migration uses for PostgreSQL).
const UUID7_SQL: &str = "(lpad(to_hex((extract(epoch from clock_timestamp()) * 1000)::bigint), 12, '0') \
     || '7' || replace(substr(gen_random_uuid()::text, 16), '-', ''))::uuid";

async fn raw(tx: &mut Tx<'_>, sql: impl Into<String>) -> Result<(), MigrateError> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into()))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// d59cbbef95eb (`0042_3_0_0_add_uuid_primary_key_to_task_instance_`): the reference fills
/// `task_instance.id` in a loop of `LIMIT batch_size` CTE updates until none is left; offline
/// renders one iteration and its `print()` output.
async fn task_instance_uuid(tx: &mut Tx<'_>, generated: &'static str) -> Result<(), MigrateError> {
    let (pre, rest) = splice(generated, "processing batch 1\n")?;
    let (update, post) = rest
        .trim_start()
        .split_once(";\n")
        .ok_or_else(|| marker_missing("0042 update statement"))?;
    let update = parameterize_limit(update.trim_start())?;
    raw(tx, pre).await?;
    let batch_size = migration_batch_size();
    loop {
        let result = sqlx::query(sqlx::AssertSqlSafe(update.clone()))
            .bind(batch_size)
            .execute(&mut **tx)
            .await?;
        if result.rows_affected() == 0 {
            break;
        }
    }
    raw(tx, post).await
}

/// e39a26ac59f6 (`0055_3_0_0_remove_pickled_data_from_dagrun_table`): offline sets conf_json to
/// NULL and drops conf. Online unpickles every conf, keeps rows whose value json.dumps accepts,
/// and drops the column.
async fn dag_run_conf(tx: &mut Tx<'_>, generated: &'static str) -> Result<(), MigrateError> {
    let (pre, rest) = splice(
        generated,
        "------------\n--  WARNING: Unable to migrate the data in the 'conf' column",
    )?;
    let (_, post) = rest
        .split_once("ALTER TABLE dag_run DROP COLUMN conf;")
        .ok_or_else(|| marker_missing("ALTER TABLE dag_run DROP COLUMN conf;"))?;
    raw(tx, pre).await?;
    let batch_size = migration_batch_size();
    let mut last_id: i32 = i32::MIN;
    loop {
        let rows = sqlx::query(
            "select id, conf from dag_run \
             where id > $1 and conf is not null and conf <> '\\x80057D942E'::bytea \
             order by id limit $2",
        )
        .bind(last_id)
        .bind(batch_size)
        .fetch_all(&mut **tx)
        .await?;
        if rows.is_empty() {
            break;
        }
        let mut ids: Vec<i32> = Vec::new();
        let mut documents: Vec<String> = Vec::new();
        let mut failed: Vec<i32> = Vec::new();
        for row in rows {
            last_id = row.try_get("id")?;
            let conf: Option<Vec<u8>> = row.get("conf");
            let Some(conf) = conf else { continue };
            // A value the reference's json.dumps would reject stays NULL.
            match pickle::loads(&conf) {
                Ok(value) => {
                    ids.push(last_id);
                    documents.push(json_safe(value).to_string());
                }
                Err(_) => failed.push(last_id),
            }
        }
        if !ids.is_empty() {
            write_confs(tx, &ids, &documents, &mut failed).await?;
        }
        if !failed.is_empty() {
            failed.sort_unstable();
            println!(
                "could not convert dag run conf for {} records (dag_run ids: {}). batch ends at {}",
                failed.len(),
                failed
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", "),
                last_id
            );
        }
    }
    raw(tx, "ALTER TABLE dag_run DROP COLUMN conf;").await?;
    raw(tx, post).await
}

/// `_json_safe`: strip embedded NUL characters from every string and mapping key, because
/// PostgreSQL JSONB cannot store them and the cast would abort the whole migration.
fn json_safe(value: Value) -> Value {
    match value {
        Value::String(text) => Value::String(text.replace('\0', "")),
        Value::Array(items) => Value::Array(items.into_iter().map(json_safe).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (key.replace('\0', ""), json_safe(value)))
                .collect(),
        ),
        other => other,
    }
}

/// One `UPDATE ... FROM (VALUES)` per batch. A document the database rejects (or a duplicate
/// id) must not abort the migration: retry the batch row by row under savepoints, like the
/// reference's per-row try/except.
async fn write_confs(
    tx: &mut Tx<'_>,
    ids: &[i32],
    documents: &[String],
    failed: &mut Vec<i32>,
) -> Result<(), MigrateError> {
    let mut savepoint = tx.begin().await?;
    let result = sqlx::query(
        "update dag_run set conf_json = v.document::jsonb \
         from (select unnest($1::int[]) as id, unnest($2::text[]) as document) v \
         where dag_run.id = v.id",
    )
    .bind(ids)
    .bind(documents)
    .execute(&mut *savepoint)
    .await;
    match result {
        Ok(_) => {
            savepoint.commit().await?;
            return Ok(());
        }
        Err(_) => savepoint.rollback().await?,
    }
    for (id, document) in ids.iter().zip(documents) {
        let mut row = tx.begin().await?;
        match sqlx::query("update dag_run set conf_json = $1::jsonb where id = $2")
            .bind(document)
            .bind(id)
            .execute(&mut *row)
            .await
        {
            Ok(_) => row.commit().await?,
            Err(_) => {
                row.rollback().await?;
                failed.push(*id);
            }
        }
    }
    Ok(())
}

/// 7645189f3479 (`0060_3_0_0_add_try_id_to_ti_and_tih`): the reference mints one UUID7 per
/// task_instance_history row in Python; the offline renderer runs the loop over a mock result
/// (no rows) and the following `SET NOT NULL` fails on any non-empty table.
async fn task_instance_history_try_id(
    tx: &mut Tx<'_>,
    generated: &'static str,
) -> Result<(), MigrateError> {
    let (pre, rest) = splice(
        generated,
        "SELECT id FROM task_instance_history WHERE try_id IS NULL;",
    )?;
    raw(tx, pre).await?;
    raw(
        tx,
        format!("UPDATE task_instance_history SET try_id = {UUID7_SQL} WHERE try_id IS NULL;"),
    )
    .await?;
    raw(tx, rest).await
}

/// 808787349f22 (`0080_3_1_0_modify_deadline_callback_schema`): offline deletes every deadline
/// row and adds a NOT NULL callback. Online folds callback path + kwargs into the serialized
/// AsyncCallback envelope in place.
async fn deadline_callback(tx: &mut Tx<'_>) -> Result<(), MigrateError> {
    raw(tx, "ALTER TABLE deadline ADD COLUMN callback_new JSON;").await?;
    raw(
        tx,
        "UPDATE deadline SET callback_new = json_build_object(\
             '__data__', json_build_object(\
                 'path', coalesce(callback, ''), \
                 'kwargs', case \
                     when callback_kwargs is null then '{}'::json \
                     when json_typeof(callback_kwargs) = 'object' then callback_kwargs \
                     when json_typeof(callback_kwargs) = 'string' and callback_kwargs #>> '{}' <> '' \
                         then (callback_kwargs #>> '{}')::json \
                     else '{}'::json end\
             ), \
             '__classname__', 'airflow.sdk.definitions.deadline.AsyncCallback', \
             '__version__', 0\
         );",
    )
    .await?;
    raw(
        tx,
        "ALTER TABLE deadline DROP COLUMN callback;\
         ALTER TABLE deadline DROP COLUMN callback_kwargs;\
         ALTER TABLE deadline RENAME callback_new TO callback;\
         ALTER TABLE deadline ALTER COLUMN callback SET NOT NULL;",
    )
    .await
}

/// e812941398f4 (`0094_3_2_0_replace_deadline_inline_callback_with_fkey`): offline deletes the
/// deadline rows. The reference converts them into `callback` rows with a batched writable CTE;
/// the port runs the same statement.
async fn deadline_to_callback(
    tx: &mut Tx<'_>,
    generated: &'static str,
) -> Result<(), MigrateError> {
    let (pre, rest) = splice(
        generated,
        "------------\n--  WARNING: Unable to migrate the data in the deadline table",
    )?;
    let (_, post) = rest
        .split_once("ALTER TABLE deadline ALTER COLUMN missed SET NOT NULL;")
        .ok_or_else(|| marker_missing("ALTER TABLE deadline ALTER COLUMN missed SET NOT NULL;"))?;
    raw(tx, pre).await?;
    let batch_size = migration_batch_size();
    let mut last_id = "00000000-0000-0000-0000-000000000000".to_string();
    loop {
        let rows = sqlx::query(
            r#"
            WITH batch AS (
                SELECT
                    d.id AS deadline_id,
                    gen_random_uuid() AS callback_id,
                    COALESCE(dr.dag_id, '') AS dag_id,
                    COALESCE(d.callback::jsonb->'__data__'->>'path', '') AS cb_path,
                    COALESCE(NULLIF(d.callback::jsonb->'__data__'->'kwargs', 'null'::jsonb), '{}'::jsonb) AS cb_kwargs,
                    CASE
                        WHEN d.callback_state IN ('success', 'failed') THEN d.callback_state
                        ELSE 'pending'
                    END AS cb_state,
                    COALESCE(d.callback_state IN ('success', 'failed'), FALSE) AS missed
                FROM deadline d
                LEFT JOIN dag_run dr ON d.dagrun_id = dr.id
                WHERE d.id > $1::uuid
                ORDER BY d.id
                LIMIT $2
            ),
            ins AS (
                INSERT INTO callback (id, type, fetch_method, data, state, priority_weight, created_at)
                SELECT
                    b.callback_id,
                    'triggerer',
                    'import_path',
                    json_build_object(
                        '__var', json_build_object(
                            'path', b.cb_path,
                            'kwargs', b.cb_kwargs,
                            'prefix', 'deadline_alerts',
                            'dag_id', b.dag_id
                        ),
                        '__type', 'dict'
                    )::json,
                    b.cb_state,
                    1,
                    now()
                FROM batch b
            )
            UPDATE deadline d
            SET callback_id = b.callback_id,
                missed = b.missed
            FROM batch b
            WHERE d.id = b.deadline_id
            RETURNING d.id::text
            "#,
        )
        .bind(&last_id)
        .bind(batch_size)
        .fetch_all(&mut **tx)
        .await?;
        if rows.is_empty() {
            break;
        }
        let count = rows.len() as i64;
        last_id = rows
            .iter()
            .map(|row| row.get::<String, _>(0))
            .max()
            .unwrap_or(last_id);
        if count < batch_size {
            break;
        }
    }
    // The reference repairs rows the CTE could not convert before the NOT NULL alters.
    raw(
        tx,
        "UPDATE deadline SET missed = FALSE WHERE missed IS NULL;",
    )
    .await?;
    raw(
        tx,
        format!("ALTER TABLE deadline ALTER COLUMN missed SET NOT NULL;{post}"),
    )
    .await
}

/// 8812eb67b63c (`0117_3_3_0_change_deadline_interval_to_json`): offline only prints the
/// manual conversion; the online path retypes the column with `to_json` and wraps the numeric
/// value in the serialized `timedelta` envelope.
async fn deadline_interval(tx: &mut Tx<'_>) -> Result<(), MigrateError> {
    raw(
        tx,
        "ALTER TABLE deadline_alert ALTER COLUMN \"interval\" TYPE JSON USING to_json(\"interval\");",
    )
    .await?;
    raw(
        tx,
        "UPDATE deadline_alert \
         SET \"interval\" = json_build_object(\
             '__classname__', 'datetime.timedelta', \
             '__version__', 2, \
             '__data__', (\"interval\"::text)::float\
         ) \
         WHERE jsonb_typeof(\"interval\"::jsonb) = 'number';",
    )
    .await
}

/// 1d6611b6ab7c (`0109_3_2_0_add_bundle_name_to_callback_table`): offline skips the backfill of
/// the dag-processor callback rows.
async fn callback_bundle_name(
    tx: &mut Tx<'_>,
    generated: &'static str,
) -> Result<(), MigrateError> {
    let (pre, _) = splice(
        generated,
        "            --  WARNING: Unable to backfill callback.bundle_name",
    )?;
    raw(tx, pre).await?;
    raw(
        tx,
        "with rows as ( \
             select id, \
                 case \
                     when jsonb_typeof(data) = 'string' then (data #>> '{}')::jsonb \
                     when data ->> '__type' = 'dict' then data -> '__var' \
                     else data \
                 end as doc \
             from callback \
             where type = 'dag_processor' and bundle_name is null \
         ), req as ( \
             select id, \
                 case \
                     when jsonb_typeof(doc -> 'req_data') = 'string' then (doc ->> 'req_data')::jsonb \
                     when doc -> 'req_data' ->> '__type' = 'dict' then doc -> 'req_data' -> '__var' \
                     when jsonb_typeof(doc -> 'req_data') = 'object' then doc -> 'req_data' \
                     else null \
                 end as value \
             from rows \
         ) \
         update callback set bundle_name = req.value ->> 'bundle_name' \
         from req \
         where callback.id = req.id and req.value is not null \
           and jsonb_typeof(req.value) = 'object' \
           and req.value ->> 'bundle_name' is not null;",
    )
    .await
}

/// b2f1a9c7d4e0 (`0128_3_4_0_add_asset_event_id_to_adrq`): offline drops the pending queued
/// events. Online stages a per-event expansion, clears the queue, and repopulates it after the
/// key change.
async fn adrq_asset_event(tx: &mut Tx<'_>, generated: &'static str) -> Result<(), MigrateError> {
    let (pre, rest) = splice(
        generated,
        "------------\n--  WARNING: asset_dag_run_queue cannot be rebuilt",
    )?;
    let (_, post) = rest
        .split_once("DELETE FROM asset_dag_run_queue;")
        .ok_or_else(|| marker_missing("DELETE FROM asset_dag_run_queue;"))?;
    raw(tx, pre).await?;
    let floor_min = DateTime::from_timestamp(0, 0).unwrap_or_default();
    sqlx::query(sqlx::AssertSqlSafe(
        include_str!("../../assets/upgrade/b2f1a9c7d4e0_stage.sql").to_string(),
    ))
    .bind(floor_min)
    .execute(&mut **tx)
    .await?;
    raw(tx, "DELETE FROM asset_dag_run_queue;").await?;
    raw(tx, post).await?;
    raw(
        tx,
        "INSERT INTO asset_dag_run_queue (asset_id, target_dag_id, asset_event_id, created_at) \
         SELECT asset_id, target_dag_id, asset_event_id, now() FROM _adrq_migration_staging;\
         DROP TABLE _adrq_migration_staging;",
    )
    .await
}

/// Cut the structlog line a migration printed into the offline SQL stream (it is not SQL).
fn cut_log_line(text: &str) -> &str {
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let bytes = line.as_bytes();
        if bytes.len() > 20
            && bytes[..4].iter().all(u8::is_ascii_digit)
            && bytes[4] == b'-'
            && bytes[7] == b'-'
            && bytes[10] == b'T'
            && bytes[13] == b':'
        {
            return &text[..offset];
        }
        offset += line.len();
    }
    text
}

fn zlib_json(blob: &[u8]) -> Result<Value, String> {
    let mut decoder = ZlibDecoder::new(blob);
    let mut bytes = Vec::new();
    decoder
        .read_to_end(&mut bytes)
        .map_err(|err| format!("zlib: {err}"))?;
    serde_json::from_slice(&bytes).map_err(|err| format!("json: {err}"))
}

fn interval_seconds(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

/// 55297ae24532 (`0101_3_2_0_ui_improvements_for_deadlines`): offline skips the extraction of
/// DeadlineAlert definitions from serialized Dags, writes NULL timestamps, and cannot backfill
/// `deadline.deadline_alert_id`. Online parses each serialized Dag, stores one `deadline_alert`
/// row per alert, points the Dag runs' deadline rows at it and rewrites the document's deadline
/// field to the alert UUIDs.
///
/// Known limit: for a compressed `serialized_dag` row the document is not rewritten (the
/// reference recompresses a Python-formatted `json.dumps`); the port's startup sweep
/// decompresses such rows instead.
async fn deadline_alerts(tx: &mut Tx<'_>, generated: &'static str) -> Result<(), MigrateError> {
    let (pre, rest) = splice(generated, "UPDATE deadline\n            SET created_at")?;
    let (_, tail) = rest
        .split_once("ALTER TABLE deadline ALTER COLUMN created_at SET NOT NULL;")
        .ok_or_else(|| {
            marker_missing("ALTER TABLE deadline ALTER COLUMN created_at SET NOT NULL;")
        })?;
    raw(tx, pre).await?;
    raw(
        tx,
        "UPDATE deadline SET created_at = now(), last_updated_at = now() \
         WHERE created_at IS NULL OR last_updated_at IS NULL;",
    )
    .await?;
    migrate_deadline_alerts(tx).await?;
    raw(
        tx,
        format!(
            "ALTER TABLE deadline ALTER COLUMN created_at SET NOT NULL;{}",
            cut_log_line(tail)
        ),
    )
    .await
}

async fn migrate_deadline_alerts(tx: &mut Tx<'_>) -> Result<(), MigrateError> {
    let batch_size = migration_batch_size();
    let mut last_id = "00000000-0000-0000-0000-000000000000".to_string();
    loop {
        // Ids first: a batch of whole serialized documents can be gigabytes.
        let ids: Vec<String> = sqlx::query_scalar(
            r#"
            select id::text
            from serialized_dag
            where id > $1::uuid
              and (
                data_compressed is not null
                or (
                  data is not null
                  and (data::jsonb -> 'dag' -> 'deadline') is not null
                  and (data::jsonb -> 'dag' -> 'deadline') != 'null'::jsonb
                  and (data::jsonb -> 'dag' -> 'deadline') != '[]'::jsonb
                )
              )
            order by id
            limit $2
            "#,
        )
        .bind(&last_id)
        .bind(batch_size)
        .fetch_all(&mut **tx)
        .await?;
        if ids.is_empty() {
            break;
        }
        for id in ids {
            last_id = id;
            migrate_deadline_alert(tx, &last_id).await?;
        }
    }
    Ok(())
}

/// One serialized Dag: insert its DeadlineAlerts, point its runs' deadline rows at them and
/// rewrite the document's deadline field to the alert UUIDs (the reference recompresses a
/// compressed row; the port stores the decoded document uncompressed instead, which the
/// startup sweep would do anyway).
async fn migrate_deadline_alert(
    tx: &mut Tx<'_>,
    serialized_dag_id: &str,
) -> Result<(), MigrateError> {
    let row = sqlx::query(
        "select dag_id, data::text as data, data_compressed, created_at \
         from serialized_dag where id = $1::uuid",
    )
    .bind(serialized_dag_id)
    .fetch_one(&mut **tx)
    .await?;
    let dag_id: String = row.get("dag_id");
    let data: Option<String> = row.get("data");
    let compressed: Option<Vec<u8>> = row.get("data_compressed");
    let created_at: Option<DateTime<Utc>> = row.get("created_at");
    let document: Value = match (&data, &compressed) {
        (Some(text), _) => match serde_json::from_str(text) {
            Ok(document) => document,
            Err(err) => {
                eprintln!("airflow: serialized Dag {dag_id}: {err}");
                return Ok(());
            }
        },
        (None, Some(blob)) => match zlib_json(blob) {
            Ok(document) => document,
            Err(err) => {
                eprintln!("airflow: serialized Dag {dag_id}: {err}");
                return Ok(());
            }
        },
        (None, None) => return Ok(()),
    };
    let alerts = match document.get("dag").and_then(|dag| dag.get("deadline")) {
        Some(Value::Array(items)) => items.clone(),
        Some(value) => vec![value.clone()],
        None => return Ok(()),
    };
    let mut migrated: Vec<String> = Vec::new();
    for alert in alerts {
        if !alert.is_object() {
            continue;
        }
        let alert_data = alert.get("__var").unwrap_or(&alert);
        let (Some(reference), Some(callback), Some(interval)) = (
            alert_data.get("reference"),
            alert_data.get("callback"),
            alert_data.get("interval").and_then(interval_seconds),
        ) else {
            continue;
        };
        let reference = airflow_daghash::python_json(&airflow_daghash::sorted(reference));
        let callback = airflow_daghash::python_json(&airflow_daghash::sorted(callback));
        let alert_id: String =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("select {UUID7_SQL}::text")))
                .fetch_one(&mut **tx)
                .await?;
        sqlx::query(
            "insert into deadline_alert \
             (id, created_at, serialized_dag_id, reference, interval, callback_def, name, description) \
             values ($1::uuid, coalesce($2, now()), $3::uuid, $4::json, $5, $6::json, null, null)",
        )
        .bind(&alert_id)
        .bind(created_at)
        .bind(serialized_dag_id)
        .bind(&reference)
        .bind(interval)
        .bind(&callback)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "update deadline set deadline_alert_id = $1::uuid \
             where dagrun_id in (select id from dag_run where dag_id = $2) \
               and deadline_alert_id is null",
        )
        .bind(&alert_id)
        .bind(&dag_id)
        .execute(&mut **tx)
        .await?;
        migrated.push(alert_id);
    }
    if migrated.is_empty() {
        return Ok(());
    }
    let mut updated = document.clone();
    if let Some(dag) = updated.get_mut("dag").and_then(Value::as_object_mut) {
        dag.insert(
            "deadline".to_string(),
            Value::Array(migrated.into_iter().map(Value::String).collect()),
        );
    }
    let new_hash = airflow_daghash::hash(&updated);
    let deadline_json = serde_json::to_string(
        updated
            .get("dag")
            .and_then(|dag| dag.get("deadline"))
            .unwrap_or(&Value::Null),
    )
    .map_err(|err| MigrateError::Database(sqlx::Error::Protocol(err.to_string())))?;
    if data.is_some() {
        sqlx::query(
            "update serialized_dag \
             set data = jsonb_set(data::jsonb, '{dag,deadline}', $1::jsonb)::json, dag_hash = $2 \
             where id = $3::uuid",
        )
        .bind(&deadline_json)
        .bind(&new_hash)
        .bind(serialized_dag_id)
        .execute(&mut **tx)
        .await?;
    } else {
        let document_json = serde_json::to_string(&updated)
            .map_err(|err| MigrateError::Database(sqlx::Error::Protocol(err.to_string())))?;
        sqlx::query(
            "update serialized_dag set data = $1::jsonb, data_compressed = null, dag_hash = $2 \
             where id = $3::uuid",
        )
        .bind(&document_json)
        .bind(&new_hash)
        .bind(serialized_dag_id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// e7c2a91bd540 (`0142_3_4_0_unify_task_attempt_ownership`): `_check_source` runs before any DDL
/// online. The migration trusts the validated foreign keys of the legacy child rows to prove who
/// owns each attempt, so an unexpected source schema is refused instead of attaching data to the
/// wrong attempt. Offline (`--sql`) skips the check, which is why the generated SQL has none.
async fn unify_task_attempt_ownership(
    tx: &mut Tx<'_>,
    generated: &'static str,
) -> Result<(), MigrateError> {
    for (table, name, onupdate) in [
        ("xcom", "xcom_task_instance_fkey", None),
        ("rendered_task_instance_fields", "rtif_ti_fkey", None),
        (
            "task_instance_history",
            "task_instance_history_ti_fkey",
            Some("CASCADE"),
        ),
    ] {
        let row = sqlx::query(
            "select con.convalidated, \
                    con.confrelid = to_regclass('public.task_instance') as refers_task_instance, \
                    (select array_agg(att.attname order by key.ord) \
                       from unnest(con.conkey) with ordinality as key(attnum, ord) \
                       join pg_attribute att on att.attrelid = con.conrelid and att.attnum = key.attnum)::text[] as local_columns, \
                    (select array_agg(att.attname order by key.ord) \
                       from unnest(con.confkey) with ordinality as key(attnum, ord) \
                       join pg_attribute att on att.attrelid = con.confrelid and att.attnum = key.attnum)::text[] as remote_columns, \
                    con.confdeltype::text as ondelete, con.confupdtype::text as onupdate \
             from pg_constraint con \
             where con.conrelid = $1::regclass and con.conname = $2 and con.contype = 'f'",
        )
        .bind(format!("public.{table}"))
        .bind(name)
        .fetch_optional(&mut **tx)
        .await?;
        let columns = ["dag_id", "task_id", "run_id", "map_index"];
        let expected_update = if onupdate.is_some() { "c" } else { "a" };
        let supported = row.is_some_and(|row| {
            row.get::<bool, _>("refers_task_instance")
                && row.get::<Vec<String>, _>("local_columns") == columns
                && row.get::<Vec<String>, _>("remote_columns") == columns
                && row.get::<String, _>("ondelete") == "c"
                && row.get::<String, _>("onupdate") == expected_update
        });
        if !supported {
            return Err(protocol(format!(
                "Unsupported attempt ownership source schema: {table}.{name}"
            )));
        }
        let validated: bool = sqlx::query_scalar(
            "select convalidated from pg_constraint where conrelid = $1::regclass and conname = $2",
        )
        .bind(format!("public.{table}"))
        .bind(name)
        .fetch_one(&mut **tx)
        .await?;
        if !validated {
            return Err(protocol(format!(
                "Attempt ownership requires a validated source FK: {table}.{name}"
            )));
        }
    }
    raw(tx, generated).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_safe_strips_nul_from_every_string_and_key() {
        let value = serde_json::json!({"a\u{0}b": ["c\u{0}d", {"e\u{0}f": "g\u{0}h"}]});
        assert_eq!(
            json_safe(value),
            serde_json::json!({"ab": ["cd", {"ef": "gh"}]})
        );
    }

    #[test]
    fn cut_log_line_stops_at_a_structlog_line() {
        let text = "ALTER TABLE x;\n\n2026-01-01T00:00:00.000000Z [warning  ] hi\nmore\n";
        assert_eq!(cut_log_line(text), "ALTER TABLE x;\n\n");
    }
}
