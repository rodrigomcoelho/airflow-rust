//! `SerializedDagModel.write_dag` (`models/serialized_dag.py:609-821`) plus
//! `DagVersion.write_dag` (`models/dag_version.py:119-160`) and `DagCode.write_code`
//! (`models/dagcode.py:95-129`).
//!
//! Three outcomes, in the reference's order:
//! 1. same hash and same bundle → nothing (unless the bundle metadata moved, which updates the
//!    version and the code row);
//! 2. changed hash and no task instance pinned to the version → update the row in place;
//! 3. changed hash and a pinned task instance → a new `dag_version` (`version_number + 1`) with a
//!    new `serialized_dag` and `dag_code`.
//!
//! Deadline definitions are rewritten to `deadline_alert` UUIDs before hashing
//! (`serialized_dag.py:413-513,657-821`): the stored UUIDs are reused when the definitions match,
//! so a re-parse keeps the hash stable; a new version gets fresh alert rows.

use airflow_db::decode_compressed_payload;
use md5::{Digest, Md5};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Same hash, same bundle: no row changed.
    Unchanged,
    /// The row was updated in place (or only its bundle metadata moved).
    Updated,
    /// A new version was created.
    Versioned(i32),
}

#[derive(Debug)]
pub enum WriteError {
    Database(sqlx::Error),
    /// Another dag-processor holds the version lock (`FOR UPDATE NOWAIT`).
    VersionLocked,
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WriteError::Database(err) => write!(formatter, "database error: {err}"),
            WriteError::VersionLocked => write!(formatter, "another writer holds the dag version"),
        }
    }
}

impl std::error::Error for WriteError {}

impl From<sqlx::Error> for WriteError {
    fn from(err: sqlx::Error) -> Self {
        WriteError::Database(err)
    }
}

fn source_hash(source: &str) -> String {
    Md5::digest(source.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `DagCode.update_source_code` (`models/dagcode.py:205-241`): the latest code row of the dag.
async fn update_code(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    fileloc: &str,
    source_code: &str,
    language: &str,
) -> Result<(), WriteError> {
    sqlx::query(
        r#"
        update dag_code
           set source_code = $3, source_code_hash = $4, fileloc = $2, language = $5,
               last_updated = now()
         where dag_version_id = (
             select dag_version_id from dag_code
              where dag_id = $1
              order by last_updated desc
              limit 1
         )
        "#,
    )
    .bind(dag_id)
    .bind(fileloc)
    .bind(source_code)
    .bind(source_hash(source_code))
    .bind(language)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Everything one document brings to its write.
pub struct DagWrite<'a> {
    pub dag_id: &'a str,
    pub bundle_name: &'a str,
    pub bundle_version: Option<&'a str>,
    /// `BundleVersion.data`, for example an S3 manifest.
    pub version_data: Option<&'a Value>,
    pub data: &'a Value,
    pub fileloc: &'a str,
    pub source_code: &'a str,
    pub language: &'a str,
    /// `[core] min_serialized_dag_update_interval`, applied in the reference inside `write_dag`.
    pub min_update_interval: Option<f64>,
}

/// One inline deadline alert definition from the parsed document.
struct DeadlineDefinition {
    name: Option<String>,
    reference: Value,
    interval: Value,
    callback: Value,
    raw: Value,
}

/// A stored `deadline_alert` row, for the reuse comparison.
struct StoredAlert {
    id: String,
    name: Option<String>,
    reference: Value,
    interval: Value,
    callback: Value,
}

/// How the document's deadline definitions map to `deadline_alert` UUIDs.
enum DeadlinePlan {
    /// Every definition matched a stored alert; the payload keeps the stored UUID list.
    Reuse {
        uuids: Vec<String>,
        /// `(existing uuid, definition)` in the document's order; used to regenerate a new version.
        mapping: Vec<(String, Value)>,
        name_updates: Vec<(String, Option<String>)>,
    },
    /// No reusable alerts: fresh UUIDs for every definition.
    Fresh { mapping: Vec<(String, Value)> },
}

impl DeadlinePlan {
    fn rewrite(&self, data: &mut Value) {
        let ids: Vec<Value> = match self {
            DeadlinePlan::Reuse { uuids, .. } => uuids.iter().cloned().map(Value::String).collect(),
            DeadlinePlan::Fresh { mapping } => mapping
                .iter()
                .map(|(id, _)| Value::String(id.clone()))
                .collect(),
        };
        data["dag"]["deadline"] = Value::Array(ids);
    }

    fn is_reuse(&self) -> bool {
        matches!(self, DeadlinePlan::Reuse { .. })
    }

    fn mapping(&self) -> &[(String, Value)] {
        match self {
            DeadlinePlan::Reuse { mapping, .. } | DeadlinePlan::Fresh { mapping } => mapping,
        }
    }

    fn name_updates(&self) -> &[(String, Option<String>)] {
        match self {
            DeadlinePlan::Reuse { name_updates, .. } => name_updates,
            DeadlinePlan::Fresh { .. } => &[],
        }
    }
}

fn deadline_definitions(data: &Value) -> Vec<DeadlineDefinition> {
    let Some(items) = data["dag"]["deadline"].as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter(|item| item.is_object())
        .map(|item| {
            let definition = item.get("__var").unwrap_or(item);
            DeadlineDefinition {
                name: definition
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                reference: definition.get("reference").cloned().unwrap_or(Value::Null),
                interval: definition.get("interval").cloned().unwrap_or(Value::Null),
                callback: definition.get("callback").cloned().unwrap_or(Value::Null),
                raw: definition.clone(),
            }
        })
        .collect()
}

async fn stored_alerts(
    tx: &mut Transaction<'_, Postgres>,
    uuids: &[String],
) -> Result<Vec<StoredAlert>, WriteError> {
    let rows = sqlx::query(
        r#"
        select id::text as id, name, reference::text as reference, interval::text as interval,
               callback_def::text as callback_def
          from deadline_alert
         where id = any($1::uuid[])
        "#,
    )
    .bind(uuids)
    .fetch_all(&mut **tx)
    .await?;
    let mut alerts = Vec::with_capacity(rows.len());
    for row in &rows {
        let json = |text: Option<String>| -> Value {
            text.and_then(|text| serde_json::from_str(&text).ok())
                .unwrap_or(Value::Null)
        };
        alerts.push(StoredAlert {
            id: row.try_get("id")?,
            name: row.try_get("name")?,
            reference: json(row.try_get("reference")?),
            interval: json(row.try_get("interval")?),
            callback: json(row.try_get("callback_def")?),
        });
    }
    Ok(alerts)
}

/// `_try_reuse_deadline_uuids`: a stored UUID per definition, or `None` when any definition moved.
fn reuse_plan(
    definitions: &[DeadlineDefinition],
    stored_uuids: &[String],
    alerts: &[StoredAlert],
) -> Option<DeadlinePlan> {
    if definitions.len() != stored_uuids.len() || alerts.len() != stored_uuids.len() {
        return None;
    }
    let mut matched = vec![false; alerts.len()];
    let mut mapping = Vec::with_capacity(definitions.len());
    let mut name_updates = Vec::new();
    for definition in definitions {
        let index = alerts.iter().enumerate().position(|(index, alert)| {
            !matched[index]
                && alert.reference == definition.reference
                && alert.interval == definition.interval
                && alert.callback == definition.callback
        })?;
        matched[index] = true;
        let alert = &alerts[index];
        if alert.name != definition.name {
            name_updates.push((alert.id.clone(), definition.name.clone()));
        }
        mapping.push((alert.id.clone(), definition.raw.clone()));
    }
    Some(DeadlinePlan::Reuse {
        uuids: stored_uuids.to_vec(),
        mapping,
        name_updates,
    })
}

async fn prepare_deadlines(
    tx: &mut Transaction<'_, Postgres>,
    definitions: &[DeadlineDefinition],
    stored: Option<&Value>,
) -> Result<DeadlinePlan, WriteError> {
    if !definitions.is_empty()
        && let Some(Value::Array(items)) = stored
        && let Some(uuids) = items
            .iter()
            .map(|item| item.as_str().map(str::to_string))
            .collect::<Option<Vec<_>>>()
    {
        let alerts = stored_alerts(tx, &uuids).await?;
        if let Some(plan) = reuse_plan(definitions, &uuids, &alerts) {
            return Ok(plan);
        }
    }
    Ok(DeadlinePlan::Fresh {
        mapping: definitions
            .iter()
            .map(|definition| (uuid::Uuid::now_v7().to_string(), definition.raw.clone()))
            .collect(),
    })
}

async fn apply_name_updates(
    tx: &mut Transaction<'_, Postgres>,
    updates: &[(String, Option<String>)],
) -> Result<(), WriteError> {
    for (id, name) in updates {
        sqlx::query("update deadline_alert set name = $2 where id = $1::uuid")
            .bind(id)
            .bind(name)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

async fn insert_alerts(
    tx: &mut Transaction<'_, Postgres>,
    serialized_id: &str,
    mapping: &[(String, Value)],
) -> Result<(), WriteError> {
    for (id, definition) in mapping {
        let definition = definition.get("__var").unwrap_or(definition);
        let name = definition.get("name").and_then(Value::as_str);
        let reference = definition.get("reference").cloned().unwrap_or(Value::Null);
        let interval = definition.get("interval").cloned().unwrap_or(Value::Null);
        let callback = definition.get("callback").cloned().unwrap_or(Value::Null);
        sqlx::query(
            r#"
            insert into deadline_alert (
                id, created_at, serialized_dag_id, name, description, reference, interval,
                callback_def
            ) values ($1::uuid, now(), $2::uuid, $3, null, $4::json, $5::json, $6::json)
            "#,
        )
        .bind(id)
        .bind(serialized_id)
        .bind(name)
        .bind(sqlx::types::Json(reference))
        .bind(sqlx::types::Json(interval))
        .bind(sqlx::types::Json(callback))
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// `write_dag` throttles only a changed document inside the same bundle version. A new bundle
/// version is always written: `dag` and `dag_code` already point at it.
fn throttled(
    elapsed: f64,
    interval: f64,
    stored_bundle_version: Option<&str>,
    bundle_version: Option<&str>,
) -> bool {
    elapsed < interval && stored_bundle_version == bundle_version
}

/// Write one document. The caller runs one of these per file inside its own transaction.
pub async fn write_dag(
    tx: &mut Transaction<'_, Postgres>,
    write: &DagWrite<'_>,
) -> Result<Outcome, WriteError> {
    let DagWrite {
        dag_id,
        bundle_name,
        bundle_version,
        version_data,
        data: original_data,
        fileloc,
        source_code,
        language,
        min_update_interval,
    } = *write;

    let existing = sqlx::query(
        r#"
        select s.id::text as serialized_id, s.dag_hash, s.last_updated,
               s.dag_version_id::text as version_id, s.data->'dag'->'deadline' as deadlines,
               s.data_compressed as data_compressed,
               v.version_number, v.bundle_name, v.bundle_version, v.version_data
          from serialized_dag s
          join dag_version v on v.id = s.dag_version_id
         where s.dag_id = $1
         order by v.version_number desc
         limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await?;

    let compressed_blob: Option<Vec<u8>> = match &existing {
        Some(row) => row.try_get("data_compressed")?,
        None => None,
    };
    let mut decoded_existing: Option<Value> = None;
    if let Some(blob) = &compressed_blob {
        match decode_compressed_payload(blob) {
            Ok(value) => decoded_existing = Some(value),
            Err(reason) => {
                let version_number: i32 = existing
                    .as_ref()
                    .expect("compressed row has an existing row")
                    .try_get("version_number")?;
                eprintln!(
                    "airflow: serialized_dag {dag_id} version {version_number}: {reason}; cannot rewrite compressed data"
                );
            }
        }
    }

    // A compressed row must be rewritten even when its hash and bundle version are unchanged;
    // throttling it would leave the Dag unreadable until the next component start.
    if compressed_blob.is_none()
        && let Some(row) = &existing
        && let Some(interval) = min_update_interval
    {
        let last_updated: chrono::DateTime<chrono::Utc> = row.try_get("last_updated")?;
        let elapsed = (chrono::Utc::now() - last_updated).num_milliseconds() as f64 / 1000.0;
        let stored_version: Option<String> = row.try_get("bundle_version")?;
        if throttled(elapsed, interval, stored_version.as_deref(), bundle_version) {
            return Ok(Outcome::Unchanged);
        }
    }

    let definitions = deadline_definitions(original_data);
    let mut rewritten: Option<Value> = None;
    let mut plan: Option<DeadlinePlan> = None;
    if !definitions.is_empty() {
        let stored: Option<Value> = if let Some(decoded) = &decoded_existing {
            decoded
                .pointer("/dag/deadline")
                .cloned()
                .filter(|value| !value.is_null())
        } else if compressed_blob.is_some() {
            None
        } else {
            match &existing {
                Some(row) => row
                    .try_get::<Option<sqlx::types::Json<Value>>, _>("deadlines")?
                    .map(|value| value.0),
                None => None,
            }
        };
        let prepared = prepare_deadlines(tx, &definitions, stored.as_ref()).await?;
        let mut copy = original_data.clone();
        prepared.rewrite(&mut copy);
        rewritten = Some(copy);
        plan = Some(prepared);
    }
    let mut hash = airflow_daghash::hash(rewritten.as_ref().unwrap_or(original_data));

    if let Some(row) = &existing {
        let stored_hash: String = row.try_get("dag_hash")?;
        let stored_bundle: Option<String> = row.try_get("bundle_name")?;
        let stored_version: Option<String> = row.try_get("bundle_version")?;
        // A SQL NULL and a JSON null both mean no manifest.
        let stored_data = row
            .try_get::<Option<sqlx::types::Json<Value>>, _>("version_data")?
            .map(|value| value.0)
            .filter(|value| !value.is_null());
        let metadata_moved =
            stored_version.as_deref() != bundle_version || stored_data.as_ref() != version_data;
        if stored_hash == hash && stored_bundle.as_deref() == Some(bundle_name) {
            let updates = plan.as_ref().map(DeadlinePlan::name_updates).unwrap_or(&[]);
            let serialized_id: String = row.get("serialized_id");
            let mut rewrote = false;
            if let (Some(blob), Some(decoded)) = (&compressed_blob, &decoded_existing) {
                let done = sqlx::query(
                    "update serialized_dag set data = $2, data_compressed = null \
                     where id = $1::uuid and data_compressed = $3",
                )
                .bind(&serialized_id)
                .bind(decoded)
                .bind(blob.as_slice())
                .execute(&mut **tx)
                .await?;
                rewrote = done.rows_affected() > 0;
            }
            if !metadata_moved && updates.is_empty() {
                return Ok(if rewrote {
                    Outcome::Updated
                } else {
                    Outcome::Unchanged
                });
            }
            if !updates.is_empty() {
                apply_name_updates(tx, updates).await?;
            }
            if metadata_moved {
                // Only the bundle metadata moved: keep the version, refresh it and the code row.
                sqlx::query(
                    "update dag_version set bundle_version = $2, version_data = $3, last_updated = now() where id = $1::uuid",
                )
                .bind(row.get::<String, _>("version_id"))
                .bind(bundle_version)
                .bind(version_data.map(sqlx::types::Json))
                .execute(&mut **tx)
                .await?;
                update_code(tx, dag_id, fileloc, source_code, language).await?;
            }
            return Ok(Outcome::Updated);
        }
    }

    if let Some(row) = &existing {
        let version_id: String = row.get("version_id");
        let pinned: bool = sqlx::query_scalar(
            "select exists(select 1 from task_instance where dag_id = $1 and dag_version_id = $2::uuid)",
        )
        .bind(dag_id)
        .bind(&version_id)
        .fetch_one(&mut **tx)
        .await?;
        if !pinned {
            // A DAG whose hash moves often (dynamic tasks) updates in place while nothing points at
            // the version (`serialized_dag.py:730-793`).
            sqlx::query(
                r#"
                update serialized_dag
                   set data = $2, data_compressed = null, dag_hash = $3, last_updated = now()
                 where dag_version_id = $1::uuid
                "#,
            )
            .bind(&version_id)
            .bind(rewritten.as_ref().unwrap_or(original_data))
            .bind(&hash)
            .execute(&mut **tx)
            .await?;
            if let Some(plan) = &plan {
                if plan.is_reuse() {
                    apply_name_updates(tx, plan.name_updates()).await?;
                } else {
                    let serialized_id: String = row.get("serialized_id");
                    sqlx::query("delete from deadline_alert where serialized_dag_id = $1::uuid")
                        .bind(&serialized_id)
                        .execute(&mut **tx)
                        .await?;
                    insert_alerts(tx, &serialized_id, plan.mapping()).await?;
                }
            }
            sqlx::query(
                "update dag_version set bundle_name = $2, bundle_version = $3, version_data = $4, last_updated = now() where id = $1::uuid",
            )
            .bind(&version_id)
            .bind(bundle_name)
            .bind(bundle_version)
            .bind(version_data.map(sqlx::types::Json))
            .execute(&mut **tx)
            .await?;
            update_code(tx, dag_id, fileloc, source_code, language).await?;
            return Ok(Outcome::Updated);
        }
        // Keep the old version readable even when a new version is about to replace it as latest.
        if let (Some(blob), Some(decoded)) = (&compressed_blob, &decoded_existing) {
            let serialized_id: String = row.get("serialized_id");
            sqlx::query(
                "update serialized_dag set data = $2, data_compressed = null \
                 where id = $1::uuid and data_compressed = $3",
            )
            .bind(&serialized_id)
            .bind(decoded)
            .bind(blob.as_slice())
            .execute(&mut **tx)
            .await?;
        }
    }

    // `DagVersion.write_dag`: lock the latest version, then `version_number + 1`.
    let latest: Option<i32> = sqlx::query_scalar(
        "select version_number from dag_version where dag_id = $1 order by version_number desc limit 1 for update nowait",
    )
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|err| match err.as_database_error() {
        Some(db) if db.code().as_deref() == Some("55P03") => WriteError::VersionLocked,
        _ => WriteError::Database(err),
    })?;
    let version_number = latest.unwrap_or(0) + 1;
    let version_id = uuid::Uuid::now_v7().to_string();

    // A new version cannot share the stored alert rows: regenerate every UUID
    // (`serialized_dag.py:800-807`).
    let mapping: Vec<(String, Value)> = if let Some(plan) = &plan {
        if plan.is_reuse() {
            let fresh: Vec<(String, Value)> = plan
                .mapping()
                .iter()
                .map(|(_, definition)| (uuid::Uuid::now_v7().to_string(), definition.clone()))
                .collect();
            if rewritten.is_none() {
                let mut copy = original_data.clone();
                copy["dag"]["deadline"] = Value::Array(
                    fresh
                        .iter()
                        .map(|(id, _)| Value::String(id.clone()))
                        .collect(),
                );
                rewritten = Some(copy);
            } else if let Some(copy) = rewritten.as_mut() {
                copy["dag"]["deadline"] = Value::Array(
                    fresh
                        .iter()
                        .map(|(id, _)| Value::String(id.clone()))
                        .collect(),
                );
            }
            hash = airflow_daghash::hash(rewritten.as_ref().unwrap_or(original_data));
            fresh
        } else {
            plan.mapping().to_vec()
        }
    } else {
        Vec::new()
    };
    let data = rewritten.as_ref().unwrap_or(original_data);

    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ($1::uuid, $2, $3, $4, $5, $6, now(), now())
        "#,
    )
    .bind(&version_id)
    .bind(version_number)
    .bind(dag_id)
    .bind(bundle_name)
    .bind(bundle_version)
    .bind(version_data.map(sqlx::types::Json))
    .execute(&mut **tx)
    .await?;
    let serialized_id = uuid::Uuid::now_v7().to_string();
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ($1::uuid, $2, $3, null, now(), now(), $4, $5::uuid)
        "#,
    )
    .bind(&serialized_id)
    .bind(dag_id)
    .bind(data)
    .bind(&hash)
    .bind(&version_id)
    .execute(&mut **tx)
    .await?;
    if !mapping.is_empty() {
        insert_alerts(tx, &serialized_id, &mapping).await?;
    }
    sqlx::query(
        r#"
        insert into dag_code (id, dag_id, fileloc, created_at, last_updated, source_code,
                              source_code_hash, language, dag_version_id)
        values ($1::uuid, $2, $3, now(), now(), $4, $5, $6, $7::uuid)
        "#,
    )
    .bind(uuid::Uuid::now_v7().to_string())
    .bind(dag_id)
    .bind(fileloc)
    .bind(source_code)
    .bind(source_hash(source_code))
    .bind(language)
    .bind(&version_id)
    .execute(&mut **tx)
    .await?;
    Ok(Outcome::Versioned(version_number))
}

/// Convenience for one-off callers (tests, CLI): one transaction per document.
pub async fn write_dag_pool(pool: &PgPool, write: &DagWrite<'_>) -> Result<Outcome, WriteError> {
    let mut tx = pool.begin().await?;
    let outcome = write_dag(&mut tx, write).await?;
    tx.commit().await?;
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn definition(name: &str, reference: Value) -> DeadlineDefinition {
        DeadlineDefinition {
            name: Some(name.to_string()),
            reference: reference.clone(),
            interval: json!({"__data__": 30.0}),
            callback: json!({"path": "cb"}),
            raw: json!({
                "name": name,
                "reference": reference,
                "interval": {"__data__": 30.0},
                "callback": {"path": "cb"},
            }),
        }
    }

    fn alert(id: &str, name: &str, reference: Value) -> StoredAlert {
        StoredAlert {
            id: id.to_string(),
            name: Some(name.to_string()),
            reference,
            interval: json!({"__data__": 30.0}),
            callback: json!({"path": "cb"}),
        }
    }

    #[test]
    fn reuse_matches_by_definition_and_keeps_the_stored_ids() {
        let first = json!({"reference_type": "DagRunQueuedAtDeadline"});
        let second = json!({"reference_type": "Fixed", "at": "2026-01-01T00:00:00Z"});
        let definitions = vec![
            definition("a", first.clone()),
            definition("b", second.clone()),
        ];
        let stored = vec![alert("id-b", "b", second), alert("id-a", "a", first)];
        let plan = reuse_plan(&definitions, &["id-b".into(), "id-a".into()], &stored)
            .expect("definitions match");
        let DeadlinePlan::Reuse {
            uuids,
            mapping,
            name_updates,
        } = plan
        else {
            panic!("expected reuse");
        };
        assert_eq!(uuids, ["id-b", "id-a"]);
        assert_eq!(
            mapping
                .iter()
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>(),
            ["id-a", "id-b"]
        );
        assert!(name_updates.is_empty());
    }

    #[test]
    fn throttle_applies_only_within_the_same_bundle_version() {
        assert!(throttled(5.0, 30.0, None, None));
        assert!(throttled(5.0, 30.0, Some("v1"), Some("v1")));
        assert!(!throttled(5.0, 30.0, Some("v1"), Some("v2")));
        assert!(!throttled(5.0, 30.0, None, Some("v1")));
        assert!(!throttled(30.0, 30.0, Some("v1"), Some("v1")));
        assert!(!throttled(31.0, 30.0, None, None));
    }

    #[test]
    fn a_changed_definition_has_no_reuse() {
        let reference = json!({"reference_type": "DagRunQueuedAtDeadline"});
        let mut changed = definition("a", reference.clone());
        changed.interval = json!({"__data__": 60.0});
        assert!(
            reuse_plan(
                &[changed],
                &["id-a".into()],
                &[alert("id-a", "a", reference)]
            )
            .is_none()
        );
    }
}
