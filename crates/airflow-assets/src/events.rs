//! `AssetManager.register_asset_change` and the partition queue.
//!
//! Sources: `assets/manager.py:79-106` (`create_assets`/`create_asset_aliases`),
//! `:108-138` (`_add_asset_alias_association`), `:140-229` (`_filter_dags_by_team`),
//! `:231-437` (`register_asset_change`), `:471-858` (`_queue_dagruns`, `_queue_partitioned_dags`,
//! `_get_or_create_apdr`, `_reconcile_partition_date`, `_queue_dagruns_nonpartitioned`),
//! `models/asset.py:852-874` (`insert_asset_dag_run_queue_rows`),
//! `timetables/base.py:553-600` (`compute_rollup_fingerprint`) and
//! `timetables/simple.py:311-356` (`get_partition_mapper`).
//!
//! Two callers share this code: the manual event route (`port::create_asset_event`) and the
//! task-success path (`airflow-execution`). Listener hooks (`notify_asset_created`,
//! `notify_asset_changed`, `notify_asset_event_emitted`) are user plugin code this stack cannot
//! run; they are the same documented boundary as the import-error listeners (DP-07). A custom
//! partition mapper is user code too: when it is not one of the built-ins handled below the
//! event is still recorded, the non-partitioned consumers are queued, and the partitioned
//! consumer is skipped with a `Log` row, like the reference does when `to_downstream` raises.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

/// The task attempt that produced an event (`asset_event.source_*`).
#[derive(Debug, Clone)]
pub struct TaskEventSource {
    pub task_instance_id: Uuid,
    pub task_id: String,
    pub dag_id: String,
    pub run_id: String,
    pub map_index: i32,
}

/// Inputs of `_filter_dags_by_team`. `source_is_api` picks the producer-team rule of a
/// teamless source: an API caller can only trigger teamless consumers, a teamless Dag producer
/// is governed by each consumer's `allow_global_producers`.
#[derive(Debug, Clone, Default)]
pub struct EventTeams {
    pub source_teams: HashSet<String>,
    pub allow_consumer_teams: Option<Vec<String>>,
    pub allow_global_consumers: bool,
    pub source_is_api: bool,
}

/// The `asset_event` row [`register_asset_change`] wrote.
#[derive(Debug, Clone)]
pub struct RegisteredEvent {
    pub id: i32,
    pub timestamp: DateTime<Utc>,
}

/// One event to register: the asset, its payload and where it came from.
pub struct AssetChange<'a> {
    pub asset_id: i32,
    pub extra: Option<&'a Value>,
    pub partition_key: Option<&'a str>,
    pub partition_date: Option<DateTime<Utc>>,
    pub source: Option<&'a TaskEventSource>,
    pub source_alias_names: &'a [String],
    pub teams: Option<&'a EventTeams>,
}

/// The event a partitioned consumer is queued for.
struct PartitionEvent<'a> {
    asset_id: i32,
    asset_name: &'a str,
    asset_uri: &'a str,
    partition_key: Option<&'a str>,
    partition_date: Option<DateTime<Utc>>,
    event_id: i32,
    source: Option<&'a TaskEventSource>,
}

async fn log_row(
    tx: &mut Transaction<'_, Postgres>,
    event: &str,
    extra: &str,
    source: Option<&TaskEventSource>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        insert into log (dttm, event, extra, task_instance_id, dag_id, task_id, run_id, map_index)
        values (now(), $1, $2, $3, $4, $5, $6, $7)
        "#,
    )
    .bind(event)
    .bind(extra)
    .bind(source.map(|source| source.task_instance_id))
    .bind(source.map(|source| source.dag_id.clone()))
    .bind(source.map(|source| source.task_id.clone()))
    .bind(source.map(|source| source.run_id.clone()))
    .bind(source.map(|source| source.map_index))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `_filter_dags_by_team` (`assets/manager.py:140-229`). The caller applies it only under
/// multi-team, like the reference.
async fn filter_dags_by_team(
    tx: &mut Transaction<'_, Postgres>,
    dags: BTreeSet<String>,
    teams: &EventTeams,
    asset_id: i32,
) -> Result<BTreeSet<String>, sqlx::Error> {
    if dags.is_empty() {
        return Ok(dags);
    }
    let dag_ids: Vec<String> = dags.iter().cloned().collect();
    let team_rows = sqlx::query(
        "select d.dag_id, bt.team_name from dag d \
         left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
         where d.dag_id = any($1::varchar[])",
    )
    .bind(&dag_ids)
    .fetch_all(&mut **tx)
    .await?;
    let mut dag_team: HashMap<String, Option<String>> = HashMap::new();
    for row in team_rows {
        dag_team.insert(row.try_get("dag_id")?, row.try_get("team_name")?);
    }

    let reference_rows = sqlx::query(
        "select dag_id, allow_producer_teams, allow_global_producers \
         from dag_schedule_asset_reference where asset_id = $1",
    )
    .bind(asset_id)
    .fetch_all(&mut **tx)
    .await?;
    let mut allow_producer_teams: HashMap<String, Vec<String>> = HashMap::new();
    let mut allow_global_producers: HashMap<String, bool> = HashMap::new();
    for row in reference_rows {
        let dag_id: String = row.try_get("dag_id")?;
        let teams: Option<Value> = row.try_get("allow_producer_teams")?;
        allow_producer_teams.insert(
            dag_id.clone(),
            teams
                .and_then(|value| serde_json::from_value::<Vec<String>>(value).ok())
                .unwrap_or_default(),
        );
        allow_global_producers.insert(dag_id, row.try_get("allow_global_producers")?);
    }

    let is_teamless_source = teams.source_teams.is_empty();
    let has_consumer_team_filter =
        teams.allow_consumer_teams.is_some() || !teams.allow_global_consumers;
    let mut filtered = BTreeSet::new();
    for dag_id in dags {
        let consumer_team = dag_team.get(&dag_id).cloned().flatten();
        let producer_pass = match &consumer_team {
            None => true,
            Some(_) if is_teamless_source => {
                if teams.source_is_api {
                    false
                } else {
                    allow_global_producers.get(&dag_id).copied().unwrap_or(true)
                }
            }
            Some(team) if teams.source_teams.contains(team) => true,
            Some(_) => allow_producer_teams.get(&dag_id).is_some_and(|allowed| {
                allowed.iter().any(|team| teams.source_teams.contains(team))
            }),
        };
        if !producer_pass {
            continue;
        }
        if has_consumer_team_filter {
            match &consumer_team {
                None => {
                    if !teams.allow_global_consumers {
                        continue;
                    }
                }
                Some(team) if !teams.source_teams.contains(team) => {
                    if let Some(allowed) = &teams.allow_consumer_teams
                        && !allowed.iter().any(|item| item == team)
                    {
                        continue;
                    }
                }
                Some(_) => {}
            }
        }
        filtered.insert(dag_id);
    }
    Ok(filtered)
}

fn timetable_var(data: &Value) -> Option<&Map<String, Value>> {
    data.get("dag")?.get("timetable")?.get("__var")?.as_object()
}

/// `SerializedAssetBase.iter_assets` over a raw condition: `(name, uri)` in document order.
fn condition_assets(value: &Value, out: &mut Vec<(String, String)>) {
    match value.get("__type").and_then(Value::as_str) {
        Some("asset") => {
            let name = value
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let uri = value.get("uri").and_then(Value::as_str).unwrap_or_default();
            out.push((name.to_string(), uri.to_string()));
        }
        Some("asset_all") | Some("asset_any") => {
            for object in value
                .get("objects")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                condition_assets(object, out);
            }
        }
        _ => {}
    }
}

/// `SerializedAssetBase.iter_asset_refs`: a name ref or a URI ref.
#[derive(Debug, Clone, PartialEq)]
enum ConditionRef {
    Name(String),
    Uri(String),
}

fn condition_refs(value: &Value, out: &mut Vec<ConditionRef>) {
    match value.get("__type").and_then(Value::as_str) {
        Some("asset_ref") => {
            if let Some(name) = value.get("name").and_then(Value::as_str) {
                out.push(ConditionRef::Name(name.to_string()));
            } else if let Some(uri) = value.get("uri").and_then(Value::as_str) {
                out.push(ConditionRef::Uri(uri.to_string()));
            }
        }
        Some("asset_all") | Some("asset_any") => {
            for object in value
                .get("objects")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                condition_refs(object, out);
            }
        }
        _ => {}
    }
}

/// The name→mapper and uri→mapper maps of
/// `PartitionedAssetTimetable._build_name_uri_mapping` (`timetables/simple.py:341-363`).
fn mapper_maps(var: &Map<String, Value>) -> (HashMap<String, Value>, HashMap<String, Value>) {
    let mut by_name = HashMap::new();
    let mut by_uri = HashMap::new();
    let configs = var
        .get("partition_mapper_config")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for config in configs {
        let Some(pair) = config.as_array() else {
            continue;
        };
        let [asset, mapper] = pair.as_slice() else {
            continue;
        };
        let mut assets = Vec::new();
        condition_assets(asset, &mut assets);
        let mut refs = Vec::new();
        condition_refs(asset, &mut refs);
        for (name, uri) in assets {
            by_name.insert(name, mapper.clone());
            by_uri.insert(uri, mapper.clone());
        }
        for reference in refs {
            match reference {
                ConditionRef::Name(name) => {
                    by_name.insert(name, mapper.clone());
                }
                ConditionRef::Uri(uri) => {
                    by_uri.insert(uri, mapper.clone());
                }
            }
        }
    }
    (by_name, by_uri)
}

/// `PartitionedAssetTimetable.get_partition_mapper` (`timetables/simple.py:347-356`): a name
/// lookup that misses does not fall through to the URI, it goes straight to the default.
fn mapper_for(var: &Map<String, Value>, name: &str, uri: &str) -> Value {
    let (by_name, by_uri) = mapper_maps(var);
    if !name.is_empty() {
        if let Some(mapper) = by_name.get(name) {
            return mapper.clone();
        }
    } else if !uri.is_empty()
        && let Some(mapper) = by_uri.get(uri)
    {
        return mapper.clone();
    }
    var.get("default_partition_mapper")
        .cloned()
        .unwrap_or_else(|| json!({}))
}

/// `compute_rollup_fingerprint` (`timetables/base.py:553-600`): `"{name}|{uri}"` → encoded
/// mapper, keys sorted.
fn rollup_fingerprint(var: &Map<String, Value>) -> Value {
    let mut entries: BTreeMap<String, Value> = BTreeMap::new();
    let Some(condition) = var.get("asset_condition") else {
        return json!({});
    };
    let mut assets = Vec::new();
    condition_assets(condition, &mut assets);
    for (name, uri) in assets {
        let mapper = mapper_for(var, &name, &uri);
        entries.insert(format!("{name}|{uri}"), mapper);
    }
    let mut refs = Vec::new();
    condition_refs(condition, &mut refs);
    for reference in refs {
        match reference {
            ConditionRef::Name(name) => {
                let mapper = mapper_for(var, &name, "");
                entries.insert(format!("{name}|"), mapper);
            }
            ConditionRef::Uri(uri) => {
                let mapper = mapper_for(var, "", &uri);
                entries.insert(format!("|{uri}"), mapper);
            }
        }
    }
    Value::Object(entries.into_iter().collect())
}

/// The part of a partition mapper this stack can execute.
#[derive(Debug, Clone, PartialEq)]
enum Mapper {
    Identity {
        max_downstream_keys: Option<usize>,
    },
    Fixed {
        downstream_key: String,
        max_downstream_keys: Option<usize>,
    },
    Unsupported {
        type_name: String,
    },
}

impl Mapper {
    fn parse(value: &Value) -> Self {
        let type_name = value
            .get("__type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let body = value.get("__var").and_then(Value::as_object);
        let max_downstream_keys = body
            .and_then(|body| body.get("max_downstream_keys"))
            .and_then(Value::as_u64)
            .map(|value| value as usize);
        match type_name.rsplit('.').next() {
            Some("IdentityMapper") => Mapper::Identity {
                max_downstream_keys,
            },
            Some("FixedKeyMapper") => match body
                .and_then(|body| body.get("downstream_key"))
                .and_then(Value::as_str)
            {
                Some(key) => Mapper::Fixed {
                    downstream_key: key.to_string(),
                    max_downstream_keys,
                },
                None => Mapper::Unsupported { type_name },
            },
            _ => Mapper::Unsupported { type_name },
        }
    }

    fn to_downstream(&self, key: &str) -> Option<Vec<String>> {
        match self {
            Mapper::Identity { .. } => Some(vec![key.to_string()]),
            Mapper::Fixed { downstream_key, .. } => Some(vec![downstream_key.clone()]),
            Mapper::Unsupported { .. } => None,
        }
    }

    fn carry_partition_date(&self, date: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
        match self {
            // Identity is the only built-in whose key carries no temporal meaning.
            Mapper::Identity { .. } => date,
            _ => None,
        }
    }

    const fn max_downstream_keys(&self) -> Option<usize> {
        match self {
            Mapper::Identity {
                max_downstream_keys,
            }
            | Mapper::Fixed {
                max_downstream_keys,
                ..
            } => *max_downstream_keys,
            Mapper::Unsupported { .. } => None,
        }
    }
}

fn config_int(section: &str, key: &str, default: i64) -> i64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn config_bool(section: &str, key: &str, default: bool) -> bool {
    airflow_config::get(section, key)
        .and_then(|value| airflow_config::parse_bool(&value))
        .unwrap_or(default)
}

/// `_get_latest_pending_apdr` (`assets/manager.py:783-803`).
async fn latest_pending_apdr(
    tx: &mut Transaction<'_, Postgres>,
    target_dag_id: &str,
    target_key: &str,
) -> Result<Option<(i32, Option<DateTime<Utc>>)>, sqlx::Error> {
    sqlx::query_as(
        "select id, partition_date from asset_partition_dag_run \
         where target_dag_id = $1 and partition_key = $2 and created_dag_run_id is null \
         order by id desc limit 1",
    )
    .bind(target_dag_id)
    .bind(target_key)
    .fetch_optional(&mut **tx)
    .await
}

/// `_reconcile_partition_date` (`assets/manager.py:805-846`): adopt when empty, suppress on a
/// disagreement, keep otherwise.
async fn reconcile_partition_date(
    tx: &mut Transaction<'_, Postgres>,
    apdr_id: i32,
    existing: Option<DateTime<Utc>>,
    incoming: Option<DateTime<Utc>>,
) -> Result<(), sqlx::Error> {
    match (existing, incoming) {
        (None, Some(date)) => {
            sqlx::query("update asset_partition_dag_run set partition_date = $2, updated_at = now() where id = $1")
                .bind(apdr_id)
                .bind(date)
                .execute(&mut **tx)
                .await?;
        }
        (Some(existing), Some(incoming)) if existing != incoming => {
            sqlx::query("update asset_partition_dag_run set partition_date = null, updated_at = now() where id = $1")
                .bind(apdr_id)
                .execute(&mut **tx)
                .await?;
        }
        _ => {}
    }
    Ok(())
}

/// `_get_or_create_apdr` (`assets/manager.py:676-781`).
async fn get_or_create_apdr(
    tx: &mut Transaction<'_, Postgres>,
    target_dag_id: &str,
    target_key: &str,
    target_partition_date: Option<DateTime<Utc>>,
    fingerprint: &Value,
    allow_reuse: bool,
) -> Result<i32, sqlx::Error> {
    if allow_reuse
        && let Some((id, existing)) = latest_pending_apdr(tx, target_dag_id, target_key).await?
    {
        reconcile_partition_date(tx, id, existing, target_partition_date).await?;
        return Ok(id);
    }
    let attempts = 2;
    for attempt in 1..=attempts {
        let pending = allow_reuse.then_some(target_key);
        let inserted: Option<i32> = sqlx::query_scalar(
            r#"
            insert into asset_partition_dag_run
                (target_dag_id, created_dag_run_id, partition_key, pending_partition_key,
                 partition_date, rollup_fingerprint, created_at, updated_at)
            values ($1, null, $2, $3, $4, $5, now(), now())
            on conflict (target_dag_id, pending_partition_key) do nothing
            returning id
            "#,
        )
        .bind(target_dag_id)
        .bind(target_key)
        .bind(pending)
        .bind(target_partition_date)
        .bind(fingerprint)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(id) = inserted {
            return Ok(id);
        }
        if let Some((id, existing)) = latest_pending_apdr(tx, target_dag_id, target_key).await? {
            reconcile_partition_date(tx, id, existing, target_partition_date).await?;
            return Ok(id);
        }
        if attempt == attempts {
            return Err(sqlx::Error::Protocol(format!(
                "could not get or create an asset partition dag run for {target_dag_id}/{target_key}"
            )));
        }
    }
    unreachable!()
}

/// The serialized Dag root of a target Dag, decompressed when the row is compressed.
async fn serialized_dag(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
) -> Result<Option<Value>, sqlx::Error> {
    let row = sqlx::query(
        "select sd.data, sd.data_compressed from serialized_dag sd \
         join dag_version v on v.id = sd.dag_version_id \
         where sd.dag_id = $1 order by v.version_number desc, sd.created_at desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let data: Value = row.try_get("data")?;
    if !data.is_null() {
        return Ok(Some(data));
    }
    let compressed: Option<Vec<u8>> = row.try_get("data_compressed")?;
    match compressed {
        Some(blob) => airflow_db::decode_compressed_payload(&blob)
            .map(Some)
            .map_err(|reason| {
                sqlx::Error::Protocol(format!(
                    "cannot decode the serialized Dag of {dag_id}: {reason}"
                ))
            }),
        None => Ok(None),
    }
}

/// `_queue_partitioned_dags` (`assets/manager.py:509-674`).
async fn queue_partitioned_dags(
    tx: &mut Transaction<'_, Postgres>,
    event: &PartitionEvent<'_>,
    dags: &[String],
) -> Result<(), sqlx::Error> {
    if dags.is_empty() {
        return Ok(());
    }
    let PartitionEvent {
        asset_id,
        asset_name,
        asset_uri,
        partition_key,
        partition_date,
        event_id,
        source,
    } = *event;
    let Some(partition_key) = partition_key.filter(|key| !key.is_empty()) else {
        let message = format!(
            "Listening Dags are partition-aware but the run has no partition key (listening_dags={dags:?}, asset_id={asset_id})"
        );
        log_row(tx, "missing partition key", &message, source).await?;
        return Ok(());
    };
    let global_cap = config_int("scheduler", "partition_mapper_max_downstream_keys", 1000);
    for target_dag in dags {
        let Some(data) = serialized_dag(tx, target_dag).await? else {
            return Err(sqlx::Error::Protocol(format!(
                "Could not find serialized dag for dag_id={target_dag}"
            )));
        };
        let Some(var) = timetable_var(&data) else {
            return Err(sqlx::Error::Protocol(format!(
                "serialized dag {target_dag} has no timetable"
            )));
        };
        let fingerprint = rollup_fingerprint(var);
        let mapper = Mapper::parse(&mapper_for(var, asset_name, asset_uri));
        let Some(target_keys) = mapper.to_downstream(partition_key) else {
            let Mapper::Unsupported { type_name } = &mapper else {
                unreachable!()
            };
            let message = format!(
                "Could not map partition_key '{partition_key}' for asset (name='{asset_name}', uri='{asset_uri}') in target Dag '{target_dag}': the {type_name} partition mapper is not ported"
            );
            log_row(tx, "failed to map partition_key", &message, source).await?;
            continue;
        };
        let cap = mapper.max_downstream_keys().unwrap_or(global_cap as usize);
        if target_keys.len() > cap {
            let message = format!(
                "Partition mapper for asset (name='{asset_name}', uri='{asset_uri}') in target Dag '{target_dag}' produced {} downstream keys from partition_key='{partition_key}', exceeding {cap}. No Dag runs were queued for this event.",
                target_keys.len()
            );
            log_row(tx, "partition fan-out exceeded", &message, source).await?;
            continue;
        }
        let target_partition_date = mapper.carry_partition_date(partition_date);
        let allow_reuse = var
            .get("batch_asset_events")
            .and_then(Value::as_bool)
            .unwrap_or_else(|| config_bool("scheduler", "batch_asset_events", false));
        let mut sorted = target_keys;
        sorted.sort();
        sorted.dedup();
        for target_key in sorted {
            let apdr_id = get_or_create_apdr(
                tx,
                target_dag,
                &target_key,
                target_partition_date,
                &fingerprint,
                allow_reuse,
            )
            .await?;
            sqlx::query(
                r#"
                insert into partitioned_asset_key_log
                    (asset_id, asset_event_id, asset_partition_dag_run_id, source_partition_key,
                     target_dag_id, target_partition_key, created_at)
                values ($1, $2, $3, $4, $5, $6, now())
                "#,
            )
            .bind(asset_id)
            .bind(event_id)
            .bind(apdr_id)
            .bind(partition_key)
            .bind(target_dag)
            .bind(&target_key)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

/// `AssetManager.register_asset_change` (`assets/manager.py:231-437`).
///
/// `None` means the asset id does not exist. The event row, the alias associations and the run
/// queue rows are written in the caller's transaction.
pub async fn register_asset_change(
    tx: &mut Transaction<'_, Postgres>,
    change: &AssetChange<'_>,
) -> Result<Option<RegisteredEvent>, sqlx::Error> {
    let AssetChange {
        asset_id,
        extra,
        partition_key,
        partition_date,
        source,
        source_alias_names,
        teams,
    } = *change;
    let asset: Option<(String, String)> =
        sqlx::query_as("select name, uri from asset where id = $1")
            .bind(asset_id)
            .fetch_optional(&mut **tx)
            .await?;
    let Some((asset_name, asset_uri)) = asset else {
        return Ok(None);
    };

    // `_add_asset_alias_association`: the asset side of every emitting alias. The existing rows
    // are read first and only the missing ones inserted, in name order, so concurrent tasks
    // emitting through the same alias do not wait on a rewritten row lock.
    let alias_names: Vec<String> = source_alias_names
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut alias_ids = Vec::new();
    if !alias_names.is_empty() {
        let mut ids: HashMap<String, i32> =
            sqlx::query_as("select name, id from asset_alias where name = any($1)")
                .bind(&alias_names)
                .fetch_all(&mut **tx)
                .await?
                .into_iter()
                .collect();
        let missing: Vec<String> = alias_names
            .iter()
            .filter(|name| !ids.contains_key(*name))
            .cloned()
            .collect();
        if !missing.is_empty() {
            sqlx::query(
                "insert into asset_alias (name, \"group\") \
                 select unnest($1::varchar[]), '' on conflict (name) do nothing",
            )
            .bind(&missing)
            .execute(&mut **tx)
            .await?;
            ids.extend(
                sqlx::query_as("select name, id from asset_alias where name = any($1)")
                    .bind(&missing)
                    .fetch_all(&mut **tx)
                    .await?,
            );
        }
        for name in &alias_names {
            let alias_id = ids[name];
            sqlx::query(
                "insert into asset_alias_asset (alias_id, asset_id) values ($1, $2) \
                 on conflict do nothing",
            )
            .bind(alias_id)
            .bind(asset_id)
            .execute(&mut **tx)
            .await?;
            alias_ids.push(alias_id);
        }
    }

    let extra = extra.cloned().unwrap_or_else(|| json!({}));
    let row = sqlx::query(
        r#"
        insert into asset_event
            (asset_id, extra, source_task_id, source_dag_id, source_run_id,
             source_task_instance_id, source_map_index, "timestamp", partition_key)
        values ($1, $2, $3, $4, $5, $6, coalesce($7, -1), clock_timestamp(), $8)
        returning id, "timestamp"
        "#,
    )
    .bind(asset_id)
    .bind(&extra)
    .bind(source.map(|source| source.task_id.clone()))
    .bind(source.map(|source| source.dag_id.clone()))
    .bind(source.map(|source| source.run_id.clone()))
    .bind(source.map(|source| source.task_instance_id))
    .bind(source.map(|source| source.map_index))
    .bind(partition_key)
    .fetch_one(&mut **tx)
    .await?;
    let event_id: i32 = row.try_get("id")?;
    let timestamp: DateTime<Utc> = row.try_get("timestamp")?;

    // `asset_alias_asset_event`: which aliases emitted this event.
    for alias_id in &alias_ids {
        sqlx::query(
            "insert into asset_alias_asset_event (alias_id, event_id) values ($1, $2) \
             on conflict do nothing",
        )
        .bind(alias_id)
        .bind(event_id)
        .execute(&mut **tx)
        .await?;
    }

    // `dags_to_queue_from_asset`, `_from_asset_alias` and `_from_asset_ref`. The alias
    // association alone does not queue a Dag: only an event that named the alias does.
    let rows = sqlx::query(
        r#"
        select d.dag_id, d.timetable_partitioned
          from dag d
         where not d.is_paused and not d.is_draining
           and (
             exists (select 1 from dag_schedule_asset_reference r
                      where r.dag_id = d.dag_id and r.asset_id = $1)
             or exists (select 1 from dag_schedule_asset_name_reference n
                         where n.dag_id = d.dag_id and n.name = $2)
             or exists (select 1 from dag_schedule_asset_uri_reference u
                         where u.dag_id = d.dag_id and u.uri = $3)
           )
        "#,
    )
    .bind(asset_id)
    .bind(&asset_name)
    .bind(&asset_uri)
    .fetch_all(&mut **tx)
    .await?;
    let mut consumers: BTreeMap<String, bool> = BTreeMap::new();
    for row in rows {
        consumers.insert(
            row.try_get("dag_id")?,
            row.try_get("timetable_partitioned")?,
        );
    }
    for alias_id in &alias_ids {
        let rows = sqlx::query(
            "select d.dag_id, d.timetable_partitioned \
               from dag d join dag_schedule_asset_alias_reference ar on ar.dag_id = d.dag_id \
              where ar.alias_id = $1 and not d.is_paused and not d.is_draining",
        )
        .bind(alias_id)
        .fetch_all(&mut **tx)
        .await?;
        for row in rows {
            consumers.insert(
                row.try_get("dag_id")?,
                row.try_get("timetable_partitioned")?,
            );
        }
    }

    let consumers = match teams {
        Some(teams) => {
            let filtered =
                filter_dags_by_team(tx, consumers.keys().cloned().collect(), teams, asset_id)
                    .await?;
            consumers
                .into_iter()
                .filter(|(dag_id, _)| filtered.contains(dag_id))
                .collect::<BTreeMap<_, _>>()
        }
        None => consumers,
    };

    let (partitioned, plain): (BTreeMap<_, _>, BTreeMap<_, _>) = consumers
        .into_iter()
        .partition(|(_, partitioned)| *partitioned);
    if !partitioned.is_empty() {
        let dags: Vec<String> = partitioned.keys().cloned().collect();
        queue_partitioned_dags(
            tx,
            &PartitionEvent {
                asset_id,
                asset_name: &asset_name,
                asset_uri: &asset_uri,
                partition_key,
                partition_date,
                event_id,
                source,
            },
            &dags,
        )
        .await?;
    }
    if partition_key.is_none() && !plain.is_empty() {
        let dags: Vec<String> = plain.keys().cloned().collect();
        sqlx::query(
            r#"
            insert into asset_dag_run_queue (target_dag_id, asset_event_id, asset_id, created_at)
            select unnest($1::varchar[]), $2, $3, clock_timestamp()
            on conflict (target_dag_id, asset_event_id) do nothing
            "#,
        )
        .bind(&dags)
        .bind(event_id)
        .bind(asset_id)
        .execute(&mut **tx)
        .await?;
    }

    Ok(Some(RegisteredEvent {
        id: event_id,
        timestamp,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_uses_the_mapper_of_each_condition_asset() {
        let var: Map<String, Value> = serde_json::from_value(json!({
            "asset_condition": {"__type": "asset_all", "objects": [
                {"__type": "asset", "name": "a", "uri": "s3://a", "group": "asset", "extra": {}},
                {"__type": "asset", "name": "b", "uri": "s3://b", "group": "asset", "extra": {}},
                {"__type": "asset_ref", "name": "n"},
                {"__type": "asset_ref", "uri": "s3://u"}
            ]},
            "partition_mapper_config": [
                [{"__type": "asset", "name": "a", "uri": "s3://a", "group": "asset", "extra": {}},
                 {"__type": "airflow.partition_mappers.fixed_key.FixedKeyMapper", "__var": {"downstream_key": "all"}}]
            ],
            "default_partition_mapper": {"__type": "airflow.partition_mappers.identity.IdentityMapper", "__var": {}}
        }))
        .unwrap();
        let fingerprint = rollup_fingerprint(&var);
        assert_eq!(
            fingerprint["a|s3://a"]["__type"],
            "airflow.partition_mappers.fixed_key.FixedKeyMapper"
        );
        assert_eq!(
            fingerprint["b|s3://b"]["__type"],
            "airflow.partition_mappers.identity.IdentityMapper"
        );
        assert_eq!(
            fingerprint["n|"]["__type"],
            "airflow.partition_mappers.identity.IdentityMapper"
        );
        assert_eq!(
            fingerprint["|s3://u"]["__type"],
            "airflow.partition_mappers.identity.IdentityMapper"
        );
    }

    #[test]
    fn mapper_name_lookup_does_not_fall_through_to_uri() {
        let var: Map<String, Value> = serde_json::from_value(json!({
            "partition_mapper_config": [
                [{"__type": "asset", "name": "a", "uri": "s3://a", "group": "asset", "extra": {}},
                 {"__type": "airflow.partition_mappers.fixed_key.FixedKeyMapper", "__var": {"downstream_key": "fixed"}}]
            ],
            "default_partition_mapper": {"__type": "airflow.partition_mappers.identity.IdentityMapper", "__var": {}}
        }))
        .unwrap();
        assert_eq!(
            mapper_for(&var, "a", "s3://a")["__type"],
            "airflow.partition_mappers.fixed_key.FixedKeyMapper"
        );
        // name is non-empty and unknown: the URI map is not consulted.
        assert_eq!(
            mapper_for(&var, "unknown", "s3://a")["__type"],
            "airflow.partition_mappers.identity.IdentityMapper"
        );
        // empty name falls back to the URI.
        assert_eq!(
            mapper_for(&var, "", "s3://a")["__type"],
            "airflow.partition_mappers.fixed_key.FixedKeyMapper"
        );
    }

    #[test]
    fn mapper_executes_identity_and_fixed_only() {
        let identity = Mapper::parse(&json!({
            "__type": "airflow.partition_mappers.identity.IdentityMapper", "__var": {}
        }));
        assert_eq!(
            identity.to_downstream("2026-01-01"),
            Some(vec!["2026-01-01".to_string()])
        );
        assert_eq!(identity.carry_partition_date(None), None);

        let fixed = Mapper::parse(&json!({
            "__type": "airflow.partition_mappers.fixed_key.FixedKeyMapper",
            "__var": {"downstream_key": "all", "max_downstream_keys": 5}
        }));
        assert_eq!(
            fixed.to_downstream("2026-01-01"),
            Some(vec!["all".to_string()])
        );
        assert_eq!(fixed.max_downstream_keys(), Some(5));
        assert_eq!(fixed.carry_partition_date(None), None);

        let custom = Mapper::parse(&json!({
            "__type": "plugins.custom.MyMapper", "__var": {}
        }));
        assert_eq!(custom.to_downstream("x"), None);
    }
}
