//! `TI.register_asset_changes_in_db` and the outlet partition-key validation.
//!
//! Sources: `models/taskinstance.py:2454-2667` (`register_asset_changes_in_db`),
//! `assets/manager.py:231-437` (`register_asset_change`, shared with the manual event route in
//! `airflow-assets`), and `execution_api/routes/task_instances.py:637-646,872-890`
//! (`_validate_outlet_event_partition_keys`, `ID_LEN`).
//!
//! The event, alias and run-queue writes are the `airflow-assets` port; this module only decides
//! which asset models an outlet names and with which `extra`/`partition_key`. Asset listener
//! hooks are user code the Rust stack cannot run. Of the built-in partition mappers only
//! `IdentityMapper` and `FixedKeyMapper` are ported: the `StartOf*`, `Product`, `Chain`,
//! `AllowedKey`, `FanOut` and `Rollup` mappers are Airflow code too, so with them the event is
//! stored but the consumer Dag is not queued, and the skipped consumer is reported (see
//! `airflow_assets::events`).

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use airflow_assets::events::{
    AssetChange, EventTeams, RegisteredEvent, TaskEventSource, register_asset_change,
};

use crate::port::ExecutionError;

/// `ID_LEN` (`airflow/utils/types.py`): the width of the id columns, `partition_key` included.
pub const ID_LEN: usize = 250;

/// The task attempt an outlet event belongs to.
pub struct TaskRef<'a> {
    pub id: Uuid,
    pub dag_id: &'a str,
    pub task_id: &'a str,
    pub run_id: &'a str,
    /// `get_public_map_index`: the region index for a non-regional task instance.
    pub map_index: i32,
    pub partition_key: Option<&'a str>,
    pub partition_date: Option<DateTime<Utc>>,
}

/// `_validate_outlet_event_partition_keys`: a per-emission partition key must not be empty or
/// longer than [`ID_LEN`]. Runs before any write.
pub fn validate_partition_keys(outlet_events: &[Value]) -> Result<(), String> {
    for event in outlet_events {
        let Some(partition_key) = event.get("partition_key") else {
            continue;
        };
        let Value::String(partition_key) = partition_key else {
            if partition_key.is_null() {
                continue;
            }
            return Err("partition_key in outlet event must be a string".to_string());
        };
        if partition_key.trim().is_empty() {
            return Err(format!(
                "partition_key in outlet event must not be empty or whitespace-only; got {}.",
                python_repr(partition_key)
            ));
        }
        let length = partition_key.chars().count();
        if length > ID_LEN {
            return Err(format!(
                "partition_key in outlet event must be at most {ID_LEN} characters; got {length}."
            ));
        }
    }
    Ok(())
}

/// Python's `repr()` for a string, which the validation message embeds.
fn python_repr(value: &str) -> String {
    let mut out = String::from("'");
    for character in value.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('\'');
    out
}

#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct AssetKey {
    name: String,
    uri: String,
}

/// One `outlet_events` entry for an asset: the payload `extra` and its own partition key.
struct Payload {
    extra: Value,
    partition_key: Option<String>,
}

fn asset_key(value: &Value) -> Option<AssetKey> {
    Some(AssetKey {
        name: value.get("name")?.as_str()?.to_string(),
        uri: value.get("uri")?.as_str()?.to_string(),
    })
}

fn asset_profile(value: &Value) -> (&str, Option<&str>, Option<&str>) {
    (
        value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default(),
        value.get("name").and_then(Value::as_str),
        value.get("uri").and_then(Value::as_str),
    )
}

/// `_register` closure of `register_asset_changes_in_db`: one `register_asset_change` call with
/// the run-level partition key/date, or one per outlet payload.
async fn register_for_asset(
    tx: &mut Transaction<'_, Postgres>,
    task: &TaskRef<'_>,
    asset_id: i32,
    payloads: Option<&[Payload]>,
) -> Result<Option<RegisteredEvent>, ExecutionError> {
    let source = TaskEventSource {
        task_instance_id: task.id,
        task_id: task.task_id.to_string(),
        dag_id: task.dag_id.to_string(),
        run_id: task.run_id.to_string(),
        map_index: task.map_index,
    };
    let teams = team_context(tx, task, asset_id).await?;
    let mut last = None;
    match payloads {
        None => {
            last = register_asset_change(
                tx,
                &AssetChange {
                    asset_id,
                    extra: None,
                    partition_key: task.partition_key,
                    partition_date: task.partition_date,
                    source: Some(&source),
                    source_alias_names: &[],
                    teams: teams.as_ref(),
                },
            )
            .await?;
        }
        Some(payloads) => {
            for payload in payloads {
                let effective_key = payload.partition_key.as_deref().or(task.partition_key);
                // The run-level date belongs to the run-level key only.
                let partition_date = if effective_key == task.partition_key {
                    task.partition_date
                } else {
                    None
                };
                last = register_asset_change(
                    tx,
                    &AssetChange {
                        asset_id,
                        extra: Some(&payload.extra),
                        partition_key: effective_key,
                        partition_date,
                        source: Some(&source),
                        source_alias_names: &[],
                        teams: teams.as_ref(),
                    },
                )
                .await?;
            }
        }
    }
    Ok(last)
}

/// The multi-team inputs of a task-produced event (`_filter_dags_by_team`): the Dag's bundle
/// team plus the outlet reference's consumer filter.
async fn team_context(
    tx: &mut Transaction<'_, Postgres>,
    task: &TaskRef<'_>,
    asset_id: i32,
) -> Result<Option<EventTeams>, ExecutionError> {
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    let team: Option<String> = sqlx::query_scalar(
        "select bt.team_name from dag d \
         left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
         where d.dag_id = $1",
    )
    .bind(task.dag_id)
    .fetch_optional(&mut **tx)
    .await?
    .flatten();
    let outlet: Option<(Option<Value>, bool)> = sqlx::query_as(
        "select allow_consumer_teams, allow_global_consumers \
         from task_outlet_asset_reference \
         where dag_id = $1 and task_id = $2 and asset_id = $3",
    )
    .bind(task.dag_id)
    .bind(task.task_id)
    .bind(asset_id)
    .fetch_optional(&mut **tx)
    .await?;
    let (allow_consumer_teams, allow_global_consumers) = match outlet {
        Some((teams, allow_global)) => (
            teams.and_then(|teams| serde_json::from_value::<Vec<String>>(teams).ok()),
            allow_global,
        ),
        None => (None, true),
    };
    Ok(Some(EventTeams {
        source_teams: team.into_iter().collect(),
        allow_consumer_teams,
        allow_global_consumers,
        source_is_api: false,
    }))
}

/// Canonical JSON text, the key Python's `json.dumps(..., sort_keys=True)` groups by.
fn canonical(value: &Value) -> String {
    fn sorted(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut entries: Vec<(String, Value)> = map
                    .iter()
                    .map(|(key, value)| (key.clone(), sorted(value)))
                    .collect();
                entries.sort_by(|left, right| left.0.cmp(&right.0));
                Value::Object(entries.into_iter().collect())
            }
            Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
            other => other.clone(),
        }
    }
    sorted(value).to_string()
}

/// `register_asset_changes_in_db` for the `PATCH /state` success transition.
pub async fn register(
    tx: &mut Transaction<'_, Postgres>,
    task: &TaskRef<'_>,
    task_outlets: &[Value],
    outlet_events: &[Value],
) -> Result<(), ExecutionError> {
    // Fast path: no outlets and no outlet events.
    if task_outlets.is_empty() && outlet_events.is_empty() {
        return Ok(());
    }

    let mut asset_keys: Vec<AssetKey> = Vec::new();
    let mut asset_name_refs: BTreeSet<String> = BTreeSet::new();
    let mut asset_uri_refs: BTreeSet<String> = BTreeSet::new();
    let mut outlet_alias_names: BTreeSet<String> = BTreeSet::new();
    for outlet in task_outlets {
        match asset_profile(outlet) {
            ("Asset", Some(name), Some(uri)) => {
                let key = AssetKey {
                    name: name.to_string(),
                    uri: uri.to_string(),
                };
                if !asset_keys.contains(&key) {
                    asset_keys.push(key);
                }
            }
            ("AssetNameRef", Some(name), _) => {
                asset_name_refs.insert(name.to_string());
            }
            ("AssetUriRef", _, Some(uri)) => {
                asset_uri_refs.insert(uri.to_string());
            }
            ("AssetAlias", Some(name), _) => {
                outlet_alias_names.insert(name.to_string());
            }
            _ => {}
        }
    }

    // Payloads per exact asset key; alias-emitted events are handled below with the run key.
    let mut payloads: Vec<(AssetKey, Vec<Payload>)> = Vec::new();
    for event in outlet_events {
        if event.get("source_alias_name").is_some() {
            continue;
        }
        let Some(key) = event.get("dest_asset_key").and_then(asset_key) else {
            continue;
        };
        let payload = Payload {
            extra: event
                .get("extra")
                .filter(|extra| !extra.is_null())
                .cloned()
                .unwrap_or_else(|| json!({})),
            partition_key: event
                .get("partition_key")
                .and_then(Value::as_str)
                .map(str::to_string),
        };
        match payloads.iter_mut().find(|(existing, _)| existing == &key) {
            Some((_, list)) => list.push(payload),
            None => payloads.push((key, vec![payload])),
        }
    }

    let models = active_asset_models(tx, &asset_keys, &asset_name_refs, &asset_uri_refs).await?;
    let mut by_key: HashMap<AssetKey, i32> = HashMap::new();
    let mut by_name: HashMap<String, (AssetKey, i32)> = HashMap::new();
    let mut by_uri: HashMap<String, (AssetKey, i32)> = HashMap::new();
    for (id, name, uri) in models {
        let key = AssetKey {
            name: name.clone(),
            uri: uri.clone(),
        };
        by_key.insert(key.clone(), id);
        by_name.insert(name, (key.clone(), id));
        by_uri.insert(uri, (key, id));
    }

    for key in &asset_keys {
        let Some(asset_id) = by_key.get(key).copied() else {
            eprintln!(
                "airflow-execution: task has inactive asset Asset(name={}, uri={}) in inlets or outlets",
                key.name, key.uri
            );
            continue;
        };
        let payloads = payloads
            .iter()
            .find(|(existing, _)| existing == key)
            .map(|(_, payloads)| payloads.as_slice());
        register_for_asset(tx, task, asset_id, payloads).await?;
    }
    for name in &asset_name_refs {
        let Some((key, asset_id)) = by_name.get(name) else {
            eprintln!(
                "airflow-execution: task has inactive asset Asset.ref(name={name}) in inlets or outlets"
            );
            continue;
        };
        let payloads = payloads
            .iter()
            .find(|(existing, _)| existing == key)
            .map(|(_, payloads)| payloads.as_slice());
        register_for_asset(tx, task, *asset_id, payloads).await?;
    }
    for uri in &asset_uri_refs {
        let Some((key, asset_id)) = by_uri.get(uri) else {
            eprintln!(
                "airflow-execution: task has inactive asset Asset.ref(uri={uri}) in inlets or outlets"
            );
            continue;
        };
        let payloads = payloads
            .iter()
            .find(|(existing, _)| existing == key)
            .map(|(_, payloads)| payloads.as_slice());
        register_for_asset(tx, task, *asset_id, payloads).await?;
    }

    // Alias outlets: one event per (resolved asset, asset extra, event extra), carrying the
    // emitting alias names. The asset may not exist yet; the reference creates it here.
    let mut alias_events: Vec<(AssetKey, String, String, BTreeSet<String>)> = Vec::new();
    for event in outlet_events {
        let Some(alias_name) = event.get("source_alias_name").and_then(Value::as_str) else {
            continue;
        };
        if !outlet_alias_names.contains(alias_name) {
            continue;
        }
        let Some(key) = event.get("dest_asset_key").and_then(asset_key) else {
            continue;
        };
        let dest_extra = canonical(event.get("dest_asset_extra").unwrap_or(&json!({})));
        let event_extra = canonical(event.get("extra").unwrap_or(&json!({})));
        match alias_events.iter_mut().find(|(existing, dest, extra, _)| {
            existing == &key && dest == &dest_extra && extra == &event_extra
        }) {
            Some((_, _, _, aliases)) => {
                aliases.insert(alias_name.to_string());
            }
            None => alias_events.push((
                key,
                dest_extra,
                event_extra,
                BTreeSet::from([alias_name.to_string()]),
            )),
        }
    }
    for (key, dest_extra, event_extra, aliases) in alias_events {
        let dest_extra: Value = serde_json::from_str(&dest_extra).unwrap_or_else(|_| json!({}));
        let event_extra: Value = serde_json::from_str(&event_extra).unwrap_or_else(|_| json!({}));
        let alias_names: Vec<String> = aliases.into_iter().collect();
        let asset_id = match by_key.get(&key) {
            Some(id) => *id,
            None => {
                sqlx::query(
                    r#"
                    insert into asset (name, uri, "group", extra, created_at, updated_at)
                    values ($1, $2, 'asset', $3, now(), now())
                    on conflict (name, uri) do nothing
                    "#,
                )
                .bind(&key.name)
                .bind(&key.uri)
                .bind(&dest_extra)
                .execute(&mut **tx)
                .await?;
                let id: i32 =
                    sqlx::query_scalar("select id from asset where name = $1 and uri = $2")
                        .bind(&key.name)
                        .bind(&key.uri)
                        .fetch_one(&mut **tx)
                        .await?;
                by_key.insert(key.clone(), id);
                id
            }
        };
        let source = TaskEventSource {
            task_instance_id: task.id,
            task_id: task.task_id.to_string(),
            dag_id: task.dag_id.to_string(),
            run_id: task.run_id.to_string(),
            map_index: task.map_index,
        };
        let teams = team_context(tx, task, asset_id).await?;
        let event = register_asset_change(
            tx,
            &AssetChange {
                asset_id,
                extra: Some(&event_extra),
                partition_key: task.partition_key,
                partition_date: task.partition_date,
                source: Some(&source),
                source_alias_names: &alias_names,
                teams: teams.as_ref(),
            },
        )
        .await?;
        if event.is_none() {
            eprintln!(
                "airflow-execution: could not register the alias asset event for Asset(name={}, uri={})",
                key.name, key.uri
            );
        }
    }
    Ok(())
}

/// The active asset models named by exact keys, names or URIs
/// (`models/taskinstance.py:2508-2520`).
async fn active_asset_models(
    tx: &mut Transaction<'_, Postgres>,
    keys: &[AssetKey],
    name_refs: &BTreeSet<String>,
    uri_refs: &BTreeSet<String>,
) -> Result<Vec<(i32, String, String)>, ExecutionError> {
    let names: Vec<String> = keys.iter().map(|key| key.name.clone()).collect();
    let uris: Vec<String> = keys.iter().map(|key| key.uri.clone()).collect();
    let name_refs: Vec<String> = name_refs.iter().cloned().collect();
    let uri_refs: Vec<String> = uri_refs.iter().cloned().collect();
    let rows = sqlx::query_as::<_, (i32, String, String)>(
        r#"
        select a.id, a.name, a.uri
          from asset a
         where exists (select 1 from asset_active aa where aa.name = a.name and aa.uri = a.uri)
           and (
             (a.name, a.uri) in (select * from unnest($1::varchar[], $2::varchar[]))
             or a.name = any($3::varchar[])
             or a.uri = any($4::varchar[])
           )
        "#,
    )
    .bind(&names)
    .bind(&uris)
    .bind(&name_refs)
    .bind(&uri_refs)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows)
}

/// `TIRunContext.dag_run.consumed_asset_events` (`datamodels/taskinstance.py:350-362`,
/// eager-loaded at `routes/task_instances.py:322-323`).
pub async fn consumed_asset_events(
    connection: &mut sqlx::PgConnection,
    dag_run_id: i32,
) -> Result<Value, ExecutionError> {
    let rows = sqlx::query(
        r#"
        select e.id, e.extra, e.source_task_id, e.source_dag_id, e.source_run_id,
               e.source_map_index, e."timestamp", e.partition_key,
               a.name, a.uri, a.extra as asset_extra,
               (select coalesce(json_agg(json_build_object('name', al.name) order by al.name), '[]'::json)
                  from asset_alias_asset_event aae
                  join asset_alias al on al.id = aae.alias_id
                 where aae.event_id = e.id) as source_aliases
          from dagrun_asset_event dae
          join asset_event e on e.id = dae.event_id
          join asset a on a.id = e.asset_id
         where dae.dag_run_id = $1
         order by e.id
        "#,
    )
    .bind(dag_run_id)
    .fetch_all(&mut *connection)
    .await?;
    let mut events = Vec::with_capacity(rows.len());
    for row in &rows {
        use sqlx::Row;
        events.push(json!({
            "asset": {
                "name": row.try_get::<String, _>("name")?,
                "uri": row.try_get::<String, _>("uri")?,
                "extra": row.try_get::<Value, _>("asset_extra")?,
            },
            "extra": row.try_get::<Value, _>("extra")?,
            "source_task_id": row.try_get::<Option<String>, _>("source_task_id")?,
            "source_dag_id": row.try_get::<Option<String>, _>("source_dag_id")?,
            "source_run_id": row.try_get::<Option<String>, _>("source_run_id")?,
            "source_map_index": row.try_get::<Option<i32>, _>("source_map_index")?,
            "source_aliases": row.try_get::<Value, _>("source_aliases")?,
            "timestamp": crate::port::isoformat_utc(row.try_get("timestamp")?),
            "partition_key": row.try_get::<Option<String>, _>("partition_key")?,
        }));
    }
    Ok(Value::Array(events))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_key_validation_matches_the_reference_rules() {
        assert!(validate_partition_keys(&[]).is_ok());
        assert!(validate_partition_keys(&[json!({"extra": {}})]).is_ok());
        assert!(validate_partition_keys(&[json!({"partition_key": null})]).is_ok());
        assert!(validate_partition_keys(&[json!({"partition_key": "2026-01-01"})]).is_ok());
        assert_eq!(
            validate_partition_keys(&[json!({"partition_key": "  "})]).unwrap_err(),
            "partition_key in outlet event must not be empty or whitespace-only; got '  '."
        );
        assert_eq!(
            validate_partition_keys(&[json!({"partition_key": "a".repeat(ID_LEN + 1)})])
                .unwrap_err(),
            format!(
                "partition_key in outlet event must be at most {ID_LEN} characters; got {}.",
                ID_LEN + 1
            )
        );
        assert!(validate_partition_keys(&[json!({"partition_key": "a".repeat(ID_LEN)})]).is_ok());
    }

    #[test]
    fn python_repr_escapes_like_python() {
        assert_eq!(python_repr("plain"), "'plain'");
        assert_eq!(python_repr("it's"), "'it\\'s'");
        assert_eq!(python_repr("a\\b"), "'a\\\\b'");
        assert_eq!(python_repr("a\nb"), "'a\\nb'");
    }

    #[test]
    fn canonical_json_sorts_keys() {
        assert_eq!(
            canonical(&json!({"b": 1, "a": {"d": 2, "c": 3}})),
            r#"{"a":{"c":3,"d":2},"b":1}"#
        );
    }
}
