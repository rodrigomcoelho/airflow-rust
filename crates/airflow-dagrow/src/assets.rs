//! `AssetModelOperation` and `update_dag_asset_expression`.
//!
//! Sources: `dag_processing/collection.py:849-907` (`update_dag_asset_expression`),
//! `:903-1002` (`_get_task_ports`, `_get_dag_assets`, `_find_all_assets`,
//! `_find_all_asset_aliases`, `AssetModelOperation.collect`), `:1004-1241` (`sync_assets`,
//! `sync_asset_aliases`, `activate_assets_if_possible` and the reference syncs), and
//! `serialization/definitions/dag.py:244-276` for the order the manager runs them in.
//!
//! The serialized document carries asset objects in two shapes: a timetable condition is
//! encoded flattened (`{"__type": "asset", "name": ...}`, `serialize.rs::encode_asset_like`),
//! while a task's `inlets`/`outlets` go through the generic object encoder and carry a `__var`
//! body (`{"__type": "asset", "__var": {...}}`). Both are read through [`body`].
//!
//! Asset listener hooks (`AssetManager.notify_asset_created`/`notify_asset_changed`) are user
//! plugin code that this stack cannot run, the same documented boundary as the import-error
//! listeners in `docs/FUNCTIONAL_GAPS.md` DP-07. `asset_active` orphanage
//! (`_update_asset_orphanage`) runs in the scheduler, not the Dag processor.
//!
//! Watcher trigger rows ([`add_asset_trigger_references`]) are keyed by
//! `(classpath, BaseSerialization kwargs)`, never by the Python in-process `hash()` the reference
//! uses as its identity test, and never by the Fernet token: encryption is randomized, so the
//! reference's `(classpath, encrypted_kwargs)` lookup only finds a row it just encrypted itself.
//! Two assets sharing a trigger in one sync therefore share one row, and a later sync creates a
//! second row, exactly like the reference.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde_json::{Map, Value, json};
use sqlx::{Postgres, Row, Transaction};

use crate::port::{ProjectError, asset_expression};
use crate::write::WriteError;

/// Transaction-level advisory lock serializing `asset_active` inserts across Dag processors.
const ASSET_ACTIVE_LOCK: i64 = i64::from_be_bytes(*b"assetact");

/// `AssetAccessControl` fields an asset carries into the reference tables
/// (`serialization/definitions/assets.py:119-127`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AccessControl {
    /// `access_control.get("producer_teams", [])`: stored as JSON, `[]` when absent.
    pub producer_teams: Vec<String>,
    /// `access_control.get("consumer_teams")`: no default, so absent stays SQL `NULL`.
    pub consumer_teams: Option<Vec<String>>,
    /// `access_control.get("allow_global", True)`.
    pub allow_global: bool,
}

/// One `AssetWatcher` of an asset (`SerializedAssetWatcher`).
#[derive(Debug, Clone, PartialEq)]
pub struct WatcherDef {
    /// `AssetWatcher.name`, the label the UI shows.
    pub name: String,
    /// `watcher.trigger.classpath`.
    pub classpath: String,
    /// `encode_trigger(watcher.trigger)["kwargs"]`: every value in its `BaseSerialization`
    /// form, exactly what `Trigger.encrypt_kwargs` reads.
    pub kwargs: Value,
    /// `watcher.trigger.queue`; not part of the trigger identity (`BaseEventTrigger.hash`).
    pub queue: Option<String>,
}

impl WatcherDef {
    /// `BaseEventTrigger.hash` without the Python in-process hash: the classpath and the
    /// canonical kwargs JSON.
    fn identity(&self) -> (String, String) {
        (self.classpath.clone(), canonical_json(&self.kwargs))
    }
}

/// One `asset` leaf (`SerializedAsset`).
#[derive(Debug, Clone, PartialEq)]
pub struct AssetDef {
    pub name: String,
    pub uri: String,
    pub group: String,
    pub extra: Value,
    pub access_control: AccessControl,
    /// `watchers`, deduplicated by trigger identity like `encode_trigger`'s hash dict.
    pub watchers: Vec<WatcherDef>,
}

/// One `asset_alias` leaf (`SerializedAssetAlias`).
#[derive(Debug, Clone, PartialEq)]
pub struct AliasDef {
    pub name: String,
    pub group: String,
}

/// Everything `AssetModelOperation.collect` gathers for one parsed batch of Dags.
#[derive(Debug, Default)]
pub struct Collected {
    /// `schedule_asset_references`, in Dag order; each list keeps document order.
    pub schedule_assets: Vec<(String, Vec<AssetDef>)>,
    /// `schedule_asset_alias_references`, in Dag order.
    pub schedule_aliases: Vec<(String, Vec<AliasDef>)>,
    /// `schedule_asset_name_references` (dag_id, name).
    pub schedule_names: BTreeSet<(String, String)>,
    /// `schedule_asset_uri_references` (dag_id, uri).
    pub schedule_uris: BTreeSet<(String, String)>,
    /// `inlet_references`: dag_id -> (task_id, asset) in task order.
    pub inlets: Vec<(String, Vec<(String, AssetDef)>)>,
    /// `outlet_references`: dag_id -> (task_id, asset) in task order.
    pub outlets: Vec<(String, Vec<(String, AssetDef)>)>,
    /// `assets`: (name, uri) -> definition, first position, last value wins.
    pub assets: Vec<AssetDef>,
    /// `asset_aliases`: name -> definition, first position, last value wins.
    pub asset_aliases: Vec<AliasDef>,
    asset_index: HashMap<(String, String), usize>,
    alias_index: HashMap<String, usize>,
}

impl Collected {
    fn asset(&self, name: &str, uri: &str) -> Option<&AssetDef> {
        let position = *self.asset_index.get(&(name.to_string(), uri.to_string()))?;
        self.assets.get(position)
    }

    fn push_asset(&mut self, asset: AssetDef) {
        let key = (asset.name.clone(), asset.uri.clone());
        match self.asset_index.get(&key) {
            Some(position) => self.assets[*position] = asset,
            None => {
                self.asset_index.insert(key, self.assets.len());
                self.assets.push(asset);
            }
        }
    }

    fn push_alias(&mut self, alias: AliasDef) {
        match self.alias_index.get(&alias.name) {
            Some(position) => self.asset_aliases[*position] = alias,
            None => {
                self.alias_index
                    .insert(alias.name.clone(), self.asset_aliases.len());
                self.asset_aliases.push(alias);
            }
        }
    }
}

/// The `__var` body of a serialized object, or the object itself when flattened.
fn body(value: &Value) -> Result<&Map<String, Value>, ProjectError> {
    match value.get("__var") {
        Some(Value::Object(map)) => Ok(map),
        Some(_) => Err(ProjectError::InvalidAsset),
        None => value.as_object().ok_or(ProjectError::InvalidAsset),
    }
}

fn kind(value: &Value) -> Result<&str, ProjectError> {
    value
        .get("__type")
        .and_then(Value::as_str)
        .ok_or(ProjectError::InvalidAsset)
}

fn text(map: &Map<String, Value>, key: &'static str) -> Result<String, ProjectError> {
    map.get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(ProjectError::InvalidAsset)
}

fn optional_text(map: &Map<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn string_list(value: Option<&Value>) -> Option<Vec<String>> {
    match value {
        Some(Value::Array(items)) => Some(
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
        ),
        _ => None,
    }
}

fn access_control(map: &Map<String, Value>) -> AccessControl {
    let control = map.get("access_control").and_then(Value::as_object);
    let producer_teams = control
        .and_then(|control| string_list(control.get("producer_teams")))
        .unwrap_or_default();
    let consumer_teams = control.and_then(|control| string_list(control.get("consumer_teams")));
    let allow_global = control
        .and_then(|control| control.get("allow_global"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    AccessControl {
        producer_teams,
        consumer_teams,
        allow_global,
    }
}

fn asset_def(value: &Value, dag_id: &str) -> Result<AssetDef, ProjectError> {
    let map = body(value)?;
    let name = text(map, "name")?;
    let uri = text(map, "uri")?;
    Ok(AssetDef {
        watchers: watcher_defs(map, dag_id, &name, &uri),
        name,
        uri,
        group: text(map, "group")?,
        extra: map.get("extra").cloned().unwrap_or_else(|| json!({})),
        access_control: access_control(map),
    })
}

/// `watchers` of a serialized asset: one entry per `SerializedAssetWatcher`, deduplicated like
/// the reference's hash-keyed dict (first position, last value). A malformed watcher is logged
/// with its Dag, asset and reason, and skipped: it must not lose the other watchers or the file.
fn watcher_defs(
    map: &Map<String, Value>,
    dag_id: &str,
    asset_name: &str,
    asset_uri: &str,
) -> Vec<WatcherDef> {
    let mut watchers: Vec<WatcherDef> = Vec::new();
    let Some(value) = map.get("watchers") else {
        return watchers;
    };
    let Some(items) = value.as_array() else {
        eprintln!(
            "airflow-dagrow: dag {dag_id}: asset {asset_name}|{asset_uri}: \
             skipping watchers: not a list"
        );
        return watchers;
    };
    for (index, item) in items.iter().enumerate() {
        match watcher_def(item) {
            Ok(watcher) => match watchers
                .iter_mut()
                .find(|existing| existing.identity() == watcher.identity())
            {
                Some(existing) => *existing = watcher,
                None => watchers.push(watcher),
            },
            Err(reason) => eprintln!(
                "airflow-dagrow: dag {dag_id}: asset {asset_name}|{asset_uri}: \
                 skipping watcher {index}: {reason}"
            ),
        }
    }
    watchers
}

fn watcher_def(value: &Value) -> Result<WatcherDef, String> {
    let object = value.as_object().ok_or("the watcher is not an object")?;
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .ok_or("the watcher has no name")?;
    let trigger = object
        .get("trigger")
        .and_then(Value::as_object)
        .ok_or("the watcher has no trigger")?;
    let classpath = trigger
        .get("classpath")
        .and_then(Value::as_str)
        .ok_or("the trigger has no classpath")?;
    let kwargs = match trigger.get("kwargs") {
        None => json!({}),
        Some(Value::Object(kwargs)) => Value::Object(kwargs.clone()),
        Some(_) => return Err("the trigger kwargs are not an object".to_string()),
    };
    Ok(WatcherDef {
        name: name.to_string(),
        classpath: classpath.to_string(),
        kwargs,
        queue: trigger
            .get("queue")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

fn alias_def(value: &Value) -> Result<AliasDef, ProjectError> {
    let map = body(value)?;
    Ok(AliasDef {
        name: text(map, "name")?,
        group: text(map, "group")?,
    })
}

/// Walk a timetable condition like `SerializedAssetBase.iter_assets`/`iter_asset_aliases`/
/// `iter_asset_refs`: assets, aliases and name/URI references in document order.
fn walk_condition(
    value: &Value,
    dag_id: &str,
    assets: &mut Vec<AssetDef>,
    aliases: &mut Vec<AliasDef>,
    names: &mut BTreeSet<String>,
    uris: &mut BTreeSet<String>,
) -> Result<(), ProjectError> {
    match kind(value)? {
        "asset" => assets.push(asset_def(value, dag_id)?),
        "asset_alias" => aliases.push(alias_def(value)?),
        "asset_ref" => {
            let map = body(value)?;
            match (optional_text(map, "name"), optional_text(map, "uri")) {
                (Some(name), _) => {
                    names.insert(name);
                }
                (None, Some(uri)) => {
                    uris.insert(uri);
                }
                (None, None) => return Err(ProjectError::InvalidAsset),
            }
        }
        "asset_all" | "asset_any" => {
            let objects = value
                .get("objects")
                .and_then(Value::as_array)
                .ok_or(ProjectError::InvalidAsset)?;
            for object in objects {
                walk_condition(object, dag_id, assets, aliases, names, uris)?;
            }
        }
        _ => return Err(ProjectError::InvalidAsset),
    }
    Ok(())
}

/// `AssetModelOperation.collect(dags)` (`collection.py:968-1002`).
pub fn collect(dags: &[(&str, &Value)]) -> Result<Collected, ProjectError> {
    let mut collected = Collected::default();
    for (dag_id, data) in dags {
        let dag = data.get("dag").ok_or(ProjectError::MissingDag)?;

        let mut schedule_assets = Vec::new();
        let mut schedule_aliases = Vec::new();
        let mut names = BTreeSet::new();
        let mut uris = BTreeSet::new();
        if let Some(condition) = dag
            .get("timetable")
            .and_then(|timetable| timetable.get("__var"))
            .and_then(|var| var.get("asset_condition"))
        {
            walk_condition(
                condition,
                dag_id,
                &mut schedule_assets,
                &mut schedule_aliases,
                &mut names,
                &mut uris,
            )?;
        }
        collected
            .schedule_names
            .extend(names.into_iter().map(|name| (dag_id.to_string(), name)));
        collected
            .schedule_uris
            .extend(uris.into_iter().map(|uri| (dag_id.to_string(), uri)));
        // `_find_all_assets`/`_find_all_asset_aliases` walk each Dag in turn: timetable first,
        // then task ports. The dedup keeps the first position and the last value.
        for asset in &schedule_assets {
            collected.push_asset(asset.clone());
        }
        for alias in &schedule_aliases {
            collected.push_alias(alias.clone());
        }
        collected
            .schedule_assets
            .push((dag_id.to_string(), schedule_assets));
        collected
            .schedule_aliases
            .push((dag_id.to_string(), schedule_aliases));

        // `_get_dag_assets`: only a top-level port that deserializes to SerializedAsset(Alias)
        // counts; a nested boolean condition in a port is not one.
        let mut inlets = Vec::new();
        let mut outlets = Vec::new();
        for task in dag
            .get("tasks")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(task) = task.get("__var").and_then(Value::as_object) else {
                continue;
            };
            let task_id = text(task, "task_id")?;
            let mapped = task
                .get("_is_mapped")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let ports = if mapped {
                task.get("partial_kwargs").and_then(Value::as_object)
            } else {
                Some(task)
            };
            let Some(ports) = ports else {
                continue;
            };
            for (key, destination) in [("inlets", &mut inlets), ("outlets", &mut outlets)] {
                for port in ports
                    .get(key)
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    // `_get_dag_assets` keeps only ports that deserialize to an asset or an
                    // alias; a string, number, tuple, dict or boolean condition is ignored.
                    let Ok(port_kind) = kind(port) else {
                        continue;
                    };
                    match port_kind {
                        "asset" => {
                            let asset = asset_def(port, dag_id)?;
                            collected.push_asset(asset.clone());
                            destination.push((task_id.clone(), asset));
                        }
                        "asset_alias" => collected.push_alias(alias_def(port)?),
                        _ => {}
                    }
                }
            }
        }
        collected.inlets.push((dag_id.to_string(), inlets));
        collected.outlets.push((dag_id.to_string(), outlets));
    }
    Ok(collected)
}

/// Ids of the synced `asset` rows, keyed the way the references look them up.
#[derive(Debug, Default)]
pub struct AssetIds {
    assets: HashMap<(String, String), i32>,
}

impl AssetIds {
    pub fn asset_id(&self, name: &str, uri: &str) -> Option<i32> {
        self.assets
            .get(&(name.to_string(), uri.to_string()))
            .copied()
    }
}

/// `asset_manager.create_assets` + the update half of `sync_assets` (`collection.py:1004-1025`).
async fn sync_assets(
    tx: &mut Transaction<'_, Postgres>,
    assets: &[AssetDef],
) -> Result<HashMap<(String, String), i32>, WriteError> {
    let mut ids = HashMap::new();
    let mut ordered: Vec<&AssetDef> = assets.iter().collect();
    ordered.sort_by(|left, right| (&left.name, &left.uri).cmp(&(&right.name, &right.uri)));
    for asset in ordered {
        let id: Option<i32> = sqlx::query_scalar(
            r#"
            insert into asset (name, uri, "group", extra, created_at, updated_at)
            values ($1, $2, $3, $4::json, now(), now())
            on conflict (name, uri) do update
               set "group" = excluded."group", extra = excluded.extra, updated_at = now()
             where asset."group" is distinct from excluded."group"
                or asset.extra::jsonb is distinct from excluded.extra::jsonb
            returning id
            "#,
        )
        .bind(&asset.name)
        .bind(&asset.uri)
        .bind(&asset.group)
        .bind(&asset.extra)
        .fetch_optional(&mut **tx)
        .await?;
        let id = match id {
            Some(id) => id,
            None => {
                sqlx::query_scalar("select id from asset where name = $1 and uri = $2")
                    .bind(&asset.name)
                    .bind(&asset.uri)
                    .fetch_one(&mut **tx)
                    .await?
            }
        };
        ids.insert((asset.name.clone(), asset.uri.clone()), id);
    }
    Ok(ids)
}

/// `sync_asset_aliases` (`collection.py:1027-1046`).
async fn sync_asset_aliases(
    tx: &mut Transaction<'_, Postgres>,
    aliases: &[AliasDef],
) -> Result<HashMap<String, i32>, WriteError> {
    let mut ids = HashMap::new();
    let mut ordered: Vec<&AliasDef> = aliases.iter().collect();
    ordered.sort_by_key(|alias| &alias.name);
    for alias in ordered {
        let id: Option<i32> = sqlx::query_scalar(
            r#"
            insert into asset_alias (name, "group") values ($1, $2)
            on conflict (name) do update set "group" = excluded."group"
             where asset_alias."group" is distinct from excluded."group"
            returning id
            "#,
        )
        .bind(&alias.name)
        .bind(&alias.group)
        .fetch_optional(&mut **tx)
        .await?;
        let id = match id {
            Some(id) => id,
            None => {
                sqlx::query_scalar("select id from asset_alias where name = $1")
                    .bind(&alias.name)
                    .fetch_one(&mut **tx)
                    .await?
            }
        };
        ids.insert(alias.name.clone(), id);
    }
    Ok(ids)
}

/// `add_dag_asset_references` (`collection.py:1075-1115`): delete gone, update teams on kept,
/// insert new. The whole method is skipped when the batch collected no assets.
async fn add_dag_asset_references(
    tx: &mut Transaction<'_, Postgres>,
    collected: &Collected,
    ids: &HashMap<(String, String), i32>,
) -> Result<(), WriteError> {
    if ids.is_empty() {
        return Ok(());
    }
    for (dag_id, references) in &collected.schedule_assets {
        if references.is_empty() {
            sqlx::query("delete from dag_schedule_asset_reference where dag_id = $1")
                .bind(dag_id)
                .execute(&mut **tx)
                .await?;
            continue;
        }
        // `referenced_assets` is a dict keyed by the model, so a repeated reference keeps the
        // first position and the last access control.
        let mut referenced: Vec<(i32, Vec<String>, bool)> = Vec::new();
        for reference in references {
            let asset = collected
                .asset(&reference.name, &reference.uri)
                .ok_or_else(|| WriteError::MissingAsset(reference.name.clone()))?;
            let asset_id = ids[&(asset.name.clone(), asset.uri.clone())];
            let entry = (
                asset_id,
                reference.access_control.producer_teams.clone(),
                reference.access_control.allow_global,
            );
            match referenced.iter_mut().find(|(id, _, _)| *id == asset_id) {
                Some(existing) => *existing = entry,
                None => referenced.push(entry),
            }
        }
        let referenced_ids: Vec<i32> = referenced.iter().map(|(id, _, _)| *id).collect();
        sqlx::query(
            "delete from dag_schedule_asset_reference where dag_id = $1 and asset_id <> all($2)",
        )
        .bind(dag_id)
        .bind(&referenced_ids)
        .execute(&mut **tx)
        .await?;
        for (asset_id, teams, allow_global) in &referenced {
            sqlx::query(
                r#"
                insert into dag_schedule_asset_reference
                    (asset_id, dag_id, allow_producer_teams, allow_global_producers, created_at, updated_at)
                values ($1, $2, $3::json, $4, now(), now())
                on conflict (asset_id, dag_id) do update
                   set allow_producer_teams = excluded.allow_producer_teams,
                       allow_global_producers = excluded.allow_global_producers,
                       updated_at = now()
                 where dag_schedule_asset_reference.allow_producer_teams::jsonb
                           is distinct from excluded.allow_producer_teams::jsonb
                    or dag_schedule_asset_reference.allow_global_producers
                           is distinct from excluded.allow_global_producers
                "#,
            )
            .bind(asset_id)
            .bind(dag_id)
            .bind(json!(teams))
            .bind(allow_global)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

/// `add_dag_asset_alias_references` (`collection.py:1117-1141`).
async fn add_dag_asset_alias_references(
    tx: &mut Transaction<'_, Postgres>,
    collected: &Collected,
    ids: &HashMap<String, i32>,
) -> Result<(), WriteError> {
    if ids.is_empty() {
        return Ok(());
    }
    for (dag_id, references) in &collected.schedule_aliases {
        if references.is_empty() {
            sqlx::query("delete from dag_schedule_asset_alias_reference where dag_id = $1")
                .bind(dag_id)
                .execute(&mut **tx)
                .await?;
            continue;
        }
        let mut referenced: Vec<i32> = Vec::new();
        for reference in references {
            let alias_id = ids[&reference.name];
            if !referenced.contains(&alias_id) {
                referenced.push(alias_id);
            }
        }
        sqlx::query(
            "delete from dag_schedule_asset_alias_reference where dag_id = $1 and alias_id <> all($2)",
        )
        .bind(dag_id)
        .bind(&referenced)
        .execute(&mut **tx)
        .await?;
        for alias_id in &referenced {
            sqlx::query(
                r#"
                insert into dag_schedule_asset_alias_reference
                    (alias_id, dag_id, created_at, updated_at)
                values ($1, $2, now(), now())
                on conflict (alias_id, dag_id) do nothing
                "#,
            )
            .bind(alias_id)
            .bind(dag_id)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

/// `_add_dag_asset_references` (`collection.py:1143-1180`): per Dag, delete gone and insert new.
/// An empty reference set returns early, so stale rows of a Dag that lost its references stay.
async fn add_dag_asset_name_uri_references(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    existing_sql: &'static str,
    delete_sql: &'static str,
    insert_sql: &'static str,
    references: &[String],
) -> Result<(), WriteError> {
    if references.is_empty() {
        return Ok(());
    }
    let existing: Vec<String> = sqlx::query_scalar(existing_sql)
        .bind(dag_id)
        .fetch_all(&mut **tx)
        .await?;
    let wanted: BTreeSet<&String> = references.iter().collect();
    let old: Vec<&String> = existing
        .iter()
        .filter(|value| !wanted.contains(*value))
        .collect();
    if !old.is_empty() {
        sqlx::query(delete_sql)
            .bind(dag_id)
            .bind(old.iter().map(|value| (*value).clone()).collect::<Vec<_>>())
            .execute(&mut **tx)
            .await?;
    }
    for reference in references {
        if existing.contains(reference) {
            continue;
        }
        sqlx::query(insert_sql)
            .bind(dag_id)
            .bind(reference)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

/// `add_dag_asset_name_uri_references` (`collection.py:1168-1180`).
async fn add_dag_asset_name_uri(
    tx: &mut Transaction<'_, Postgres>,
    collected: &Collected,
) -> Result<(), WriteError> {
    let mut names: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for (dag_id, name) in &collected.schedule_names {
        names.entry(dag_id).or_default().push(name.clone());
    }
    for (dag_id, references) in names {
        add_dag_asset_name_uri_references(
            tx,
            dag_id,
            "select name from dag_schedule_asset_name_reference where dag_id = $1",
            "delete from dag_schedule_asset_name_reference where dag_id = $1 and name = any($2)",
            "insert into dag_schedule_asset_name_reference (name, dag_id, created_at) values ($2, $1, now())",
            &references,
        )
        .await?;
    }
    let mut uris: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for (dag_id, uri) in &collected.schedule_uris {
        uris.entry(dag_id).or_default().push(uri.clone());
    }
    for (dag_id, references) in uris {
        add_dag_asset_name_uri_references(
            tx,
            dag_id,
            "select uri from dag_schedule_asset_uri_reference where dag_id = $1",
            "delete from dag_schedule_asset_uri_reference where dag_id = $1 and uri = any($2)",
            "insert into dag_schedule_asset_uri_reference (uri, dag_id, created_at) values ($2, $1, now())",
            &references,
        )
        .await?;
    }
    Ok(())
}

/// `add_task_asset_references` (`collection.py:1182-1241`): inlets carry no team columns,
/// outlets carry the consumer teams.
async fn add_task_asset_references(
    tx: &mut Transaction<'_, Postgres>,
    collected: &Collected,
    ids: &HashMap<(String, String), i32>,
) -> Result<(), WriteError> {
    if ids.is_empty() {
        return Ok(());
    }
    for (dag_id, references) in &collected.inlets {
        if references.is_empty() {
            sqlx::query("delete from task_inlet_asset_reference where dag_id = $1")
                .bind(dag_id)
                .execute(&mut **tx)
                .await?;
            continue;
        }
        let mut wanted: Vec<(String, i32)> = Vec::new();
        for (task_id, reference) in references {
            let asset = collected
                .asset(&reference.name, &reference.uri)
                .ok_or_else(|| WriteError::MissingAsset(reference.name.clone()))?;
            let key = (
                task_id.clone(),
                ids[&(asset.name.clone(), asset.uri.clone())],
            );
            if !wanted.contains(&key) {
                wanted.push(key);
            }
        }
        let task_ids: Vec<String> = wanted.iter().map(|(task, _)| task.clone()).collect();
        let asset_ids: Vec<i32> = wanted.iter().map(|(_, asset)| *asset).collect();
        sqlx::query(
            r#"
            delete from task_inlet_asset_reference t
             where t.dag_id = $1
               and not exists (
                   select 1 from unnest($2::varchar[], $3::int[]) as w(task_id, asset_id)
                    where w.task_id = t.task_id and w.asset_id = t.asset_id)
            "#,
        )
        .bind(dag_id)
        .bind(&task_ids)
        .bind(&asset_ids)
        .execute(&mut **tx)
        .await?;
        for (task_id, asset_id) in &wanted {
            sqlx::query(
                r#"
                insert into task_inlet_asset_reference
                    (asset_id, dag_id, task_id, created_at, updated_at)
                values ($1, $2, $3, now(), now())
                on conflict (asset_id, dag_id, task_id) do nothing
                "#,
            )
            .bind(asset_id)
            .bind(dag_id)
            .bind(task_id)
            .execute(&mut **tx)
            .await?;
        }
    }
    for (dag_id, references) in &collected.outlets {
        if references.is_empty() {
            sqlx::query("delete from task_outlet_asset_reference where dag_id = $1")
                .bind(dag_id)
                .execute(&mut **tx)
                .await?;
            continue;
        }
        let mut wanted: Vec<(String, i32, Option<Vec<String>>, bool)> = Vec::new();
        for (task_id, reference) in references {
            let asset = collected
                .asset(&reference.name, &reference.uri)
                .ok_or_else(|| WriteError::MissingAsset(reference.name.clone()))?;
            let asset_id = ids[&(asset.name.clone(), asset.uri.clone())];
            let entry = (
                task_id.clone(),
                asset_id,
                reference.access_control.consumer_teams.clone(),
                reference.access_control.allow_global,
            );
            match wanted
                .iter_mut()
                .find(|(task, asset, _, _)| *task == entry.0 && *asset == entry.1)
            {
                Some(existing) => *existing = entry,
                None => wanted.push(entry),
            }
        }
        let task_ids: Vec<String> = wanted.iter().map(|(task, _, _, _)| task.clone()).collect();
        let asset_ids: Vec<i32> = wanted.iter().map(|(_, asset, _, _)| *asset).collect();
        sqlx::query(
            r#"
            delete from task_outlet_asset_reference t
             where t.dag_id = $1
               and not exists (
                   select 1 from unnest($2::varchar[], $3::int[]) as w(task_id, asset_id)
                    where w.task_id = t.task_id and w.asset_id = t.asset_id)
            "#,
        )
        .bind(dag_id)
        .bind(&task_ids)
        .bind(&asset_ids)
        .execute(&mut **tx)
        .await?;
        for (task_id, asset_id, teams, allow_global) in &wanted {
            sqlx::query(
                r#"
                insert into task_outlet_asset_reference
                    (asset_id, dag_id, task_id, allow_consumer_teams, allow_global_consumers,
                     created_at, updated_at)
                values ($1, $2, $3, $4::json, $5, now(), now())
                on conflict (asset_id, dag_id, task_id) do update
                   set allow_consumer_teams = excluded.allow_consumer_teams,
                       allow_global_consumers = excluded.allow_global_consumers,
                       updated_at = now()
                 where task_outlet_asset_reference.allow_consumer_teams::jsonb
                           is distinct from excluded.allow_consumer_teams::jsonb
                    or task_outlet_asset_reference.allow_global_consumers
                           is distinct from excluded.allow_global_consumers
                "#,
            )
            .bind(asset_id)
            .bind(dag_id)
            .bind(task_id)
            .bind(teams.as_ref().map(|teams| json!(teams)))
            .bind(allow_global)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

/// `activate_assets_if_possible` (`collection.py:1048-1073`): best effort, every asset of the
/// batch, conflicts (a name or a URI already active for another asset) are left to the
/// scheduler's orphanage pass.
async fn activate_assets_if_possible(
    tx: &mut Transaction<'_, Postgres>,
    assets: &[AssetDef],
) -> Result<(), WriteError> {
    if assets.is_empty() {
        return Ok(());
    }
    // The reference inserts in document order and the first row wins a name/URI conflict, so
    // keep that order. Two processors can still take the two unique indexes in opposite orders;
    // a transaction-level advisory lock held until commit serializes this insert. It is taken
    // at the same point of every transaction, after the sorted asset/alias writes.
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(ASSET_ACTIVE_LOCK)
        .execute(&mut **tx)
        .await?;
    let names: Vec<&str> = assets.iter().map(|asset| asset.name.as_str()).collect();
    let uris: Vec<&str> = assets.iter().map(|asset| asset.uri.as_str()).collect();
    sqlx::query(
        r#"
        insert into asset_active (name, uri)
        select * from unnest($1::varchar[], $2::varchar[])
        on conflict do nothing
        "#,
    )
    .bind(&names)
    .bind(&uris)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// A watcher row already stored for one asset, with its trigger.
struct StoredWatcher {
    trigger_id: i32,
    name: String,
    classpath: String,
    /// Decrypted trigger kwargs, in their `BaseSerialization` form; `None` when the row cannot
    /// be decrypted (for example after a Fernet key rotation).
    kwargs: Option<Value>,
}

impl StoredWatcher {
    fn identity(&self) -> (String, String) {
        match &self.kwargs {
            Some(kwargs) => (self.classpath.clone(), canonical_json(kwargs)),
            // An identity no declared watcher can have (NUL never appears in canonical JSON),
            // so an unreadable row is removed on the next write instead of staying forever.
            None => (self.classpath.clone(), "\u{0}unreadable".to_string()),
        }
    }
}

/// Canonical JSON text: object keys sorted, so two encodings of the same value compare equal.
fn canonical_json(value: &Value) -> String {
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

/// `[core] fernet_key`, the comma-separated key list `Trigger.encrypt_kwargs` encrypts with.
fn fernet_key() -> Option<String> {
    airflow_config::get("core", "fernet_key").filter(|keys| !keys.trim().is_empty())
}

/// `Trigger.encrypt_kwargs` (`models/trigger.py:162-167`): the kwargs JSON, Fernet-encrypted
/// when a key is configured (the triggerer also reads legacy plaintext rows starting with `{`).
fn encrypt_kwargs(kwargs: &Value, keys: Option<&str>) -> Result<String, WriteError> {
    let plaintext = kwargs.to_string();
    match keys.filter(|keys| !keys.trim().is_empty()) {
        Some(keys) => airflow_fernet::encrypt_new(plaintext.as_bytes(), keys)
            .map_err(|err| WriteError::Encrypt(format!("{err:?}"))),
        None => Ok(plaintext),
    }
}

/// `Trigger._decrypt_kwargs` (`models/trigger.py:170-186`) without the serde stage: the stored
/// text is JSON of `BaseSerialization` values, exactly what the Dag document carries.
fn decrypt_kwargs(stored: &str, keys: Option<&str>) -> Result<Value, String> {
    let plaintext = if stored.starts_with('{') {
        stored.to_string()
    } else {
        let keys = keys
            .filter(|keys| !keys.trim().is_empty())
            .ok_or_else(|| "Fernet key is not configured".to_string())?;
        let bytes = airflow_fernet::decrypt(stored, keys)
            .map_err(|err| format!("Fernet decrypt failed: {err:?}"))?;
        String::from_utf8(bytes).map_err(|_| "decrypted kwargs are not UTF-8".to_string())?
    };
    serde_json::from_str(&plaintext).map_err(|err| format!("trigger kwargs JSON is invalid: {err}"))
}

/// `_find_active_assets` (`collection.py:942-954`): an asset of this file that is active and
/// scheduled by at least one Dag that is neither stale nor paused. Only this file's assets are
/// considered, so a file that redefines an asset without a watcher removes the watcher.
async fn find_active_assets(
    tx: &mut Transaction<'_, Postgres>,
    assets: &[AssetDef],
) -> Result<HashSet<(String, String)>, WriteError> {
    if assets.is_empty() {
        return Ok(HashSet::new());
    }
    let names: Vec<&str> = assets.iter().map(|asset| asset.name.as_str()).collect();
    let uris: Vec<&str> = assets.iter().map(|asset| asset.uri.as_str()).collect();
    let rows = sqlx::query(
        r#"
        select a.name, a.uri
          from asset a
         where (a.name, a.uri) in (select * from unnest($1::varchar[], $2::varchar[]))
           and exists (select 1 from asset_active aa
                        where aa.name = a.name and aa.uri = a.uri)
           and exists (select 1 from dag_schedule_asset_reference r
                         join dag d on d.dag_id = r.dag_id
                        where r.asset_id = a.id and not d.is_stale and not d.is_paused)
        "#,
    )
    .bind(&names)
    .bind(&uris)
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(|row| Ok((row.try_get("name")?, row.try_get("uri")?)))
        .collect()
}

/// `DagBundleModel.get_team_name` for the bundle of this file, when multi-team is on.
async fn bundle_team(
    tx: &mut Transaction<'_, Postgres>,
    bundle_name: &str,
) -> Result<Option<String>, WriteError> {
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    let team: Option<String> = sqlx::query_scalar(
        "select team_name from dag_bundle_team where dag_bundle_name = $1
          order by team_name limit 1",
    )
    .bind(bundle_name)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(team)
}

/// The stored watchers of the given assets, grouped by asset id, in ONE query: a file with many
/// assets costs the same as a file with one. Rows whose kwargs cannot be decrypted are kept with
/// `kwargs: None` so their identity never matches and the next write removes them.
async fn stored_watchers(
    tx: &mut Transaction<'_, Postgres>,
    asset_ids: &[i32],
) -> Result<HashMap<i32, Vec<StoredWatcher>>, WriteError> {
    let mut by_asset: HashMap<i32, Vec<StoredWatcher>> = HashMap::new();
    if asset_ids.is_empty() {
        return Ok(by_asset);
    }
    let rows = sqlx::query(
        "select aw.asset_id, aw.trigger_id, aw.name, t.classpath, t.kwargs
           from asset_watcher aw join trigger t on t.id = aw.trigger_id
          where aw.asset_id = any($1) order by aw.asset_id, aw.trigger_id",
    )
    .bind(asset_ids)
    .fetch_all(&mut **tx)
    .await?;
    let keys = fernet_key();
    for row in rows {
        let asset_id: i32 = row.try_get("asset_id")?;
        let trigger_id: i32 = row.try_get("trigger_id")?;
        let stored: String = row.try_get("kwargs")?;
        let kwargs = match decrypt_kwargs(&stored, keys.as_deref()) {
            Ok(kwargs) => Some(kwargs),
            Err(err) => {
                eprintln!(
                    "airflow-dagrow: asset {asset_id}: cannot read the kwargs of trigger {trigger_id}, its watcher will be removed: {err}"
                );
                None
            }
        };
        by_asset.entry(asset_id).or_default().push(StoredWatcher {
            trigger_id,
            name: row.try_get("name")?,
            classpath: row.try_get("classpath")?,
            kwargs,
        });
    }
    Ok(by_asset)
}

/// The reference's hash-set comparison: one stored row per declared watcher, same names.
fn unchanged(desired: &[WatcherDef], stored: &[StoredWatcher]) -> bool {
    if desired.len() != stored.len() {
        return false;
    }
    desired.iter().all(|watcher| {
        let identity = watcher.identity();
        let mut rows = stored.iter().filter(|row| row.identity() == identity);
        match (rows.next(), rows.next()) {
            (Some(row), None) => row.name == watcher.name,
            _ => false,
        }
    })
}

/// The inputs shared by every asset of one watcher sync.
struct WatcherSync<'a> {
    /// The reference's `triggers` dict by hash: the definition whose queue a new row takes.
    trigger_defs: &'a HashMap<(String, String), WatcherDef>,
    /// Trigger identity -> row created earlier in this sync, the reference's `orm_triggers`:
    /// two assets sharing a trigger share one row.
    prepared: HashMap<(String, String), i32>,
    team: Option<&'a str>,
    keys: Option<&'a str>,
}

/// The add/remove/rename half of `add_asset_trigger_references` for one locked asset.
///
/// An existing row is only found by its exact encrypted text (the reference's lookup):
/// encryption is randomized, so a row written by an earlier sync is never matched and a new one
/// is created, as in 3.4.1.
async fn write_watchers(
    tx: &mut Transaction<'_, Postgres>,
    asset_id: i32,
    desired: &[WatcherDef],
    stored: Vec<StoredWatcher>,
    sync: &mut WatcherSync<'_>,
) -> Result<(), WriteError> {
    let mut by_identity: BTreeMap<(String, String), Vec<(i32, String)>> = BTreeMap::new();
    for row in stored {
        by_identity
            .entry(row.identity())
            .or_default()
            .push((row.trigger_id, row.name));
    }
    let wanted: BTreeMap<(String, String), &WatcherDef> = desired
        .iter()
        .map(|watcher| (watcher.identity(), watcher))
        .collect();

    // Watchers of identities the Dag no longer declares.
    for (identity, rows) in &by_identity {
        if wanted.contains_key(identity) {
            continue;
        }
        let ids: Vec<i32> = rows.iter().map(|(id, _)| *id).collect();
        sqlx::query("delete from asset_watcher where asset_id = $1 and trigger_id = any($2)")
            .bind(asset_id)
            .bind(&ids)
            .execute(&mut **tx)
            .await?;
    }

    for (identity, watcher) in &wanted {
        match by_identity.get(identity) {
            Some(rows) if !rows.is_empty() => {
                // Rename the kept row, drop duplicate rows of the same trigger identity.
                let (keep, rest) = rows.split_first().expect("non-empty");
                if keep.1 != watcher.name {
                    sqlx::query(
                        "update asset_watcher set name = $3 where asset_id = $1 and trigger_id = $2",
                    )
                    .bind(asset_id)
                    .bind(keep.0)
                    .bind(&watcher.name)
                    .execute(&mut **tx)
                    .await?;
                }
                if !rest.is_empty() {
                    let ids: Vec<i32> = rest.iter().map(|(id, _)| *id).collect();
                    sqlx::query(
                        "delete from asset_watcher where asset_id = $1 and trigger_id = any($2)",
                    )
                    .bind(asset_id)
                    .bind(&ids)
                    .execute(&mut **tx)
                    .await?;
                }
            }
            _ => {
                let trigger_id = match sync.prepared.get(identity) {
                    Some(id) => *id,
                    None => {
                        let definition = sync.trigger_defs.get(identity).unwrap_or(watcher);
                        let encrypted = encrypt_kwargs(&definition.kwargs, sync.keys)?;
                        let found: Option<i32> = sqlx::query_scalar(
                            "select id from trigger where classpath = $1 and kwargs = $2
                              order by id limit 1",
                        )
                        .bind(&definition.classpath)
                        .bind(&encrypted)
                        .fetch_optional(&mut **tx)
                        .await?;
                        let id = match found {
                            Some(id) => id,
                            None => sqlx::query_scalar(
                                r#"
                                insert into trigger (classpath, kwargs, created_date, queue, team_name)
                                values ($1, $2, now(), $3, $4)
                                returning id
                                "#,
                            )
                            .bind(&definition.classpath)
                            .bind(&encrypted)
                            .bind(&definition.queue)
                            .bind(sync.team)
                            .fetch_one(&mut **tx)
                            .await?,
                        };
                        sync.prepared.insert(identity.clone(), id);
                        id
                    }
                };
                sqlx::query(
                    r#"
                    insert into asset_watcher (asset_id, trigger_id, name)
                    values ($1, $2, $3)
                    on conflict (asset_id, trigger_id) do update set name = excluded.name
                    "#,
                )
                .bind(asset_id)
                .bind(trigger_id)
                .bind(&watcher.name)
                .execute(&mut **tx)
                .await?;
            }
        }
    }
    Ok(())
}

/// `add_asset_trigger_references` (`collection.py:1243-1375`): create the trigger rows of the
/// watchers of active assets, add/remove/rename their `asset_watcher` rows and drop the watchers
/// of assets no Dag schedules any more.
///
/// The read takes no lock: an unchanged asset is left alone entirely, and the stored watchers of
/// every asset come from one query. Only an asset with a difference (or an orphan) locks its row,
/// all of them in one statement in id order, and compares again under the lock, so two Dag
/// processors serialize on one asset without deadlocking. A lock on an asset is
/// `FOR NO KEY UPDATE`: the `KEY SHARE` lock an `asset_event` insert takes on its asset does not
/// conflict with it, so a task or watcher registering an event never waits for this file.
async fn add_asset_trigger_references(
    tx: &mut Transaction<'_, Postgres>,
    collected: &Collected,
    ids: &HashMap<(String, String), i32>,
    bundle_name: &str,
) -> Result<(), WriteError> {
    let active = find_active_assets(tx, &collected.assets).await?;

    let mut desired_by_asset: Vec<(i32, Vec<WatcherDef>)> = Vec::new();
    // The reference's `triggers` dict by hash: the last declared watcher of an identity wins,
    // which decides the queue (and classpath) of the one row created for it.
    let mut trigger_defs: HashMap<(String, String), WatcherDef> = HashMap::new();
    for asset in &collected.assets {
        let Some(asset_id) = ids.get(&(asset.name.clone(), asset.uri.clone())).copied() else {
            continue;
        };
        let desired = if active.contains(&(asset.name.clone(), asset.uri.clone())) {
            asset.watchers.clone()
        } else {
            Vec::new()
        };
        for watcher in &desired {
            trigger_defs.insert(watcher.identity(), watcher.clone());
        }
        desired_by_asset.push((asset_id, desired));
    }
    desired_by_asset.sort_by_key(|(asset_id, _)| *asset_id);

    let all_ids: Vec<i32> = desired_by_asset.iter().map(|(id, _)| *id).collect();
    let stored_by_asset = stored_watchers(tx, &all_ids).await?;
    let mut to_write: Vec<(i32, Vec<WatcherDef>)> = Vec::new();
    for (asset_id, desired) in desired_by_asset {
        let stored = stored_by_asset
            .get(&asset_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        if !unchanged(&desired, stored) {
            to_write.push((asset_id, desired));
        }
    }

    // `orphan_assets`: an asset no Dag schedules any more keeps its history but loses watchers.
    let collected_ids: HashSet<i32> = collected
        .assets
        .iter()
        .filter_map(|asset| ids.get(&(asset.name.clone(), asset.uri.clone())).copied())
        .collect();
    let orphan_ids: Vec<i32> = sqlx::query_scalar(
        "select a.id from asset a
          where not exists (select 1 from dag_schedule_asset_reference r where r.asset_id = a.id)
            and exists (select 1 from asset_watcher aw where aw.asset_id = a.id)
          order by a.id",
    )
    .fetch_all(&mut **tx)
    .await?;
    let orphans: Vec<i32> = orphan_ids
        .into_iter()
        .filter(|asset_id| !collected_ids.contains(asset_id))
        .collect();

    // Every row this pass may write is locked in one statement, in id order, so two
    // processors take the same locks in the same order.
    let mut lock_ids: Vec<i32> = to_write.iter().map(|(asset_id, _)| *asset_id).collect();
    lock_ids.extend(&orphans);
    lock_ids.sort_unstable();
    lock_ids.dedup();
    if !lock_ids.is_empty() {
        sqlx::query("select id from asset where id = any($1) order by id for no key update")
            .bind(&lock_ids)
            .fetch_all(&mut **tx)
            .await?;
    }

    if !to_write.is_empty() {
        // The team is only read when a trigger row may be written.
        let team = bundle_team(tx, bundle_name).await?;
        let keys = fernet_key();
        let mut sync = WatcherSync {
            trigger_defs: &trigger_defs,
            prepared: HashMap::new(),
            team: team.as_deref(),
            keys: keys.as_deref(),
        };
        let write_ids: Vec<i32> = to_write.iter().map(|(asset_id, _)| *asset_id).collect();
        let mut stored_by_asset = stored_watchers(tx, &write_ids).await?;
        for (asset_id, desired) in to_write {
            let stored = stored_by_asset.remove(&asset_id).unwrap_or_default();
            if unchanged(&desired, &stored) {
                continue;
            }
            write_watchers(tx, asset_id, &desired, stored, &mut sync).await?;
        }
    }

    if !orphans.is_empty() {
        // Checked again under the lock: another file may have scheduled the asset in between,
        // and its fresh watcher must not be deleted.
        let scheduled: HashSet<i32> = sqlx::query_scalar(
            "select distinct asset_id from dag_schedule_asset_reference where asset_id = any($1)",
        )
        .bind(&orphans)
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .collect();
        let gone: Vec<i32> = orphans
            .into_iter()
            .filter(|asset_id| !scheduled.contains(asset_id))
            .collect();
        if !gone.is_empty() {
            sqlx::query("delete from asset_watcher where asset_id = any($1)")
                .bind(&gone)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

/// `update_dag_asset_expression` (`collection.py:849-907`): inject the `asset.id` the
/// projection could not know. Aliases and references keep their shape.
async fn update_dag_asset_expression(
    tx: &mut Transaction<'_, Postgres>,
    dags: &[(&str, &Value)],
    ids: &HashMap<(String, String), i32>,
) -> Result<(), WriteError> {
    for (dag_id, data) in dags {
        let condition = data
            .get("dag")
            .and_then(|dag| dag.get("timetable"))
            .and_then(|timetable| timetable.get("__var"))
            .and_then(|var| var.get("asset_condition"));
        // `upsert_dag` already wrote NULL for a Dag without a condition, in this transaction:
        // writing it again only leaves a dead row version behind.
        let Some(condition) = condition else {
            continue;
        };
        let mut expression = asset_expression(condition).map_err(WriteError::Project)?;
        expand_expression(&mut expression, ids)?;
        // Bound as text: a `serde_json::Value` parameter is declared jsonb by the driver, and
        // jsonb canonicalises the object keys. `::json` keeps the reference's document order.
        let expression = expression.to_string();
        sqlx::query("update dag set asset_expression = $2::json where dag_id = $1")
            .bind(dag_id)
            .bind(&expression)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

/// `expand_asset_expr`: only `asset` leaves get an id, `all`/`any` recurse, everything else is
/// left untouched.
fn expand_expression(
    expression: &mut Value,
    ids: &HashMap<(String, String), i32>,
) -> Result<(), WriteError> {
    let Value::Object(map) = expression else {
        return Ok(());
    };
    if let Some(Value::Object(asset)) = map.get_mut("asset") {
        let name = asset
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let uri = asset
            .get("uri")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let id = ids
            .get(&(name.clone(), uri))
            .ok_or(WriteError::MissingAsset(name))?;
        asset.insert("id".to_string(), json!(id));
    } else if let Some(Value::Array(objects)) = map.get_mut("all") {
        for object in objects {
            expand_expression(object, ids)?;
        }
    } else if let Some(Value::Array(objects)) = map.get_mut("any") {
        for object in objects {
            expand_expression(object, ids)?;
        }
    }
    Ok(())
}

/// `AssetModelOperation` as the manager runs it, in the reference order
/// (`serialization/definitions/dag.py:259-267`): assets, aliases, references, activation, then
/// watcher trigger references. The expression update is [`update_expressions`], after them in
/// 3.4.1.
///
/// Two Dag processors may parse files at the same time, and the rows are written in document
/// order by the reference: `asset`, `asset_alias` and `asset_active` are therefore written sorted
/// by their unique key so two processors that see the same assets in another order take the same
/// row locks in the same order. The collected definitions keep the reference's first-position,
/// last-value rule.
pub async fn sync(
    tx: &mut Transaction<'_, Postgres>,
    collected: &Collected,
    bundle_name: &str,
) -> Result<AssetIds, WriteError> {
    let assets = sync_assets(tx, &collected.assets).await?;
    let aliases = sync_asset_aliases(tx, &collected.asset_aliases).await?;
    add_dag_asset_references(tx, collected, &assets).await?;
    add_dag_asset_alias_references(tx, collected, &aliases).await?;
    add_dag_asset_name_uri(tx, collected).await?;
    add_task_asset_references(tx, collected, &assets).await?;
    activate_assets_if_possible(tx, &collected.assets).await?;
    add_asset_trigger_references(tx, collected, &assets, bundle_name).await?;
    Ok(AssetIds { assets })
}

/// `update_dag_asset_expression` for every Dag of the batch.
pub async fn update_expressions(
    tx: &mut Transaction<'_, Postgres>,
    dags: &[(&str, &Value)],
    ids: &AssetIds,
) -> Result<(), WriteError> {
    update_dag_asset_expression(tx, dags, &ids.assets).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dag(tasks: Value, timetable: Value) -> Value {
        json!({"__version__": 3, "dag": {"dag_id": "d", "tasks": tasks, "timetable": timetable}})
    }

    #[test]
    fn condition_walks_assets_aliases_and_refs() {
        let data = dag(
            json!([]),
            json!({"__type": "airflow.timetables.simple.AssetTriggeredTimetable", "__var": {
                "asset_condition": {"__type": "asset_any", "objects": [
                    {"__type": "asset", "name": "a", "uri": "s3://a", "group": "asset", "extra": {"x": 1}},
                    {"__type": "asset_alias", "name": "alias", "group": "asset"},
                    {"__type": "asset_ref", "name": "by-name"},
                    {"__type": "asset_ref", "uri": "s3://by-uri"},
                ]}
            }}),
        );
        let collected = collect(&[("d", &data)]).unwrap();
        assert_eq!(collected.assets.len(), 1);
        assert_eq!(collected.assets[0].name, "a");
        assert_eq!(collected.asset_aliases[0].name, "alias");
        assert_eq!(
            collected.schedule_names,
            BTreeSet::from([("d".to_string(), "by-name".to_string())])
        );
        assert_eq!(
            collected.schedule_uris,
            BTreeSet::from([("d".to_string(), "s3://by-uri".to_string())])
        );
    }

    #[test]
    fn task_ports_carry_var_bodies_and_mapped_partial_kwargs() {
        let data = dag(
            json!([
                {"__type": "operator", "__var": {
                    "task_id": "t1",
                    "outlets": [
                        {"__type": "asset", "__var": {"name": "out", "uri": "s3://out",
                         "group": "asset", "extra": {},
                         "access_control": {"producer_teams": ["p"], "consumer_teams": [],
                                            "allow_global": false}}}
                    ],
                }},
                {"__type": "operator", "__var": {
                    "task_id": "t2", "_is_mapped": true,
                    "partial_kwargs": {"inlets": [
                        {"__type": "asset", "__var": {"name": "in", "uri": "s3://in",
                         "group": "asset", "extra": {}}}
                    ]},
                }},
            ]),
            json!({"__type": "airflow.timetables.simple.NullTimetable", "__var": {}}),
        );
        let collected = collect(&[("d", &data)]).unwrap();
        let outlet = &collected.outlets[0].1[0];
        assert_eq!(outlet.1.name, "out");
        assert_eq!(outlet.1.access_control.producer_teams, vec!["p"]);
        assert_eq!(outlet.1.access_control.consumer_teams, Some(vec![]));
        assert!(!outlet.1.access_control.allow_global);
        let inlet = &collected.inlets[0].1[0];
        assert_eq!(inlet.1.name, "in");
        assert_eq!(inlet.1.access_control.consumer_teams, None);
        assert!(inlet.1.access_control.allow_global);
    }

    #[test]
    fn duplicate_asset_keeps_first_position_and_last_value() {
        let data = dag(
            json!([]),
            json!({"__type": "airflow.timetables.simple.AssetTriggeredTimetable", "__var": {
                "asset_condition": {"__type": "asset_all", "objects": [
                    {"__type": "asset", "name": "a", "uri": "u", "group": "first", "extra": {}},
                    {"__type": "asset", "name": "b", "uri": "v", "group": "asset", "extra": {}},
                    {"__type": "asset", "name": "a", "uri": "u", "group": "last", "extra": {}},
                ]}
            }}),
        );
        let collected = collect(&[("d", &data)]).unwrap();
        assert_eq!(collected.assets.len(), 2);
        assert_eq!(collected.assets[0].name, "a");
        assert_eq!(collected.assets[0].group, "last");
        assert_eq!(collected.assets[1].name, "b");
    }

    #[test]
    fn expand_expression_injects_ids_into_asset_leaves_only() {
        let ids = HashMap::from([(("a".to_string(), "s3://a".to_string()), 7)]);
        let mut expression = json!({"any": [
            {"asset": {"name": "a", "uri": "s3://a", "group": "asset"}},
            {"alias": {"name": "x", "group": "asset"}},
            {"asset_ref": {"name": "n"}},
        ]});
        expand_expression(&mut expression, &ids).unwrap();
        assert_eq!(
            expression,
            json!({"any": [
                {"asset": {"name": "a", "uri": "s3://a", "group": "asset", "id": 7}},
                {"alias": {"name": "x", "group": "asset"}},
                {"asset_ref": {"name": "n"}},
            ]})
        );
    }

    #[test]
    fn ports_that_are_not_assets_or_aliases_are_ignored() {
        let data = dag(
            json!([{"__type": "operator", "__var": {
                "task_id": "t",
                "inlets": ["plain_text", 5, {"__type": "dict", "__var": {}},
                           {"__type": "tuple", "__var": ["a", "b"]}],
                "outlets": [{"__type": "asset_any", "objects": [
                    {"__type": "asset", "__var": {"name": "a", "uri": "u",
                     "group": "asset", "extra": {}}}
                ]}],
            }}]),
            json!({"__type": "airflow.timetables.simple.NullTimetable", "__var": {}}),
        );
        let collected = collect(&[("d", &data)]).unwrap();
        assert!(collected.inlets[0].1.is_empty());
        assert!(collected.outlets[0].1.is_empty());
        assert!(collected.assets.is_empty());
    }

    fn watcher(name: &str, classpath: &str, kwargs: Value) -> Value {
        json!({"name": name, "trigger": {"classpath": classpath, "kwargs": kwargs}})
    }

    #[test]
    fn watchers_are_deduplicated_by_trigger_identity_with_the_last_name() {
        let data = dag(
            json!([]),
            json!({"__type": "airflow.timetables.simple.AssetTriggeredTimetable", "__var": {
                "asset_condition": {"__type": "asset", "name": "a", "uri": "s3://a",
                    "group": "asset", "extra": {}, "watchers": [
                        watcher("first", "t.T", json!({"path": "/tmp/x"})),
                        {"name": "no-classpath", "trigger": {"kwargs": {}}},
                        {"name": "second", "trigger": {
                            "classpath": "t.T", "kwargs": {"path": "/tmp/x"}, "queue": "q"}},
                        {"trigger": {"classpath": "t.T", "kwargs": {}}},
                    ]}
            }}),
        );
        let collected = collect(&[("d", &data)]).unwrap();
        // Same classpath+kwargs: one watcher, the last name wins (the reference hash dict).
        assert_eq!(collected.assets[0].watchers.len(), 1);
        assert_eq!(collected.assets[0].watchers[0].name, "second");
        assert_eq!(collected.assets[0].watchers[0].queue.as_deref(), Some("q"));
    }

    #[test]
    fn watcher_identity_ignores_key_order_and_queue() {
        let first = WatcherDef {
            name: "w".to_string(),
            classpath: "t.T".to_string(),
            kwargs: json!({"a": 1, "b": [2]}),
            queue: None,
        };
        let second = WatcherDef {
            name: "other".to_string(),
            classpath: "t.T".to_string(),
            kwargs: json!({"b": [2], "a": 1}),
            queue: Some("q".to_string()),
        };
        assert_eq!(first.identity(), second.identity());
        assert_eq!(canonical_json(&json!({"b": 1, "a": 2})), r#"{"a":2,"b":1}"#);
    }

    #[test]
    fn unknown_asset_leaf_is_an_error() {
        let data = dag(
            json!([]),
            json!({"__type": "airflow.timetables.simple.AssetTriggeredTimetable", "__var": {
                "asset_condition": {"__type": "asset_mystery", "name": "a"}
            }}),
        );
        assert!(collect(&[("d", &data)]).is_err());
    }
}
