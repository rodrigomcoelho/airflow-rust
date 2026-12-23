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
//! Not ported here, by decision: watcher trigger rows (`add_asset_trigger_references`,
//! TR-01) are skipped and a Dag that declares an `AssetWatcher` is logged once; asset listener
//! hooks (`AssetManager.notify_asset_created`/`notify_asset_changed`) are user plugin code that
//! this stack cannot run, the same documented boundary as the import-error listeners in
//! `docs/FUNCTIONAL_GAPS.md` DP-07. `asset_active` orphanage (`_update_asset_orphanage`) runs in
//! the scheduler, not the Dag processor.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde_json::{Map, Value, json};
use sqlx::{Postgres, Transaction};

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

/// One `asset` leaf (`SerializedAsset`).
#[derive(Debug, Clone, PartialEq)]
pub struct AssetDef {
    pub name: String,
    pub uri: String,
    pub group: String,
    pub extra: Value,
    pub access_control: AccessControl,
    /// `AssetWatcher`s the Dag declared on this asset; their triggers are not created (TR-01).
    pub watchers: usize,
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
    watcher_dags: HashSet<String>,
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

fn asset_def(value: &Value) -> Result<AssetDef, ProjectError> {
    let map = body(value)?;
    Ok(AssetDef {
        name: text(map, "name")?,
        uri: text(map, "uri")?,
        group: text(map, "group")?,
        extra: map.get("extra").cloned().unwrap_or_else(|| json!({})),
        access_control: access_control(map),
        watchers: map
            .get("watchers")
            .and_then(Value::as_array)
            .map_or(0, Vec::len),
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
    assets: &mut Vec<AssetDef>,
    aliases: &mut Vec<AliasDef>,
    names: &mut BTreeSet<String>,
    uris: &mut BTreeSet<String>,
) -> Result<(), ProjectError> {
    match kind(value)? {
        "asset" => assets.push(asset_def(value)?),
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
                walk_condition(object, assets, aliases, names, uris)?;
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
        if schedule_assets.iter().any(|asset| asset.watchers > 0)
            && collected.watcher_dags.insert(dag_id.to_string())
        {
            println!(
                "airflow-dagproc: asset watcher triggers are not supported; dag {dag_id} declares AssetWatcher and no watcher trigger is created"
            );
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
                            let asset = asset_def(port)?;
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
        let expression = match condition {
            Some(condition) => {
                let mut expression = asset_expression(condition).map_err(WriteError::Project)?;
                expand_expression(&mut expression, ids)?;
                Some(expression)
            }
            None => None,
        };
        // Bound as text: a `serde_json::Value` parameter is declared jsonb by the driver, and
        // jsonb canonicalises the object keys. `::json` keeps the reference's document order.
        let expression = expression.map(|value| value.to_string());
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
/// (`serialization/definitions/dag.py:259-267`): assets, aliases, references, activation. The
/// expression update is [`update_expressions`], after the trigger references in 3.4.1.
///
/// Two Dag processors may parse files at the same time, and the rows are written in document
/// order by the reference: `asset`, `asset_alias` and `asset_active` are therefore written sorted
/// by their unique key so two processors that see the same assets in another order take the same
/// row locks in the same order. The collected definitions keep the reference's first-position,
/// last-value rule.
pub async fn sync(
    tx: &mut Transaction<'_, Postgres>,
    collected: &Collected,
) -> Result<AssetIds, WriteError> {
    let assets = sync_assets(tx, &collected.assets).await?;
    let aliases = sync_asset_aliases(tx, &collected.asset_aliases).await?;
    add_dag_asset_references(tx, collected, &assets).await?;
    add_dag_asset_alias_references(tx, collected, &aliases).await?;
    add_dag_asset_name_uri(tx, collected).await?;
    add_task_asset_references(tx, collected, &assets).await?;
    activate_assets_if_possible(tx, &collected.assets).await?;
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
