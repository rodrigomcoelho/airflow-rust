//! The `TaskCoordinateResolver` subset the public task instance scope needs.
//!
//! Source: `models/task_coordinates.py:324-387,526-550,733-805` and
//! `services/public/task_coordinates.py:147-205`. A request loads the pinned Dag and the
//! `task_instance`/`dynamic_region` rows into a [`Snapshot`]; resolution is then pure.

use std::collections::{HashMap, HashSet};

use serde::Serialize;
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::task_scope::{Error, SENTINEL, Scope};

/// The stored region coordinate a public scope resolves to (`TaskScope.region_id/region_index`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedScope {
    pub region_id: Uuid,
    pub region_index: i32,
}

/// `LoopIterationResponse` (`datamodels/task_instances.py:53-57`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LoopIteration {
    pub loop_id: String,
    pub iteration: i32,
}

#[derive(Debug, Clone)]
struct Dag {
    id: String,
    dag: Value,
}

impl Dag {
    fn parse(data: &Value) -> Option<Self> {
        let dag = data.get("dag")?;
        Some(Dag {
            id: dag.get("dag_id")?.as_str()?.into(),
            dag: dag.clone(),
        })
    }

    /// `(SerializedDAG.get_needs_expansion(), enclosing_loop.group_id)`.
    fn classification(&self, task_id: &str) -> Option<(bool, Option<String>)> {
        let var = self.dag.get("tasks")?.as_array()?.iter().find_map(|task| {
            let var = task.get("__var")?;
            (var.get("task_id")?.as_str() == Some(task_id)).then_some(var)
        })?;
        let flag = |key: &str| var.get(key).and_then(Value::as_bool) == Some(true);
        Some((
            flag("_is_mapped") || flag("_needs_expansion"),
            enclosing_loop(&self.dag, task_id),
        ))
    }
}

struct Group {
    id: Option<String>,
    raw: bool,
    prefix: bool,
}

fn child_group(group: &Value, parent: Option<&Group>) -> Group {
    let raw = group.get("_group_id").and_then(Value::as_str);
    let id = raw.map(|raw| match parent {
        Some(p) if p.raw && p.prefix => {
            p.id.as_deref()
                .map_or_else(|| raw.into(), |id| format!("{id}.{raw}"))
        }
        _ => raw.into(),
    });
    Group {
        id,
        raw: raw.is_some(),
        prefix: group
            .get("prefix_group_id")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    }
}

fn find_loop(
    group: &Value,
    parent: Option<&Group>,
    found: Option<&str>,
    task_id: &str,
) -> Option<String> {
    let context = child_group(group, parent);
    let loop_id = if group.get("loop").is_some_and(|v| !v.is_null()) {
        context.id.as_deref()
    } else {
        found
    };
    for child in group.get("children")?.as_object()?.values() {
        let (kind, value) = (child.get(0)?.as_str()?, child.get(1)?);
        if kind == "operator" && value.as_str() == Some(task_id) {
            return loop_id.map(String::from);
        }
        if kind == "taskgroup"
            && let Some(id) = find_loop(value, Some(&context), loop_id, task_id)
        {
            return Some(id);
        }
    }
    None
}

fn enclosing_loop(dag: &Value, task_id: &str) -> Option<String> {
    find_loop(dag.get("task_group")?, None, None, task_id)
}

/// Whether a serialized Dag holds the task inside a loop group (`enclosing_loop`).
pub(crate) fn in_loop(data: &Value, task_id: &str) -> bool {
    data.get("dag")
        .is_some_and(|dag| enclosing_loop(dag, task_id).is_some())
}

type TaskRow = (Option<Uuid>, Uuid, i32);
type Region = (String, Option<Uuid>);
type Class = (bool, Option<String>);

struct Snapshot {
    dag_id: String,
    run_id: String,
    task_id: String,
    created: Option<Uuid>,
    rows: Vec<TaskRow>,
    regions: HashMap<Uuid, Region>,
    dags: HashMap<Uuid, Option<Dag>>,
}

enum Fail {
    NotFound,
    Value(String),
    Ambiguous(String),
}

impl From<Fail> for Error {
    fn from(error: Fail) -> Self {
        let (status, message) = match error {
            Fail::Ambiguous(message) => (409, message),
            Fail::Value(message) => (400, message),
            Fail::NotFound => (404, "Task not found".into()),
        };
        Error::detail(status, &message)
    }
}

impl Snapshot {
    fn pinned_missing(&self) -> Fail {
        Fail::Value(format!(
            "Pinned Dag for {}/{} not found",
            self.dag_id, self.run_id
        ))
    }

    /// `_producer_task`: live row versions (or the run's created version) classified by
    /// `(get_needs_expansion(), enclosing_loop.group_id)`.
    fn producer_task(&self, region_id: Option<Uuid>) -> Result<Class, Fail> {
        let selected: Vec<Option<Uuid>> = self
            .rows
            .iter()
            .filter(|r| region_id.is_none_or(|id| r.1 == id))
            .map(|r| r.0)
            .collect();
        let mut versions: HashSet<Uuid> = selected.iter().flatten().copied().collect();
        if selected.is_empty() || selected.iter().any(Option::is_none) {
            versions.insert(self.created.ok_or_else(|| self.pinned_missing())?);
        }
        let mut first: Option<Class> = None;
        for version in versions {
            let info = match self.dags.get(&version) {
                Some(Some(dag)) if dag.id == self.dag_id => {
                    dag.classification(&self.task_id).ok_or(Fail::NotFound)?
                }
                _ => return Err(self.pinned_missing()),
            };
            if first.as_ref().is_some_and(|f| *f != info) {
                return Err(Fail::Ambiguous("Producer definitions differ between the live task instances of the requested task".into()));
            }
            first.get_or_insert(info);
        }
        first.ok_or(Fail::NotFound)
    }

    fn loop_pass_unselected(&self, region_id: Option<Uuid>) -> Result<bool, Fail> {
        match self.producer_task(region_id) {
            Ok((mapped, loop_id)) => Ok(loop_id.is_some() && (region_id.is_none() || !mapped)),
            Err(Fail::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn removed_producers(&self, region_id: Option<Uuid>, map_indexes: Option<i32>) -> Vec<TaskRow> {
        let mut rows: Vec<TaskRow> = self
            .rows
            .iter()
            .filter(|r| {
                self.regions
                    .get(&r.1)
                    .is_some_and(|region| region.0 == self.task_id)
                    && region_id.is_none_or(|id| r.1 == id)
                    && map_indexes.is_none_or(|i| r.2 == i)
            })
            .copied()
            .collect();
        rows.sort_by_key(|row| row.2);
        rows
    }

    /// `TaskCoordinateResolver.resolve` for the public `resolve_task_scope` call shape.
    fn resolve_tasks(
        &self,
        region_id: Option<Uuid>,
        map_indexes: Option<i32>,
    ) -> Result<Vec<TaskRow>, Fail> {
        let (is_mapped, loop_id) = match self.producer_task(region_id) {
            Ok(task) => task,
            Err(Fail::NotFound) => return Ok(self.removed_producers(region_id, map_indexes)),
            Err(error) => return Err(error),
        };
        if region_id.is_none() && loop_id.is_some() {
            return Err(Fail::Value(
                "A loop producer requires an explicit scope or a consumer inside the loop".into(),
            ));
        }
        let mut candidates: Vec<TaskRow> = self
            .rows
            .iter()
            .filter(|row| {
                if region_id.is_some_and(|id| row.1 != id) {
                    return false;
                }
                if region_id.is_none() {
                    let top = row.1 == SENTINEL
                        || self.regions.get(&row.1).is_some_and(|r| r.1.is_none());
                    if is_mapped && !top {
                        return false;
                    }
                    if !is_mapped && (row.1 != SENTINEL || row.2 != -1) {
                        return false;
                    }
                }
                match map_indexes {
                    None => true,
                    Some(index) if is_mapped => row.2 == index,
                    Some(index) => index == -1,
                }
            })
            .copied()
            .collect();
        let mut seen = HashSet::new();
        for row in &candidates {
            let public = if is_mapped { row.2 } else { -1 };
            if !seen.insert(public) {
                return Err(Fail::Ambiguous(format!(
                    "Multiple live producers for {}/{}/{} index {public}",
                    self.dag_id, self.run_id, self.task_id
                )));
            }
        }
        candidates.sort_by_key(|row| if is_mapped { row.2 } else { -1 });
        Ok(candidates)
    }
}

#[rustfmt::skip]
fn direct_scope(scope: &Scope) -> Option<Result<ResolvedScope, Error>> {
    if scope.region_index.is_some() && scope.region_id.is_none() {
        return Some(Err(Error::detail(400, "region_index requires region_id")));
    }
    if let (Some(region_id), Some(region_index)) = (scope.region_id, scope.region_index) {
        if scope.map_index != -1 && scope.map_index != region_index {
            return Some(Err(Error::detail(400, "map_index conflicts with region_index")));
        }
        return Some(Ok(ResolvedScope { region_id, region_index }));
    }
    (scope.region_id == Some(SENTINEL))
        .then_some(Ok(ResolvedScope { region_id: SENTINEL, region_index: scope.map_index }))
}

#[rustfmt::skip]
fn resolve_with_snapshot(snapshot: &Snapshot, scope: Scope) -> Result<ResolvedScope, Error> {
    if let Some(direct) = direct_scope(&scope) { return direct; }
    if !snapshot.rows.iter().any(|row| row.1 != SENTINEL) {
        return Ok(ResolvedScope { region_id: scope.region_id.unwrap_or(SENTINEL), region_index: scope.map_index });
    }
    let select = || Error::detail(400, "Select a region and index for this task instance");
    if snapshot.loop_pass_unselected(scope.region_id).map_err(Error::from)? { return Err(select()); }
    let tasks = snapshot.resolve_tasks(scope.region_id, Some(scope.map_index)).map_err(Error::from)?;
    if tasks.is_empty() { return Err(Error::detail(404, "Task instance not found for selected coordinates")); }
    if tasks.len() != 1 || tasks.iter().map(|row| row.1).collect::<HashSet<_>>().len() != 1 { return Err(select()); }
    Ok(ResolvedScope { region_id: tasks[0].1, region_index: tasks[0].2 })
}

#[rustfmt::skip]
fn uuid_of(text: &str) -> Uuid { Uuid::parse_str(text).unwrap_or(SENTINEL) }

#[rustfmt::skip]
fn opt_uuid(text: Option<String>) -> Option<Uuid> { text.and_then(|value| Uuid::parse_str(&value).ok()) }

#[rustfmt::skip]
async fn load_snapshot(pool: &PgPool, dag_id: &str, run_id: &str, task_id: &str) -> Result<Snapshot, sqlx::Error> {
    let items = sqlx::query("select dag_version_id::text as dag_version_id, region_id::text as region_id, region_index from task_instance where dag_id = $1 and run_id = $2 and task_id = $3 and working_set")
        .bind(dag_id).bind(run_id).bind(task_id).fetch_all(pool).await?;
    let rows = items.iter().map(|row| Ok((
        opt_uuid(row.try_get("dag_version_id")?),
        uuid_of(&row.try_get::<String, _>("region_id")?),
        row.try_get("region_index")?,
    ))).collect::<Result<Vec<TaskRow>, sqlx::Error>>()?;
    let created_row = sqlx::query("select created_dag_version_id::text as id from dag_run where dag_id = $1 and run_id = $2")
        .bind(dag_id).bind(run_id).fetch_optional(pool).await?;
    let created = match created_row { Some(row) => opt_uuid(row.try_get::<Option<String>, _>("id")?), None => None };
    let region_rows = sqlx::query("select id::text as id, node_id, parent_region_id::text as parent_region_id from dynamic_region where dag_id = $1 and run_id = $2")
        .bind(dag_id).bind(run_id).fetch_all(pool).await?;
    let mut regions = HashMap::new();
    for row in &region_rows {
        regions.insert(
            uuid_of(&row.try_get::<String, _>("id")?),
            (row.try_get("node_id")?, opt_uuid(row.try_get("parent_region_id")?)),
        );
    }
    let versions: Vec<String> = rows.iter().filter_map(|row| row.0).chain(created)
        .map(|v| v.to_string()).collect::<HashSet<_>>().into_iter().collect();
    let dags = load_dags(pool, &versions).await?;
    Ok(Snapshot { dag_id: dag_id.into(), run_id: run_id.into(), task_id: task_id.into(), created, rows, regions, dags })
}

#[rustfmt::skip]
async fn load_dags(pool: &PgPool, versions: &[String]) -> Result<HashMap<Uuid, Option<Dag>>, sqlx::Error> {
    let mut dags = HashMap::new();
    if versions.is_empty() { return Ok(dags); }
    let dag_rows = sqlx::query("select dag_version_id::text as id, data, data_compressed from serialized_dag where dag_version_id = any($1::uuid[])")
        .bind(versions).fetch_all(pool).await?;
    for row in &dag_rows {
        if let Ok(id) = Uuid::parse_str(&row.try_get::<String, _>("id")?) {
            dags.insert(id, Dag::parse(&airflow_db::serialized_row_data(&row)?.unwrap_or_default()));
        }
    }
    Ok(dags)
}

/// `resolve_task_scope` (`services/public/task_coordinates.py:147-205`).
#[rustfmt::skip]
pub async fn resolve_scope(dag_id: &str, run_id: &str, task_id: &str, scope: Scope) -> Result<ResolvedScope, Error> {
    if let Some(direct) = direct_scope(&scope) { return direct; }
    let pool = crate::task_state_store::db().await.map_err(|error| Error::detail(500, &error))?;
    let snapshot = load_snapshot(pool, dag_id, run_id, task_id).await
        .map_err(|error| Error::detail(500, &error.to_string()))?;
    resolve_with_snapshot(&snapshot, scope)
}

/// One stored task row for loop metadata (`get_loop_iteration`).
#[derive(Debug, Clone)]
pub struct LoopRow {
    pub dag_id: String,
    pub run_id: String,
    pub task_id: String,
    pub dag_version_id: Option<Uuid>,
    pub region_id: Uuid,
    pub region_index: i32,
}

impl LoopRow {
    #[rustfmt::skip]
    pub fn new(dag_id: &str, run_id: &str, task_id: &str, dag_version_id: Option<Uuid>, region_id: Option<&str>, region_index: Option<i32>) -> Self {
        LoopRow {
            dag_id: dag_id.to_string(),
            run_id: run_id.to_string(),
            task_id: task_id.to_string(),
            dag_version_id,
            region_id: region_id.and_then(|id| Uuid::parse_str(id).ok()).unwrap_or(SENTINEL),
            region_index: region_index.unwrap_or(-1),
        }
    }
}

type LoopRegion = (String, Option<Uuid>, Option<i32>);

#[rustfmt::skip]
fn loop_position(regions: &HashMap<Uuid, LoopRegion>, mut id: Uuid, mut index: i32, loop_id: &str) -> Option<i32> {
    let mut seen = HashSet::new();
    while id != SENTINEL {
        if !seen.insert(id) { return None; }
        let region = regions.get(&id)?;
        if region.0 == loop_id { return Some(index); }
        match (region.1, region.2) {
            (Some(parent), Some(parent_index)) => (id, index) = (parent, parent_index),
            _ => break,
        }
    }
    None
}

#[rustfmt::skip]
fn compute_loop_iterations(rows: &[LoopRow], classes: &[Option<Class>], regions_by_run: &HashMap<(String, String), HashMap<Uuid, LoopRegion>>) -> Vec<Option<LoopIteration>> {
    rows.iter().zip(classes).map(|(row, class)| {
        if row.region_id == SENTINEL { return None; }
        let loop_id = class.as_ref()?.1.as_ref()?;
        let regions = regions_by_run.get(&(row.dag_id.clone(), row.run_id.clone()))?;
        let iteration = loop_position(regions, row.region_id, row.region_index, loop_id)?;
        Some(LoopIteration { loop_id: loop_id.clone(), iteration })
    }).collect()
}

#[rustfmt::skip]
async fn load_ancestry(pool: &PgPool, pending: &HashMap<Uuid, (String, String)>) -> Result<HashMap<(String, String), HashMap<Uuid, LoopRegion>>, sqlx::Error> {
    let mut out: HashMap<(String, String), HashMap<Uuid, LoopRegion>> = HashMap::new();
    let mut remaining = pending.clone();
    let mut queried = HashSet::new();
    while !remaining.is_empty() {
        let ids: Vec<String> = remaining.keys().map(Uuid::to_string).collect();
        queried.extend(remaining.keys().copied());
        let rows = sqlx::query("select id::text as id, dag_id, run_id, node_id, parent_region_id::text as parent_region_id, parent_region_index from dynamic_region where id = any($1::uuid[])")
            .bind(&ids).fetch_all(pool).await?;
        let mut next = HashMap::new();
        for row in &rows {
            let id = uuid_of(&row.try_get::<String, _>("id")?);
            let Some((expected_dag, expected_run)) = remaining.get(&id) else { continue; };
            let dag_id: String = row.try_get("dag_id")?;
            let run_id: String = row.try_get("run_id")?;
            if &dag_id != expected_dag || &run_id != expected_run { continue; }
            let parent = opt_uuid(row.try_get("parent_region_id")?);
            let key = (dag_id, run_id);
            out.entry(key.clone()).or_default().insert(
                id,
                (row.try_get("node_id")?, parent, row.try_get("parent_region_index")?),
            );
            if let Some(parent) = parent && !queried.contains(&parent) {
                queried.insert(parent);
                next.insert(parent, key);
            }
        }
        remaining = next;
    }
    Ok(out)
}

/// `TaskCoordinateResolver.get_loop_iteration` for a batch of rows.
/// shortcut: corrupted ancestry returns `None` instead of the reference's error; upgrade when such rows reach the API.
#[rustfmt::skip]
pub async fn resolve_loop_iterations(pool: &PgPool, rows: &[LoopRow]) -> Result<Vec<Option<LoopIteration>>, sqlx::Error> {
    if rows.is_empty() { return Ok(Vec::new()); }
    let versions: Vec<String> = rows.iter().filter(|r| r.region_id != SENTINEL).filter_map(|r| r.dag_version_id).map(|v| v.to_string())
        .collect::<HashSet<_>>().into_iter().collect();
    let dags = load_dags(pool, &versions).await?;
    let legacy_keys: Vec<(String, String, String)> = rows.iter()
        .filter(|r| r.dag_version_id.is_none() && r.region_id != SENTINEL)
        .map(|r| (r.dag_id.clone(), r.run_id.clone(), r.task_id.clone()))
        .collect::<HashSet<_>>().into_iter().collect();
    let mut legacy = HashMap::new();
    for (dag_id, run_id, task_id) in legacy_keys {
        let snapshot = load_snapshot(pool, &dag_id, &run_id, &task_id).await?;
        legacy.insert((dag_id, run_id, task_id), snapshot.producer_task(None).ok());
    }
    let classes: Vec<Option<Class>> = rows.iter().map(|row| match row.dag_version_id {
        Some(version) => dags.get(&version).and_then(Option::as_ref)
            .filter(|dag| dag.id == row.dag_id).and_then(|dag| dag.classification(&row.task_id)),
        None => legacy.get(&(row.dag_id.clone(), row.run_id.clone(), row.task_id.clone())).cloned().flatten(),
    }).collect();
    let mut pending: HashMap<Uuid, (String, String)> = HashMap::new();
    for (row, class) in rows.iter().zip(&classes) {
        if row.region_id != SENTINEL && class.as_ref().is_some_and(|c| c.1.is_some()) {
            pending.insert(row.region_id, (row.dag_id.clone(), row.run_id.clone()));
        }
    }
    let regions_by_run = load_ancestry(pool, &pending).await?;
    Ok(compute_loop_iterations(rows, &classes, &regions_by_run))
}

/// `(node_id, parent_region_id, parent_region_index, forked_from_region_id)` of one region.
type AddressRegion = (String, Option<Uuid>, Option<i32>, Option<Uuid>);

/// The group ids of every loop task group (`SerializedLoopTaskGroup`), prefixed like
/// `get_task_group_dict`.
fn loop_groups(group: &Value, parent: Option<&Group>, out: &mut HashMap<String, &'static str>) {
    let context = child_group(group, parent);
    if group.get("loop").is_some_and(|value| !value.is_null())
        && let Some(id) = &context.id
    {
        out.insert(id.clone(), "loop");
    }
    let Some(children) = group.get("children").and_then(Value::as_object) else {
        return;
    };
    for child in children.values() {
        if child.get(0).and_then(Value::as_str) == Some("taskgroup")
            && let Some(value) = child.get(1)
        {
            loop_groups(value, Some(&context), out);
        }
    }
}

/// `_load_node_kinds` for one pinned Dag: loop groups, then mapped tasks (which win a clash).
fn node_kinds(dag: &Value) -> HashMap<String, &'static str> {
    let mut kinds = HashMap::new();
    if let Some(group) = dag.get("task_group") {
        loop_groups(group, None, &mut kinds);
    }
    for task in dag
        .get("tasks")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(var) = task.get("__var") else {
            continue;
        };
        let flag = |key: &str| var.get(key).and_then(Value::as_bool) == Some(true);
        if let Some(task_id) = var.get("task_id").and_then(Value::as_str)
            && (flag("_is_mapped") || flag("_needs_expansion"))
        {
            kinds.insert(task_id.to_string(), "map");
        }
    }
    kinds
}

/// `get_trajectory` (`models/dynamic_region.py:573-587`): 1 for the original, n + 1 for its n-th fork.
fn trajectory(regions: &HashMap<Uuid, AddressRegion>, mut id: Uuid) -> Result<usize, String> {
    let mut trajectory = 1;
    let mut lineage = HashSet::new();
    while let Some(forked) = regions
        .get(&id)
        .ok_or_else(|| format!("region {id} not found"))?
        .3
    {
        if !lineage.insert(id) {
            return Err("Cyclic region lineage".into());
        }
        id = forked;
        trajectory += 1;
    }
    Ok(trajectory)
}

/// `region_log_position` (`utils/log/task_log_address.py`): the loop nesting and fork position of
/// one coordinate, empty outside any loop.
fn region_log_position(
    regions: &HashMap<Uuid, AddressRegion>,
    mut id: Uuid,
    mut index: i32,
    kinds: &HashMap<String, &'static str>,
    task_id: &str,
) -> Result<String, String> {
    let mut frames = Vec::new();
    let mut inside_loop = false;
    while id != SENTINEL {
        let region = regions
            .get(&id)
            .ok_or_else(|| format!("region {id} not found"))?;
        let kind = kinds
            .get(&region.0)
            .copied()
            .unwrap_or(if region.0 == task_id { "map" } else { "loop" });
        let trajectory = trajectory(regions, id)?;
        let suffix = if trajectory > 1 {
            format!(".{trajectory}")
        } else {
            String::new()
        };
        let label = if kind == "loop" { "pass" } else { "map" };
        inside_loop |= kind == "loop";
        frames.push(format!("{label}={index}{suffix}"));
        match (region.1, region.2) {
            (Some(parent), Some(parent_index)) => (id, index) = (parent, parent_index),
            _ => break,
        }
    }
    frames.reverse();
    Ok(if inside_loop {
        frames.join("/")
    } else {
        String::new()
    })
}

/// `prepare_task_log_contexts` for one try: the `log_position` and the `map_index` its filename
/// renders. Only a region nested in another needs the pinned Dag to tell loops from maps.
pub async fn log_address(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    version: Option<Uuid>,
    region_id: Uuid,
    region_index: i32,
) -> Result<(String, i32), String> {
    if region_id == SENTINEL {
        return Ok((String::new(), region_index));
    }
    let rows = sqlx::query(
        "select id::text as id, node_id, parent_region_id::text as parent_region_id, \
         parent_region_index, forked_from_region_id::text as forked_from_region_id \
         from dynamic_region where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(pool)
    .await
    .map_err(|err| err.to_string())?;
    let mut regions = HashMap::new();
    for row in &rows {
        let text = |name: &str| {
            row.try_get::<Option<String>, _>(name)
                .map_err(|err| err.to_string())
        };
        regions.insert(
            uuid_of(&text("id")?.unwrap_or_default()),
            (
                row.try_get("node_id").map_err(|err| err.to_string())?,
                opt_uuid(text("parent_region_id")?),
                row.try_get("parent_region_index")
                    .map_err(|err| err.to_string())?,
                opt_uuid(text("forked_from_region_id")?),
            ),
        );
    }
    let region = regions
        .get(&region_id)
        .ok_or_else(|| format!("region {region_id} not found"))?;
    let kinds = match (region.1, version) {
        (Some(_), Some(version)) => load_dags(pool, &[version.to_string()])
            .await
            .map_err(|err| err.to_string())?
            .remove(&version)
            .flatten()
            .map(|dag| node_kinds(&dag.dag))
            .unwrap_or_default(),
        _ => HashMap::new(),
    };
    let map_index = if region.0 == task_id {
        region_index
    } else {
        -1
    };
    let position = region_log_position(&regions, region_id, region_index, &kinds, task_id)?;
    Ok((position, map_index))
}

#[cfg(test)]
#[rustfmt::skip]
mod tests {
    use super::*;
    use serde_json::json;

    const REGION: &str = "11111111-1111-4111-8111-111111111111";
    const REGION2: &str = "22222222-2222-4222-8222-222222222222";

    fn uuid(text: &str) -> Uuid { Uuid::parse_str(text).unwrap() }

    fn task_dag(task_id: &str, mapped: bool, looped: bool) -> Dag {
        let tasks = json!([{"__var": {"task_id": task_id, "_is_mapped": mapped}}]);
        let group = if looped {
            json!({"_group_id": null, "prefix_group_id": true, "children": {"body": ["taskgroup", {
                "_group_id": "body", "prefix_group_id": true,
                "loop": {"max_iterations": 3, "terminal_task_id": task_id},
                "children": {task_id: ["operator", task_id]}}]}})
        } else {
            json!({"_group_id": null, "prefix_group_id": true, "children": {task_id: ["operator", task_id]}})
        };
        Dag::parse(&json!({"dag": {"dag_id": "d", "tasks": tasks, "task_group": group}})).unwrap()
    }

    fn snapshot(dag: Option<Dag>, task_id: &str, rows: Vec<TaskRow>, region: Option<(Uuid, &str)>) -> Snapshot {
        let version = Uuid::from_u128(1);
        let regions = region.into_iter().map(|(id, node)| (id, (node.into(), None))).collect();
        Snapshot { dag_id: "d".into(), run_id: "run".into(), task_id: task_id.into(),
                   created: Some(version), rows, regions, dags: HashMap::from([(version, dag)]) }
    }

    fn scope(map_index: i32, region_id: Option<Uuid>, region_index: Option<i32>) -> Scope {
        Scope { map_index, region_id, region_index }
    }

    fn outcome(result: Result<ResolvedScope, Error>) -> (u16, Value) {
        let error = result.expect_err("resolution should fail");
        (error.status(), serde_json::from_str(&error.body()).unwrap())
    }

    #[test]
    fn resolves_and_passes_through_without_regions() {
        let version = Uuid::from_u128(1);
        let region = uuid(REGION);
        let mapped = snapshot(Some(task_dag("work", true, false)), "work",
                              vec![(Some(version), region, 1)], Some((region, "work")));
        assert_eq!(resolve_with_snapshot(&mapped, scope(1, None, None)).unwrap(),
                   ResolvedScope { region_id: region, region_index: 1 });
        let plain = snapshot(None, "work", vec![(None, SENTINEL, -1)], None);
        assert_eq!(resolve_with_snapshot(&plain, scope(-1, Some(region), Some(2))).unwrap(),
                   ResolvedScope { region_id: region, region_index: 2 });
        assert_eq!(resolve_with_snapshot(&plain, scope(0, None, None)).unwrap(),
                   ResolvedScope { region_id: SENTINEL, region_index: 0 });
    }

    #[test]
    fn loop_without_full_coordinates_is_400_select() {
        let version = Uuid::from_u128(1);
        let region = uuid(REGION);
        let snap = snapshot(Some(task_dag("body.work", false, true)), "body.work",
                            vec![(Some(version), region, 2)], Some((region, "body")));
        let select = json!({"detail": "Select a region and index for this task instance"});
        for scope in [scope(-1, None, None), scope(-1, Some(region), None)] {
            assert_eq!(outcome(resolve_with_snapshot(&snap, scope)), (400, select.clone()));
        }
        assert_eq!(resolve_with_snapshot(&snap, scope(-1, Some(region), Some(2))).unwrap(),
                   ResolvedScope { region_id: region, region_index: 2 });
    }

    #[test]
    fn ambiguous_producers_are_409() {
        let version = Uuid::from_u128(1);
        let other = Uuid::from_u128(2);
        let first = uuid(REGION);
        let second = uuid(REGION2);
        let mut duplicate = snapshot(Some(task_dag("work", true, false)), "work",
                                     vec![(Some(version), first, 0), (Some(version), second, 0)],
                                     Some((first, "work")));
        duplicate.regions.insert(second, ("work".into(), None));
        assert_eq!(outcome(resolve_with_snapshot(&duplicate, scope(0, None, None))),
                   (409, json!({"detail": "Multiple live producers for d/run/work index 0"})));
        let mut mixed = snapshot(Some(task_dag("work", true, false)), "work",
                                 vec![(Some(version), first, 0)], Some((first, "work")));
        mixed.dags.insert(other, Some(task_dag("work", false, false)));
        mixed.rows.push((Some(other), first, 0));
        assert_eq!(outcome(resolve_with_snapshot(&mixed, scope(0, None, None))),
                   (409, json!({"detail": "Producer definitions differ between the live task instances of the requested task"})));
    }

    #[test]
    fn missing_pinned_dag_is_400_and_no_producer_is_404() {
        let version = Uuid::from_u128(1);
        let region = uuid(REGION);
        let missing = snapshot(None, "work", vec![(Some(version), region, 0)], Some((region, "work")));
        assert_eq!(outcome(resolve_with_snapshot(&missing, scope(0, None, None))),
                   (400, json!({"detail": "Pinned Dag for d/run not found"})));
        let present = snapshot(Some(task_dag("work", true, false)), "work",
                               vec![(Some(version), region, 0)], Some((region, "work")));
        assert_eq!(outcome(resolve_with_snapshot(&present, scope(7, None, None))),
                   (404, json!({"detail": "Task instance not found for selected coordinates"})));
    }

    #[test]
    #[rustfmt::skip]
    fn loop_metadata_walks_region_ancestry_to_the_loop_pass() {
        let version = Uuid::from_u128(1);
        let loop_region = uuid(REGION);
        let nested = uuid(REGION2);
        let class = Some((false, Some("body".to_string())));
        let regions = HashMap::from([
            (loop_region, ("body".to_string(), None, None)),
            (nested, ("body.work".to_string(), Some(loop_region), Some(3))),
        ]);
        let regions_by_run = HashMap::from([(("d".to_string(), "run".to_string()), regions)]);
        let row = |region_id, region_index| LoopRow {
            dag_id: "d".into(), run_id: "run".into(), task_id: "body.work".into(),
            dag_version_id: Some(version), region_id, region_index,
        };
        assert_eq!(
            compute_loop_iterations(&[row(nested, 1), row(SENTINEL, -1)], &[class.clone(), class], &regions_by_run),
            vec![Some(LoopIteration { loop_id: "body".into(), iteration: 3 }), None]
        );
    }

    #[test]
    fn the_log_position_names_loop_passes_forks_and_nested_maps() {
        let (outer, fork, inner) = (uuid(REGION), uuid(REGION2), Uuid::from_u128(3));
        let mut regions: HashMap<Uuid, AddressRegion> = HashMap::from([
            (outer, ("body".into(), None, None, None)),
            (fork, ("body".into(), None, None, Some(outer))),
        ]);
        let none = HashMap::new();
        assert_eq!(region_log_position(&regions, outer, 2, &none, "work").unwrap(), "pass=2");
        assert_eq!(region_log_position(&regions, fork, 0, &none, "work").unwrap(), "pass=0.2");
        // A mapped task alone in its region has no position; inside a loop pass it does.
        regions.insert(inner, ("work".into(), Some(outer), Some(1), None));
        assert_eq!(region_log_position(&regions, inner, 4, &none, "work").unwrap(), "pass=1/map=4");
        let top = HashMap::from([(inner, ("work".to_string(), None, None, None))]);
        assert_eq!(region_log_position(&top, inner, 4, &none, "work").unwrap(), "");
        assert!(region_log_position(&regions, Uuid::from_u128(9), 0, &none, "work").is_err());
    }

    #[test]
    fn node_kinds_read_loop_groups_and_mapped_tasks_from_the_pinned_dag() {
        let dag = task_dag("work", true, true).dag;
        let kinds = node_kinds(&dag);
        assert_eq!(kinds.get("body"), Some(&"loop"));
        assert_eq!(kinds.get("work"), Some(&"map"));
    }
}
