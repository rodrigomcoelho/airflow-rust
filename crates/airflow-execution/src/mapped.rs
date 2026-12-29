//! Mapped and regional task instances: the run context and skip-downstream selection.
//!
//! Sources: `models/task_coordinates.py:86-124,143-147,234-322,389-453,526-537,807-843`,
//! `models/dynamic_region.py:383-405,520-587`, `execution_api/routes/task_instances.py:152-433`
//! (run context `expanded_ti_count`, `loop`, `arg_bindings`) and `:1073-1168`
//! (`ti_skip_downstream`), `execution_api/services/task_instances.py:29-57` (stub bindings),
//! `execution_api/datamodels/task_arg_binding.py` (the binding union).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Map, Value, json};
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use crate::port::ExecutionError;

/// `SENTINEL_REGION_ID` (`models/dynamic_region.py:55`): a task instance outside every region.
pub const SENTINEL: Uuid = Uuid::nil();

/// The 2026-10-30 version bundle added `loop`, `expanded_ti_count`, `arg_bindings` and
/// `multi_team` to the run context (`execution_api/versions/v2026_10_30.py`).
pub(crate) const CONTEXT_FIELDS_VERSION: &str = "2026-10-30";

/// Whether the negotiated version can receive the fields added in 2026-10-30.
pub(crate) fn has_context_fields(api_version: &str) -> bool {
    api_version >= CONTEXT_FIELDS_VERSION
}

fn internal(message: impl Into<String>) -> ExecutionError {
    ExecutionError::Internal(message.into())
}

/// The stored coordinates of one task instance, as the run and skip routes need them.
#[derive(Debug, Clone)]
pub struct Coordinates {
    pub dag_id: String,
    pub run_id: String,
    pub task_id: String,
    pub dag_version_id: Option<Uuid>,
    pub region_id: Uuid,
    pub region_index: i32,
    pub is_stub: bool,
}

/// The optional `TIRunContext` fields of a mapped/regional/stub task instance.
#[derive(Debug, Default)]
pub struct RunExtras {
    pub expanded_ti_count: Option<i64>,
    pub loop_context: Option<Value>,
    pub arg_bindings: Option<Value>,
}

/// One `dynamic_region` row of the ancestry.
#[derive(Debug, Clone)]
pub(crate) struct Region {
    pub(crate) node_id: String,
    pub(crate) parent_region_id: Option<Uuid>,
    pub(crate) parent_region_index: Option<i32>,
    pub(crate) forked_from_region_id: Option<Uuid>,
    pub(crate) resumes_from_index: Option<i32>,
}

/// `load_region_ancestry` (`models/dynamic_region.py:520-544`): parents and forks in batches.
pub(crate) async fn load_region_ancestry(
    conn: &mut PgConnection,
    dag_id: &str,
    run_id: &str,
    region_id: Uuid,
) -> Result<HashMap<Uuid, Region>, ExecutionError> {
    let mut regions: HashMap<Uuid, Region> = HashMap::new();
    let mut pending: HashSet<Uuid> = HashSet::from([region_id]);
    pending.remove(&SENTINEL);
    while !pending.is_empty() {
        let ids: Vec<Uuid> = pending.iter().copied().collect();
        let rows = sqlx::query(
            "select id, node_id, parent_region_id, parent_region_index, \
             forked_from_region_id, resumes_from_index \
             from dynamic_region where dag_id = $1 and run_id = $2 and id = any($3::uuid[])",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(&ids)
        .fetch_all(&mut *conn)
        .await?;
        if rows.len() != pending.len() {
            return Err(internal(
                "Region context does not belong to the requested DagRun",
            ));
        }
        let mut next = HashSet::new();
        for row in rows {
            let id: Uuid = row.try_get("id")?;
            let region = Region {
                node_id: row.try_get("node_id")?,
                parent_region_id: row.try_get("parent_region_id")?,
                parent_region_index: row.try_get("parent_region_index")?,
                forked_from_region_id: row.try_get("forked_from_region_id")?,
                resumes_from_index: row.try_get("resumes_from_index")?,
            };
            for reference in [region.parent_region_id, region.forked_from_region_id]
                .into_iter()
                .flatten()
            {
                if !regions.contains_key(&reference) {
                    next.insert(reference);
                }
            }
            regions.insert(id, region);
        }
        pending = next;
    }
    Ok(regions)
}

/// `find_physical_coordinate` (`models/dynamic_region.py:383-393`): walk parents to the region
/// executing `node_id`, without following forks.
fn physical_coordinate(
    regions: &HashMap<Uuid, Region>,
    mut region_id: Uuid,
    mut index: i32,
    node_id: &str,
) -> Option<(Uuid, i32)> {
    while let Some(region) = regions.get(&region_id) {
        if region.node_id == node_id {
            return Some((region_id, index));
        }
        match (region.parent_region_id, region.parent_region_index) {
            (Some(parent), Some(parent_index)) => (region_id, index) = (parent, parent_index),
            _ => return None,
        }
    }
    None
}

/// `loop_position` (`models/dynamic_region.py:546-571`): the loop's fork family root and iteration.
pub(crate) fn loop_position(
    regions: &HashMap<Uuid, Region>,
    mut coordinate_id: Uuid,
    mut index: i32,
    loop_node_id: &str,
) -> Result<Option<(Uuid, i32)>, ExecutionError> {
    let mut seen = HashSet::new();
    while coordinate_id != SENTINEL {
        if !seen.insert(coordinate_id) {
            return Err(internal("Cyclic region ancestry"));
        }
        let region = regions
            .get(&coordinate_id)
            .ok_or_else(|| internal(format!("region {coordinate_id} not found")))?;
        if region.node_id == loop_node_id {
            let mut family = coordinate_id;
            let mut lineage = HashSet::new();
            while let Some(forked) = regions
                .get(&family)
                .ok_or_else(|| internal(format!("region {family} not found")))?
                .forked_from_region_id
            {
                if !lineage.insert(family) {
                    return Err(internal("Cyclic region lineage"));
                }
                family = forked;
            }
            return Ok(Some((family, index)));
        }
        match (region.parent_region_id, region.parent_region_index) {
            (Some(parent), Some(parent_index)) => (coordinate_id, index) = (parent, parent_index),
            _ => break,
        }
    }
    Ok(None)
}

/// `get_trajectory` (`models/dynamic_region.py:573-587`): 1 for the original region, n + 1 for its
/// n-th fork.
fn trajectory(regions: &HashMap<Uuid, Region>, mut id: Uuid) -> Result<u64, ExecutionError> {
    let mut trajectory = 1;
    let mut lineage = HashSet::new();
    while let Some(forked) = regions
        .get(&id)
        .ok_or_else(|| internal(format!("region {id} not found")))?
        .forked_from_region_id
    {
        if !lineage.insert(id) {
            return Err(internal("Cyclic region lineage"));
        }
        id = forked;
        trajectory += 1;
    }
    Ok(trajectory)
}

/// One pinned Dag: the serialized document with its `dag` root.
pub(crate) struct PinnedDag {
    root: Value,
}

impl PinnedDag {
    /// `SerializedDAG.get_task`: the task's serialized `__var`, None when the task is gone.
    pub(crate) fn task(&self, task_id: &str) -> Option<&Value> {
        self.root.get("tasks")?.as_array()?.iter().find_map(|task| {
            let var = task.get("__var")?;
            (var.get("task_id")?.as_str()? == task_id).then_some(var)
        })
    }

    pub(crate) fn group(&self) -> Option<&Value> {
        self.root.get("task_group")
    }
}

/// `get_needs_expansion`: a mapped operator or a task in a mapped task group.
pub(crate) fn needs_expansion(task: &Value) -> bool {
    let flag = |key: &str| task.get(key).and_then(Value::as_bool) == Some(true);
    flag("_is_mapped") || flag("_needs_expansion")
}

/// Bounded cache of parsed Dags, keyed by version and hash: a Dag version can be rewritten in
/// place, so the version id alone is not a safe key (`DBDagBag` keeps the same entries).
const DAG_CACHE_SIZE: usize = 16;

struct CachedDag {
    version: Uuid,
    hash: String,
    dag: Arc<PinnedDag>,
}

fn dag_cache() -> &'static Mutex<VecDeque<CachedDag>> {
    static CACHE: OnceLock<Mutex<VecDeque<CachedDag>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(VecDeque::new()))
}

fn pinned_missing(dag_id: &str, run_id: &str) -> ExecutionError {
    internal(format!("Pinned Dag for {dag_id}/{run_id} not found"))
}

/// The parsed Dag of one version, from the bounded `(dag_version_id, dag_hash)` cache.
///
/// The hash is read first and the document only on a miss, so a mapped task's 500 runs parse it
/// once. A version can be rewritten in place, so the version id alone is not a safe key.
pub(crate) async fn cached_dag(
    conn: &mut PgConnection,
    version: Uuid,
) -> Result<Option<Arc<PinnedDag>>, ExecutionError> {
    let hash: Option<String> =
        sqlx::query_scalar("select dag_hash from serialized_dag where dag_version_id = $1")
            .bind(version)
            .fetch_optional(&mut *conn)
            .await?;
    let Some(hash) = hash else {
        return Ok(None);
    };
    if let Some(cached) = dag_cache()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .iter()
        .find(|entry| entry.version == version && entry.hash == hash)
    {
        return Ok(Some(cached.dag.clone()));
    }
    let row =
        sqlx::query("select data, data_compressed from serialized_dag where dag_version_id = $1")
            .bind(version)
            .fetch_optional(&mut *conn)
            .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let data: Option<Value> = row.try_get("data")?;
    let compressed: Option<Vec<u8>> = row.try_get("data_compressed")?;
    let mut document = match data.filter(|value| !value.is_null()) {
        Some(document) => document,
        None => match compressed {
            Some(blob) => airflow_db::decode_compressed_payload(&blob)
                .map_err(|err| internal(format!("cannot decode the pinned Dag: {err}")))?,
            None => return Ok(None),
        },
    };
    let Some(root) = document.get_mut("dag").map(Value::take) else {
        return Ok(None);
    };
    let dag = Arc::new(PinnedDag { root });
    let mut cache = dag_cache()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    cache.push_front(CachedDag {
        version,
        hash,
        dag: dag.clone(),
    });
    cache.truncate(DAG_CACHE_SIZE);
    Ok(Some(dag))
}

/// Loads `serialized_dag` by the task instance's pinned version, never the latest.
async fn load_pinned_dag(
    conn: &mut PgConnection,
    coordinates: &Coordinates,
) -> Result<Arc<PinnedDag>, ExecutionError> {
    let Some(version) = coordinates.dag_version_id else {
        return Err(pinned_missing(&coordinates.dag_id, &coordinates.run_id));
    };
    let dag = cached_dag(conn, version)
        .await?
        .ok_or_else(|| pinned_missing(&coordinates.dag_id, &coordinates.run_id))?;
    if dag.root.get("dag_id").and_then(Value::as_str) != Some(coordinates.dag_id.as_str()) {
        return Err(pinned_missing(&coordinates.dag_id, &coordinates.run_id));
    }
    Ok(dag)
}

/// `child_group` (`serialization/definitions/taskgroup.py:82-90`): a group id prefixed by its
/// parent's when both set `prefix_group_id`.
pub(crate) struct Group {
    pub(crate) id: Option<String>,
    pub(crate) raw: bool,
    pub(crate) prefix: bool,
}

pub(crate) fn child_group(group: &Value, parent: Option<&Group>) -> Group {
    let raw = group.get("_group_id").and_then(Value::as_str);
    let id = raw.map(|raw| match parent {
        Some(parent) if parent.raw && parent.prefix => parent
            .id
            .as_deref()
            .map_or_else(|| raw.into(), |id| format!("{id}.{raw}")),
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

/// `enclosing_loop` (`task_coordinates.py:86-93`): the innermost loop group holding the task.
pub(crate) fn enclosing_loop(dag: &PinnedDag, task_id: &str) -> Option<(String, Value)> {
    fn find(
        group: &Value,
        parent: Option<&Group>,
        found: Option<(String, Value)>,
        task_id: &str,
    ) -> Option<(String, Value)> {
        let context = child_group(group, parent);
        let current = match group.get("loop").filter(|loop_| !loop_.is_null()) {
            Some(loop_) => context.id.clone().map(|id| (id, loop_.clone())).or(found),
            None => found,
        };
        for child in group.get("children")?.as_object()?.values() {
            match child.get(0)?.as_str()? {
                "operator" if child.get(1)?.as_str()? == task_id => return current,
                "taskgroup" => {
                    if let Some(found) =
                        find(child.get(1)?, Some(&context), current.clone(), task_id)
                    {
                        return Some(found);
                    }
                }
                _ => {}
            }
        }
        None
    }
    find(dag.group()?, None, None, task_id)
}

fn loop_context(
    regions: &HashMap<Uuid, Region>,
    dag: &PinnedDag,
    coordinates: &Coordinates,
) -> Result<Option<Value>, ExecutionError> {
    let Some((node_id, loop_)) = enclosing_loop(dag, &coordinates.task_id) else {
        return Ok(None);
    };
    let Some((region_id, index)) = physical_coordinate(
        regions,
        coordinates.region_id,
        coordinates.region_index,
        &node_id,
    ) else {
        return Err(internal(
            "Task coordinates do not belong to the pinned loop",
        ));
    };
    let region = regions
        .get(&region_id)
        .ok_or_else(|| internal(format!("region {region_id} not found")))?;
    let max_iterations = loop_
        .get("max_iterations")
        .and_then(Value::as_i64)
        .ok_or_else(|| internal("loop has no max_iterations"))?;
    let terminal_task_id = loop_
        .get("terminal_task_id")
        .and_then(Value::as_str)
        .ok_or_else(|| internal("loop has no terminal_task_id"))?;
    let terminal = dag
        .task(terminal_task_id)
        .ok_or_else(|| internal(format!("task {terminal_task_id} not found")))?;
    let mut context = Map::new();
    context.insert("node_id".into(), json!(node_id));
    context.insert("index".into(), json!(index));
    context.insert("max_iterations".into(), json!(max_iterations));
    context.insert("terminal_task_id".into(), json!(terminal_task_id));
    context.insert(
        "terminal_is_mapped".into(),
        json!(needs_expansion(terminal)),
    );
    context.insert("region_id".into(), json!(region_id.to_string()));
    context.insert("trajectory".into(), json!(trajectory(regions, region_id)?));
    if region.forked_from_region_id.is_some() {
        context.insert(
            "forked_from_region_id".into(),
            json!(region.forked_from_region_id.map(|id| id.to_string())),
        );
        context.insert(
            "resumes_from_index".into(),
            json!(region.resumes_from_index),
        );
    }
    Ok(Some(Value::Object(context)))
}

/// `get_expanded_ti_count` (`task_coordinates.py:299-322`): live, non-removed rows of the
/// expansion, None for a task that is not mapped.
async fn expanded_ti_count(
    conn: &mut PgConnection,
    coordinates: &Coordinates,
    task: &Value,
) -> Result<Option<i64>, ExecutionError> {
    if !needs_expansion(task) {
        return Ok(None);
    }
    let count: i64 = sqlx::query_scalar(
        r#"
        select count(*) from task_instance
         where working_set is true
           and dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4
           and (state is null or state <> 'removed')
        "#,
    )
    .bind(&coordinates.dag_id)
    .bind(&coordinates.run_id)
    .bind(&coordinates.task_id)
    .bind(coordinates.region_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(Some(count))
}

/// Validates the serialized binding union and returns the canonical field order.
fn validate_arg_bindings(bindings: &Value) -> Result<Value, ExecutionError> {
    let invalid = || {
        ExecutionError::ServerError(json!({
            "reason": "invalid_arg_bindings",
            "message": "The serialized TaskFlow arg spec for this stub task is not valid.",
        }))
    };
    let items = bindings.as_array().ok_or_else(invalid)?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let object = item.as_object().ok_or_else(invalid)?;
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        let kind = object
            .get("kind")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        let mut entry = Map::new();
        entry.insert("name".into(), json!(name));
        match object.get("value_schema") {
            None => {}
            Some(schema @ (Value::Null | Value::Object(_))) => {
                entry.insert("value_schema".into(), schema.clone());
            }
            Some(_) => return Err(invalid()),
        }
        entry.insert("kind".into(), json!(kind));
        match kind {
            "xcom" => {
                let task_id = object
                    .get("task_id")
                    .and_then(Value::as_str)
                    .ok_or_else(invalid)?;
                entry.insert("task_id".into(), json!(task_id));
            }
            "literal" => {
                if let Some(value) = object.get("value") {
                    entry.insert("value".into(), value.clone());
                }
                match object.get("from_default") {
                    None => {}
                    Some(value @ Value::Bool(_)) => {
                        entry.insert("from_default".into(), value.clone());
                    }
                    Some(_) => return Err(invalid()),
                }
            }
            _ => return Err(invalid()),
        }
        out.push(Value::Object(entry));
    }
    Ok(Value::Array(out))
}

/// `get_arg_bindings` (`services/task_instances.py:47-57`): the pinned Dag's stub arg spec.
fn arg_bindings(dag: &PinnedDag, task_id: &str) -> Option<Value> {
    let task = dag.task(task_id)?;
    if task.get("is_stub").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    task.get("_arg_bindings")
        .filter(|value| !value.is_null())
        .cloned()
}

/// The optional `/run` context fields: only a regional or stub task pays for a Dag load.
pub async fn run_extras(
    conn: &mut PgConnection,
    coordinates: &Coordinates,
    api_version: &str,
) -> Result<RunExtras, ExecutionError> {
    let regional = coordinates.region_id != SENTINEL;
    let stub = coordinates.is_stub && has_context_fields(api_version);
    if !regional && !stub {
        return Ok(RunExtras::default());
    }
    let dag = load_pinned_dag(conn, coordinates).await?;
    let mut extras = RunExtras::default();
    if regional {
        let task = dag
            .task(&coordinates.task_id)
            .ok_or_else(|| internal(format!("task {} not found", coordinates.task_id)))?;
        let regions = load_region_ancestry(
            conn,
            &coordinates.dag_id,
            &coordinates.run_id,
            coordinates.region_id,
        )
        .await?;
        extras.expanded_ti_count = expanded_ti_count(conn, coordinates, task).await?;
        extras.loop_context = loop_context(&regions, &dag, coordinates)?;
    }
    if stub && let Some(bindings) = arg_bindings(&dag, &coordinates.task_id) {
        extras.arg_bindings = Some(validate_arg_bindings(&bindings)?);
    }
    Ok(extras)
}

/// `public_map_index_expression` (`task_coordinates.py:106-112`): a task's own mapped expansion
/// keeps its region index, every other regional row collapses to -1.
pub const PUBLIC_MAP_INDEX: &str = "case when ti.region_id = '00000000-0000-0000-0000-000000000000' \
     or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id) \
     then ti.region_index else -1 end";

fn ambiguous(dag_id: &str, run_id: &str, task_id: &str, index: i32) -> ExecutionError {
    ExecutionError::Conflict(json!(format!(
        "Multiple live producers for {dag_id}/{run_id}/{task_id} index {index}"
    )))
}

fn checked(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    indexes: &[i32],
) -> Result<(), ExecutionError> {
    let mut seen = HashSet::new();
    for index in indexes {
        if !seen.insert(*index) {
            return Err(ambiguous(dag_id, run_id, task_id, *index));
        }
    }
    Ok(())
}

/// One live row a selection considers: id, region_id, region_index.
type Candidate = (Uuid, Uuid, i32);

async fn task_rows(
    conn: &mut PgConnection,
    caller: &Coordinates,
    task_id: &str,
) -> Result<Vec<Candidate>, ExecutionError> {
    sqlx::query(
        "select id, region_id, region_index from task_instance \
         where working_set is true and dag_id = $1 and run_id = $2 and task_id = $3",
    )
    .bind(&caller.dag_id)
    .bind(&caller.run_id)
    .bind(task_id)
    .fetch_all(&mut *conn)
    .await?
    .iter()
    .map(|row| {
        Ok((
            row.try_get::<Uuid, _>("id")?,
            row.try_get::<Uuid, _>("region_id")?,
            row.try_get::<i32, _>("region_index")?,
        ))
    })
    .collect::<Result<_, sqlx::Error>>()
    .map_err(Into::into)
}

/// `load_region_ancestry` for every region of one run, when a loop selection needs them all.
async fn load_run_regions(
    conn: &mut PgConnection,
    dag_id: &str,
    run_id: &str,
) -> Result<HashMap<Uuid, Region>, ExecutionError> {
    let rows = sqlx::query(
        "select id, node_id, parent_region_id, parent_region_index, \
         forked_from_region_id, resumes_from_index \
         from dynamic_region where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(&mut *conn)
    .await?;
    let mut regions = HashMap::new();
    for row in rows {
        regions.insert(
            row.try_get("id")?,
            Region {
                node_id: row.try_get("node_id")?,
                parent_region_id: row.try_get("parent_region_id")?,
                parent_region_index: row.try_get("parent_region_index")?,
                forked_from_region_id: row.try_get("forked_from_region_id")?,
                resumes_from_index: row.try_get("resumes_from_index")?,
            },
        );
    }
    Ok(regions)
}

/// The ids a skip request from `caller` reaches for one task, region-aware.
async fn select_skip_target_ids(
    conn: &mut PgConnection,
    caller: &Coordinates,
    dag: Option<&PinnedDag>,
    task_id: &str,
    map_indexes: Option<i32>,
) -> Result<Vec<Uuid>, ExecutionError> {
    let task = dag.and_then(|dag| dag.task(task_id));
    let target_loop = dag.and_then(|dag| enclosing_loop(dag, task_id));
    if let Some((loop_id, _)) = &target_loop {
        let caller_loop = dag.and_then(|dag| enclosing_loop(dag, &caller.task_id));
        if caller_loop.as_ref().map(|(id, _)| id) != Some(loop_id) {
            // A caller outside the loop reaches every live pass and region of the task.
            let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
                "select ti.id from task_instance ti \
                 where ti.working_set is true and ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
                 {}",
                match map_indexes {
                    Some(_) => format!("and {PUBLIC_MAP_INDEX} = $4"),
                    None => String::new(),
                }
            )))
            .bind(&caller.dag_id)
            .bind(&caller.run_id)
            .bind(task_id)
            .bind(map_indexes)
            .fetch_all(&mut *conn)
            .await?;
            return rows
                .iter()
                .map(|row| row.try_get::<Uuid, _>("id"))
                .collect::<Result<_, sqlx::Error>>()
                .map_err(Into::into);
        }
    }
    let mapped = task.is_some_and(needs_expansion);
    let rows = task_rows(conn, caller, task_id).await?;
    let regional = rows.iter().any(|(_, region, _)| *region != SENTINEL);
    let Some(loop_id) = target_loop.as_ref().map(|(id, _)| id) else {
        // Top-level producers: a mapped task keeps its expansion region, an unmapped one is the
        // sentinel row at index -1 (`_filter_producers` with top_level_only).
        let top_level: HashSet<Uuid> = if mapped && regional {
            sqlx::query_scalar(
                "select id from dynamic_region where dag_id = $1 and run_id = $2 and parent_region_id is null",
            )
            .bind(&caller.dag_id)
            .bind(&caller.run_id)
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .collect()
        } else {
            HashSet::new()
        };
        let selected: Vec<Candidate> = rows
            .into_iter()
            .filter(|(_, region, index)| {
                if mapped {
                    (*region == SENTINEL || top_level.contains(region))
                        && map_indexes.is_none_or(|wanted| *index == wanted)
                } else {
                    *region == SENTINEL
                        && *index == -1
                        && map_indexes.is_none_or(|wanted| wanted == -1)
                }
            })
            .collect();
        if mapped {
            checked(
                &caller.dag_id,
                &caller.run_id,
                task_id,
                &selected.iter().map(|row| row.2).collect::<Vec<_>>(),
            )?;
        }
        return Ok(selected.into_iter().map(|row| row.0).collect());
    };
    if !regional {
        return Ok(rows.into_iter().map(|row| row.0).collect());
    }
    // The caller and the target share the loop: keep the caller's iteration only.
    let regions = load_run_regions(conn, &caller.dag_id, &caller.run_id).await?;
    let position = loop_position(&regions, caller.region_id, caller.region_index, loop_id)?;
    let mut selected = Vec::new();
    for (id, region, index) in rows {
        let Some((_, iteration)) = loop_position(&regions, region, index, loop_id)? else {
            continue;
        };
        if position.is_some_and(|(_, wanted)| iteration != wanted) {
            continue;
        }
        match map_indexes {
            Some(wanted) if mapped && index != wanted => continue,
            Some(wanted) if !mapped && wanted != -1 => continue,
            _ => {}
        }
        selected.push((id, region, index));
    }
    checked(
        &caller.dag_id,
        &caller.run_id,
        task_id,
        &selected.iter().map(|row| row.2).collect::<Vec<_>>(),
    )?;
    Ok(selected.into_iter().map(|row| row.0).collect())
}

/// The ids a skip-downstream request reaches, unioned over its targets.
///
/// `ti_skip_downstream` (`routes/task_instances.py:1073-1168`): the region-less targets keep the
/// legacy selection, the rest resolve through the caller's loop scope.
pub async fn skip_target_ids(
    conn: &mut PgConnection,
    caller: &Coordinates,
    targets: &[(String, Option<i32>)],
) -> Result<HashSet<Uuid>, ExecutionError> {
    if targets.is_empty() {
        return Ok(HashSet::new());
    }
    let named: HashSet<&str> = targets.iter().map(|(task, _)| task.as_str()).collect();
    let regional: Vec<String> = sqlx::query_scalar(
        "select distinct task_id from task_instance \
         where working_set is true and dag_id = $1 and run_id = $2 \
           and task_id = any($3::text[]) and region_id <> $4",
    )
    .bind(&caller.dag_id)
    .bind(&caller.run_id)
    .bind(named.iter().copied().collect::<Vec<_>>())
    .bind(SENTINEL)
    .fetch_all(&mut *conn)
    .await?;

    let mut plain_ids: Vec<String> = Vec::new();
    let mut plain_slots: Vec<(String, i32)> = Vec::new();
    let mut regional_targets: Vec<(String, Option<i32>)> = Vec::new();
    for (task, index) in targets {
        if regional.contains(task) {
            regional_targets.push((task.clone(), *index));
        } else if let Some(index) = index {
            plain_slots.push((task.clone(), *index));
        } else {
            plain_ids.push(task.clone());
        }
    }

    let mut ids: HashSet<Uuid> = HashSet::new();
    if !plain_ids.is_empty() || !plain_slots.is_empty() {
        // `select_legacy_task_ids` (`task_coordinates.py:433-453`).
        let slot_tasks: Vec<String> = plain_slots.iter().map(|(task, _)| task.clone()).collect();
        let slot_indexes: Vec<i32> = plain_slots.iter().map(|(_, index)| *index).collect();
        let legacy: Vec<Uuid> = sqlx::query_scalar(
            "select id from task_instance \
             where working_set is true and dag_id = $1 and run_id = $2 and region_id = $3 \
               and (task_id = any($4::text[]) \
                    or (task_id, region_index) in \
                       (select u.t, u.i from unnest($5::text[], $6::int[]) as u(t, i)))",
        )
        .bind(&caller.dag_id)
        .bind(&caller.run_id)
        .bind(SENTINEL)
        .bind(&plain_ids)
        .bind(&slot_tasks)
        .bind(&slot_indexes)
        .fetch_all(&mut *conn)
        .await?;
        ids.extend(legacy);
    }
    if !regional_targets.is_empty() {
        let dag = load_pinned_dag(conn, caller).await?;
        for (task, index) in regional_targets {
            ids.extend(
                select_skip_target_ids(conn, caller, Some(dag.as_ref()), &task, index).await?,
            );
        }
    }
    Ok(ids)
}

/// `skippable_state_clause` (`routes/task_instances.py:1142-1167`): NULL is skippable, an already
/// executing or finished attempt is not.
pub async fn mark_skipped(
    conn: &mut PgConnection,
    ids: &HashSet<Uuid>,
) -> Result<(), ExecutionError> {
    if ids.is_empty() {
        return Ok(());
    }
    let ids: Vec<Uuid> = ids.iter().copied().collect();
    let now = chrono::Utc::now();
    sqlx::query(
        "update task_instance set state = 'skipped', start_date = $2, end_date = $2, updated_at = now() \
         where working_set is true and id = any($1::uuid[]) \
           and (state is null or state not in ('running', 'success', 'failed'))",
    )
    .bind(&ids)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dag(task_id: &str, mapped: bool, looped: bool) -> PinnedDag {
        let tasks = json!([{"__var": {"task_id": task_id, "_is_mapped": mapped}}]);
        let group = if looped {
            json!({"_group_id": null, "prefix_group_id": true, "children": {"body": ["taskgroup", {
                "_group_id": "body", "prefix_group_id": true,
                "loop": {"max_iterations": 3, "terminal_task_id": task_id},
                "children": {task_id: ["operator", task_id]}}]}})
        } else {
            json!({"_group_id": null, "prefix_group_id": true, "children": {task_id: ["operator", task_id]}})
        };
        PinnedDag {
            root: json!({"dag_id": "d", "tasks": tasks, "task_group": group}),
        }
    }

    fn region(parent: Option<(Uuid, i32)>, node: &str) -> Region {
        Region {
            node_id: node.into(),
            parent_region_id: parent.map(|p| p.0),
            parent_region_index: parent.map(|p| p.1),
            forked_from_region_id: None,
            resumes_from_index: None,
        }
    }

    fn coordinates(region_id: Uuid, region_index: i32) -> Coordinates {
        Coordinates {
            dag_id: "d".into(),
            run_id: "run".into(),
            task_id: "work".into(),
            dag_version_id: None,
            region_id,
            region_index,
            is_stub: false,
        }
    }

    #[test]
    fn the_public_index_keeps_a_tasks_own_expansion_only() {
        assert!(PUBLIC_MAP_INDEX.contains("r.node_id = ti.task_id"));
    }

    #[test]
    #[ignore = "latency measurement, not a correctness check"]
    fn a_cached_dag_lookup_beats_rebuilding_it_for_every_mapped_row() {
        let tasks: Vec<Value> = (0..1000)
            .map(|i| json!({"__var": {"task_id": format!("t{i}"), "_is_mapped": i == 999}}))
            .collect();
        let document = json!({"dag": {"dag_id": "d", "tasks": tasks,
            "task_group": {"_group_id": null, "prefix_group_id": true, "children": {}}}});
        let start = std::time::Instant::now();
        for _ in 0..500 {
            let dag = PinnedDag {
                root: document["dag"].clone(),
            };
            std::hint::black_box(dag.task("t500"));
        }
        let uncached = start.elapsed();
        let dag = Arc::new(PinnedDag {
            root: document["dag"].clone(),
        });
        let start = std::time::Instant::now();
        for _ in 0..500 {
            std::hint::black_box(dag.task("t500"));
        }
        let cached = start.elapsed();
        println!("500 Dag loads: uncached {uncached:?}, cached {cached:?}");
        assert!(cached < uncached);
    }

    #[tokio::test]
    #[ignore = "latency measurement against a live metadata database"]
    async fn a_cached_dag_load_beats_a_fresh_load() {
        let dsn = std::env::var("AIRFLOW_DB_DSN")
            .unwrap_or_else(|_| "postgres://airflow:airflow@localhost:15432/airflow".into());
        let Ok(pool) = sqlx::PgPool::connect(&dsn).await else {
            eprintln!("no metadata database, skipping");
            return;
        };
        let (version, dag_id): (Uuid, String) = sqlx::query_as(
            "select dag_version_id, dag_id from serialized_dag \
             order by jsonb_array_length(data->'dag'->'tasks') desc nulls last limit 1",
        )
        .fetch_one(&pool)
        .await
        .expect("a serialized Dag");
        let coordinates = Coordinates {
            dag_id,
            run_id: "latency".into(),
            task_id: "latency".into(),
            dag_version_id: Some(version),
            region_id: Uuid::from_u128(1),
            region_index: 0,
            is_stub: false,
        };
        let mut conn = pool.acquire().await.unwrap();
        let _ = load_pinned_dag(&mut conn, &coordinates).await.unwrap();
        let start = std::time::Instant::now();
        for _ in 0..500 {
            let mut conn = pool.acquire().await.unwrap();
            std::hint::black_box(load_pinned_dag(&mut conn, &coordinates).await.unwrap());
        }
        let cached = start.elapsed();
        let start = std::time::Instant::now();
        for _ in 0..500 {
            let mut conn = pool.acquire().await.unwrap();
            let row = sqlx::query("select data from serialized_dag where dag_version_id = $1")
                .bind(version)
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            let document: Value = row.try_get("data").unwrap();
            let dag = PinnedDag {
                root: document.get("dag").unwrap().clone(),
            };
            std::hint::black_box(dag.task("latency"));
        }
        let fresh = start.elapsed();
        println!("500 Dag loads against postgres: fresh {fresh:?}, cached {cached:?}");
        assert!(cached < fresh);
    }

    #[test]
    fn a_loop_context_walks_nested_regions_to_its_pass() {
        let loop_region = Uuid::from_u128(1);
        let nested = Uuid::from_u128(2);
        let regions = HashMap::from([
            (loop_region, region(None, "body")),
            (nested, region(Some((loop_region, 4)), "work")),
        ]);
        let context = loop_context(&regions, &dag("work", false, true), &coordinates(nested, 2))
            .unwrap()
            .unwrap();
        assert_eq!(context["node_id"], "body");
        assert_eq!(context["index"], 4);
        assert_eq!(context["max_iterations"], 3);
        assert_eq!(context["region_id"], json!(loop_region.to_string()));
        assert_eq!(context["trajectory"], 1);
        assert!(context.get("forked_from_region_id").is_none());
    }

    #[test]
    fn a_forked_loop_context_reports_its_fork() {
        let original = Uuid::from_u128(1);
        let fork = Uuid::from_u128(2);
        let mut fork_region = region(None, "body");
        fork_region.forked_from_region_id = Some(original);
        fork_region.resumes_from_index = Some(3);
        let regions = HashMap::from([(original, region(None, "body")), (fork, fork_region)]);
        let context = loop_context(&regions, &dag("work", false, true), &coordinates(fork, 3))
            .unwrap()
            .unwrap();
        assert_eq!(context["trajectory"], 2);
        assert_eq!(
            context["forked_from_region_id"],
            json!(original.to_string())
        );
        assert_eq!(context["resumes_from_index"], 3);
    }

    #[test]
    fn no_loop_context_outside_a_loop() {
        let region_id = Uuid::from_u128(1);
        let regions = HashMap::from([(region_id, region(None, "work"))]);
        assert!(
            loop_context(
                &regions,
                &dag("work", true, false),
                &coordinates(region_id, 0)
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn arg_bindings_keep_the_union_fields_in_model_order() {
        let bindings = json!([
            {"name": "a", "kind": "xcom", "task_id": "up", "value_schema": {"type": "string"}},
            {"name": "b", "kind": "literal", "value": 2, "from_default": true},
        ]);
        let validated = validate_arg_bindings(&bindings).unwrap();
        assert_eq!(
            validated,
            json!([
                {"name": "a", "value_schema": {"type": "string"}, "kind": "xcom", "task_id": "up"},
                {"name": "b", "kind": "literal", "value": 2, "from_default": true},
            ])
        );
        assert!(validate_arg_bindings(&json!([{"name": "a", "kind": "other"}])).is_err());
        assert!(validate_arg_bindings(&json!([{"kind": "literal"}])).is_err());
        assert!(validate_arg_bindings(&json!({"name": "a"})).is_err());
    }
}
