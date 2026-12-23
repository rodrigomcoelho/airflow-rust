//! Task-group and loop/region aware task-instance reads: count, states, breadcrumbs, previous.
//!
//! Sources: `models/task_coordinates.py:106-124,234-322,389-453,455-490,526-550,733-805`,
//! `models/dynamic_region.py:383-405,520-587`, `execution_api/routes/task_instances.py:1470-1812`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::port::ExecutionError;
use crate::task_reads::Filters;

/// `SENTINEL_REGION_ID` (`models/dynamic_region.py:55`).
const SENTINEL: Uuid = Uuid::nil();

/// `public_map_index_expression` (`task_coordinates.py:106-112`).
const PUBLIC_INDEX: &str = "case when ti.region_id = '00000000-0000-0000-0000-000000000000' \
     or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id) \
     then ti.region_index else -1 end";

fn internal(message: impl Into<String>) -> ExecutionError {
    ExecutionError::Internal(message.into())
}

fn slot_conflict() -> ExecutionError {
    ExecutionError::Conflict(json!("Multiple live task instances share a task slot"))
}

/// One `dynamic_region` row of an ancestry.
#[derive(Debug, Clone)]
struct Region {
    node_id: String,
    parent_region_id: Option<Uuid>,
    parent_region_index: Option<i32>,
    forked_from_region_id: Option<Uuid>,
}

/// A task's pinned definition, reduced to what the coordinate resolver asks of it.
#[derive(Debug, Clone)]
struct TaskInfo {
    mapped: bool,
    loop_node_id: Option<String>,
}

/// One task-instance row a selection considers.
#[derive(Debug, Clone)]
struct TiRow {
    id: Uuid,
    run_id: String,
    task_id: String,
    state: Option<String>,
    dag_version_id: Option<Uuid>,
    region_id: Uuid,
    region_index: i32,
    slot: i32,
}

/// One serialized Dag: its `dag` root.
struct DagDoc {
    root: Value,
}

impl DagDoc {
    fn parse(document: Value) -> Option<Self> {
        Some(DagDoc {
            root: document.get("dag")?.clone(),
        })
    }

    fn task(&self, task_id: &str) -> Option<&Value> {
        self.root.get("tasks")?.as_array()?.iter().find_map(|task| {
            let var = task.get("__var")?;
            (var.get("task_id")?.as_str()? == task_id).then_some(var)
        })
    }
}

/// `child_group` (`serialization/definitions/taskgroup.py:82-90`).
struct Group {
    id: Option<String>,
    raw: bool,
    prefix: bool,
}

fn child_group(group: &Value, parent: Option<&Group>) -> Group {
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

/// `SerializedDAG.task_group_dict` (`taskgroup.py:176-186`).
fn group_dict(root: &Value) -> HashMap<String, Value> {
    fn walk(group: &Value, parent: Option<&Group>, out: &mut HashMap<String, Value>) {
        let context = child_group(group, parent);
        if let Some(id) = &context.id {
            out.insert(id.clone(), group.clone());
        }
        if let Some(children) = group.get("children").and_then(Value::as_object) {
            for child in children.values() {
                if child.get(0).and_then(Value::as_str) == Some("taskgroup")
                    && let Some(value) = child.get(1)
                {
                    walk(value, Some(&context), out);
                }
            }
        }
    }
    let mut out = HashMap::new();
    if let Some(group) = root.get("task_group") {
        walk(group, None, &mut out);
    }
    out
}

/// `SerializedTaskGroup.iter_tasks`: every operator under the group.
fn group_task_ids(group: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let mut queue = vec![group];
    while let Some(group) = queue.pop() {
        let Some(children) = group.get("children").and_then(Value::as_object) else {
            continue;
        };
        for child in children.values() {
            match (child.get(0).and_then(Value::as_str), child.get(1)) {
                (Some("operator"), Some(task)) => {
                    if let Some(task_id) = task.as_str() {
                        out.push(task_id.to_string());
                    }
                }
                (Some("taskgroup"), Some(value)) => queue.push(value),
                _ => {}
            }
        }
    }
    out
}

/// `enclosing_loop` (`task_coordinates.py:86-93`): the innermost loop group holding the task.
fn enclosing_loop(root: &Value, task_id: &str) -> Option<String> {
    fn find(
        group: &Value,
        parent: Option<&Group>,
        found: Option<String>,
        task_id: &str,
    ) -> Option<String> {
        let context = child_group(group, parent);
        let current = match group.get("loop").filter(|loop_| !loop_.is_null()) {
            Some(_) => context.id.clone().or(found),
            None => found,
        };
        for child in group.get("children")?.as_object()?.values() {
            match (child.get(0).and_then(Value::as_str), child.get(1)) {
                (Some("operator"), Some(task)) if task.as_str() == Some(task_id) => return current,
                (Some("taskgroup"), Some(value)) => {
                    if let Some(found) = find(value, Some(&context), current.clone(), task_id) {
                        return Some(found);
                    }
                }
                _ => {}
            }
        }
        None
    }
    find(root.get("task_group")?, None, None, task_id)
}

fn needs_expansion(task: &Value) -> bool {
    let flag = |key: &str| task.get(key).and_then(Value::as_bool) == Some(true);
    flag("_is_mapped") || flag("_needs_expansion")
}

fn task_info(dag: &DagDoc, task_id: &str) -> Option<TaskInfo> {
    let task = dag.task(task_id)?;
    Some(TaskInfo {
        mapped: needs_expansion(task),
        loop_node_id: enclosing_loop(&dag.root, task_id),
    })
}

/// `loop_position` (`models/dynamic_region.py:546-571`): the loop's fork family root and iteration.
fn loop_position(
    regions: &HashMap<Uuid, Region>,
    mut coordinate_id: Uuid,
    mut index: i32,
    loop_node_id: &str,
) -> Result<Option<(Uuid, i32)>, String> {
    let mut seen = HashSet::new();
    while coordinate_id != SENTINEL {
        if !seen.insert(coordinate_id) {
            return Err("Cyclic region ancestry".into());
        }
        let region = regions
            .get(&coordinate_id)
            .ok_or_else(|| format!("region {coordinate_id} not found"))?;
        if region.node_id == loop_node_id {
            let mut family = coordinate_id;
            let mut lineage = HashSet::new();
            while let Some(forked) = regions
                .get(&family)
                .ok_or_else(|| format!("region {family} not found"))?
                .forked_from_region_id
            {
                if !lineage.insert(family) {
                    return Err("Cyclic region lineage".into());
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

fn decode_document(
    data: Option<Value>,
    compressed: Option<Vec<u8>>,
) -> Result<Option<Value>, ExecutionError> {
    match data.filter(|value| !value.is_null()) {
        Some(document) => Ok(Some(document)),
        None => match compressed {
            Some(blob) => airflow_db::decode_compressed_payload(&blob)
                .map(Some)
                .map_err(|err| internal(format!("cannot decode the serialized Dag: {err}"))),
            None => Ok(None),
        },
    }
}

/// The pinned-Dag and region-ancestry caches of one request.
struct Resolver<'a> {
    pool: &'a PgPool,
    dags: HashMap<Uuid, Option<DagDoc>>,
    latest: HashMap<String, DagDoc>,
    regions: HashMap<(String, String), HashMap<Uuid, Region>>,
}

impl<'a> Resolver<'a> {
    fn new(pool: &'a PgPool) -> Self {
        Resolver {
            pool,
            dags: HashMap::new(),
            latest: HashMap::new(),
            regions: HashMap::new(),
        }
    }

    async fn dag(&mut self, version: Option<Uuid>) -> Result<Option<&DagDoc>, ExecutionError> {
        let Some(version) = version else {
            return Ok(None);
        };
        if !self.dags.contains_key(&version) {
            let row = sqlx::query(
                "select data, data_compressed from serialized_dag where dag_version_id = $1",
            )
            .bind(version)
            .fetch_optional(self.pool)
            .await?;
            let dag = match row {
                None => None,
                Some(row) => {
                    decode_document(row.try_get("data")?, row.try_get("data_compressed")?)?
                        .and_then(DagDoc::parse)
                }
            };
            self.dags.insert(version, dag);
        }
        Ok(self.dags.get(&version).and_then(Option::as_ref))
    }

    async fn task_info(
        &mut self,
        version: Option<Uuid>,
        task_id: &str,
    ) -> Result<Option<TaskInfo>, ExecutionError> {
        Ok(self
            .dag(version)
            .await?
            .and_then(|dag| task_info(dag, task_id)))
    }

    /// The latest serialized Dag of a Dag id (`SerializedDagModel.get`, `serialized_dag.py:824-847`).
    async fn latest_dag(&mut self, dag_id: &str) -> Result<Option<&DagDoc>, ExecutionError> {
        if !self.latest.contains_key(dag_id) {
            let row = sqlx::query(
                "select sd.data, sd.data_compressed from serialized_dag sd \
                 join dag_version dv on dv.id = sd.dag_version_id \
                 where sd.dag_id = $1 order by dv.version_number desc limit 1",
            )
            .bind(dag_id)
            .fetch_optional(self.pool)
            .await?;
            let Some(row) = row else {
                return Ok(None);
            };
            let Some(document) =
                decode_document(row.try_get("data")?, row.try_get("data_compressed")?)?
            else {
                return Ok(None);
            };
            let Some(dag) = DagDoc::parse(document) else {
                return Ok(None);
            };
            self.latest.insert(dag_id.to_string(), dag);
        }
        Ok(self.latest.get(dag_id))
    }

    /// `load_region_ancestry` (`dynamic_region.py:520-544`), cached per Dag run.
    async fn ancestry(
        &mut self,
        dag_id: &str,
        run_id: &str,
        region_id: Uuid,
    ) -> Result<&HashMap<Uuid, Region>, ExecutionError> {
        let key = (dag_id.to_string(), run_id.to_string());
        let known = self
            .regions
            .get(&key)
            .is_some_and(|regions| regions.contains_key(&region_id) || region_id == SENTINEL);
        if !known {
            let mut regions: HashMap<Uuid, Region> = HashMap::new();
            let mut pending: HashSet<Uuid> = HashSet::from([region_id]);
            pending.remove(&SENTINEL);
            while !pending.is_empty() {
                let ids: Vec<Uuid> = pending.iter().copied().collect();
                let rows = sqlx::query(
                    "select id, node_id, parent_region_id, parent_region_index, forked_from_region_id \
                     from dynamic_region where dag_id = $1 and run_id = $2 and id = any($3::uuid[])",
                )
                .bind(dag_id)
                .bind(run_id)
                .bind(&ids)
                .fetch_all(self.pool)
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
            self.regions.entry(key.clone()).or_default().extend(regions);
        }
        Ok(self.regions.get(&key).expect("inserted above"))
    }

    /// `TaskCoordinateResolver.loop_iterations` (`task_coordinates.py:219-232`).
    async fn loop_iterations(
        &mut self,
        dag_id: &str,
        row: &TiRow,
    ) -> Result<Vec<(String, i32)>, ExecutionError> {
        if row.region_id == SENTINEL {
            return Ok(Vec::new());
        }
        let Some(info) = self.task_info(row.dag_version_id, &row.task_id).await? else {
            return Ok(Vec::new());
        };
        let Some(loop_node_id) = info.loop_node_id else {
            return Ok(Vec::new());
        };
        let regions = self.ancestry(dag_id, &row.run_id, row.region_id).await?;
        match loop_position(regions, row.region_id, row.region_index, &loop_node_id)
            .map_err(internal)?
        {
            Some((_, iteration)) => Ok(vec![(loop_node_id, iteration)]),
            None => Err(internal(
                "Task coordinates do not belong to the pinned loop",
            )),
        }
    }

    /// `_find_superseded_ids` (`routes/task_instances.py:1470-1521`).
    async fn superseded(
        &mut self,
        dag_id: &str,
        tasks: &HashSet<(String, String)>,
    ) -> Result<HashSet<Uuid>, ExecutionError> {
        if tasks.is_empty() {
            return Ok(HashSet::new());
        }
        let run_ids: Vec<String> = tasks.iter().map(|task| task.0.clone()).collect();
        let task_ids: Vec<String> = tasks.iter().map(|task| task.1.clone()).collect();
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "select ti.id, ti.run_id, ti.task_id, ti.state, ti.region_id, ti.region_index, \
                    ti.dag_version_id, {PUBLIC_INDEX} as slot \
               from task_instance ti where ti.working_set is true and ti.dag_id = $1 \
                 and (ti.run_id, ti.task_id) in \
                     (select u.r, u.t from unnest($2::text[], $3::text[]) as u(r, t))"
        )))
        .bind(dag_id)
        .bind(&run_ids)
        .bind(&task_ids)
        .fetch_all(self.pool)
        .await?;
        let mut entries: Vec<(TiRow, Option<i32>)> = Vec::new();
        for row in &rows {
            let row = TiRow {
                id: row.try_get("id")?,
                run_id: row.try_get("run_id")?,
                task_id: row.try_get("task_id")?,
                state: row.try_get("state")?,
                dag_version_id: row.try_get("dag_version_id")?,
                region_id: row.try_get("region_id")?,
                region_index: row.try_get("region_index")?,
                slot: row.try_get("slot")?,
            };
            let iterations = match self.loop_iterations(dag_id, &row).await {
                Ok(iterations) => iterations,
                Err(ExecutionError::Internal(_)) => return Err(slot_conflict()),
                Err(error) => return Err(error),
            };
            let pass = iterations.last().map(|(_, iteration)| *iteration);
            entries.push((row, pass));
        }
        type TaskSlots = HashMap<(String, String), Vec<(Uuid, Option<i32>, i32)>>;
        let mut by_task: TaskSlots = HashMap::new();
        for (row, pass) in entries {
            by_task
                .entry((row.run_id, row.task_id))
                .or_default()
                .push((row.id, pass, row.slot));
        }
        let mut superseded = HashSet::new();
        for rows in by_task.values() {
            let latest = rows
                .iter()
                .map(|(_, pass, _)| pass.unwrap_or(-1))
                .max()
                .unwrap_or(-1);
            let mut slots = HashSet::new();
            for (id, pass, slot) in rows {
                if pass.unwrap_or(-1) != latest {
                    superseded.insert(*id);
                } else if !slots.insert(*slot) {
                    return Err(slot_conflict());
                }
            }
        }
        Ok(superseded)
    }
}

fn split_null(states: Option<&[String]>) -> (bool, Option<Vec<String>>) {
    let Some(states) = states else {
        return (false, None);
    };
    let null_state = states.iter().any(|state| state == "null");
    (
        null_state,
        Some(
            states
                .iter()
                .filter(|state| state.as_str() != "null")
                .cloned()
                .collect(),
        ),
    )
}

const COORDINATES: &str = "
       and ($2::int is null or {PUBLIC} = $2)
       and ($3::text[] is null or ti.task_id = any($3))
       and ($4::timestamptz[] is null or dr.logical_date = any($4))
       and ($5::text[] is null or ti.run_id = any($5))
";

/// `_get_group_tasks` (`routes/task_instances.py:1814-1848`): the group's task instances.
async fn group_tasks(
    pool: &PgPool,
    dag_id: &str,
    group_id: &str,
    logical_dates: &Option<Vec<DateTime<Utc>>>,
    run_ids: &Option<Vec<String>>,
    map_index: Option<i32>,
) -> Result<Vec<TiRow>, ExecutionError> {
    let mut resolver = Resolver::new(pool);
    let Some(dag) = resolver.latest_dag(dag_id).await? else {
        return Err(internal(format!("Dag {dag_id} not found")));
    };
    let groups = group_dict(&dag.root);
    let Some(group) = groups.get(group_id) else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("Task group {group_id} not found in DAG {dag_id}"),
        })));
    };
    let task_ids = group_task_ids(group);
    if task_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(
        format!(
            "select ti.id, ti.run_id, ti.task_id, ti.state, ti.region_id, ti.region_index, \
                ti.dag_version_id, {{PUBLIC}} as slot \
           from task_instance ti \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where ti.dag_id = $1 and ti.working_set and ti.task_id = any($6::text[])
          {COORDINATES}"
        )
        .replace("{PUBLIC}", PUBLIC_INDEX),
    ))
    .bind(dag_id)
    .bind(map_index)
    .bind(None::<Vec<String>>)
    .bind(logical_dates)
    .bind(run_ids)
    .bind(&task_ids)
    .fetch_all(pool)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(TiRow {
                id: row.try_get("id")?,
                run_id: row.try_get("run_id")?,
                task_id: row.try_get("task_id")?,
                state: row.try_get("state")?,
                dag_version_id: row.try_get("dag_version_id")?,
                region_id: row.try_get("region_id")?,
                region_index: row.try_get("region_index")?,
                slot: row.try_get("slot")?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()
        .map_err(Into::into)
}

/// `GET /execution/task-instances/count` (`get_task_instance_count`).
pub async fn count(
    pool: &PgPool,
    dag_id: &str,
    filters: &Filters,
    states: Option<&[String]>,
) -> Result<i64, ExecutionError> {
    let (null_state, states) = split_null(states);
    let (group_task_id, group_ids): (Option<String>, Option<Vec<Uuid>>) =
        match &filters.task_group_id {
            None => (None, None),
            Some(group_id) => {
                let tasks = group_tasks(
                    pool,
                    dag_id,
                    group_id,
                    &filters.logical_dates,
                    &filters.run_ids,
                    filters.map_index,
                )
                .await?;
                if tasks.is_empty() {
                    (Some(group_id.clone()), None)
                } else {
                    (None, Some(tasks.iter().map(|row| row.id).collect()))
                }
            }
        };
    let pairs: HashSet<(String, String)> = sqlx::query(sqlx::AssertSqlSafe(
        format!(
            "select distinct ti.run_id, ti.task_id from task_instance ti \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where ti.dag_id = $1 and ti.working_set \
            and ($6::text is null or (ti.task_id = $6 and {{PUBLIC}} = -1)) \
            and ($7::uuid[] is null or ti.id = any($7)) \
            and ti.region_id <> '00000000-0000-0000-0000-000000000000' \
          {COORDINATES}"
        )
        .replace("{PUBLIC}", PUBLIC_INDEX),
    ))
    .bind(dag_id)
    .bind(filters.map_index)
    .bind(&filters.task_ids)
    .bind(&filters.logical_dates)
    .bind(&filters.run_ids)
    .bind(&group_task_id)
    .bind(&group_ids)
    .fetch_all(pool)
    .await?
    .iter()
    .map(|row| Ok((row.try_get("run_id")?, row.try_get("task_id")?)))
    .collect::<Result<_, sqlx::Error>>()?;
    let superseded = Resolver::new(pool).superseded(dag_id, &pairs).await?;
    let superseded: Option<Vec<Uuid>> =
        (!superseded.is_empty()).then(|| superseded.into_iter().collect());
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
        format!(
            "select count(*) from task_instance ti \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where ti.dag_id = $1 and ti.working_set \
            and ($6::text is null or (ti.task_id = $6 and {{PUBLIC}} = -1)) \
            and ($7::uuid[] is null or ti.id = any($7)) \
            and ($8::uuid[] is null or ti.id <> all($8)) \
            and (case when $9::bool \
                      then (ti.state is null or ($10::text[] is not null and ti.state = any($10))) \
                      else ($10::text[] is null or ti.state = any($10)) end) \
          {COORDINATES}"
        )
        .replace("{PUBLIC}", PUBLIC_INDEX),
    ))
    .bind(dag_id)
    .bind(filters.map_index)
    .bind(&filters.task_ids)
    .bind(&filters.logical_dates)
    .bind(&filters.run_ids)
    .bind(&group_task_id)
    .bind(&group_ids)
    .bind(&superseded)
    .bind(null_state)
    .bind(&states)
    .fetch_one(pool)
    .await?;
    Ok(count)
}

/// `GET /execution/task-instances/states` (`get_task_instance_states`).
pub async fn states(
    pool: &PgPool,
    dag_id: &str,
    filters: &Filters,
) -> Result<Value, ExecutionError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(
        format!(
            "select ti.id, ti.run_id, ti.task_id, ti.state, ti.region_id, ti.region_index, \
                ti.dag_version_id, {{PUBLIC}} as slot \
           from task_instance ti \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where ti.dag_id = $1 and ti.working_set {COORDINATES}"
        )
        .replace("{PUBLIC}", PUBLIC_INDEX),
    ))
    .bind(dag_id)
    .bind(filters.map_index)
    .bind(&filters.task_ids)
    .bind(&filters.logical_dates)
    .bind(&filters.run_ids)
    .fetch_all(pool)
    .await?;
    let mut results: Vec<TiRow> = parse_rows(&rows)?;
    if let Some(group_id) = &filters.task_group_id {
        let tasks = group_tasks(
            pool,
            dag_id,
            group_id,
            &filters.logical_dates,
            &filters.run_ids,
            filters.map_index,
        )
        .await?;
        let ids: Vec<Uuid> = tasks.iter().map(|row| row.id).collect();
        let group_rows = sqlx::query(sqlx::AssertSqlSafe(
            "select ti.id, ti.run_id, ti.task_id, ti.state, ti.region_id, ti.region_index, \
                    ti.dag_version_id, {PUBLIC} as slot \
               from task_instance ti \
              where ti.working_set and ti.id = any($1::uuid[]) \
                and ($2::int is null or {PUBLIC} = $2)"
                .replace("{PUBLIC}", PUBLIC_INDEX),
        ))
        .bind(&ids)
        .bind(filters.map_index)
        .fetch_all(pool)
        .await?;
        let group_results = parse_rows(&group_rows)?;
        if filters.task_ids.is_some() {
            results.extend(group_results);
        } else {
            results = group_results;
        }
    }
    let pairs: HashSet<(String, String)> = results
        .iter()
        .filter(|row| row.region_id != SENTINEL)
        .map(|row| (row.run_id.clone(), row.task_id.clone()))
        .collect();
    let superseded = Resolver::new(pool).superseded(dag_id, &pairs).await?;
    let mut runs: Map<String, Value> = Map::new();
    for row in results {
        if superseded.contains(&row.id) {
            continue;
        }
        let key = if row.slot < 0 {
            row.task_id.clone()
        } else {
            format!("{}_{}", row.task_id, row.slot)
        };
        let entry = runs
            .entry(row.run_id)
            .or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(tasks) = entry {
            tasks.insert(key, row.state.map_or(Value::Null, Value::String));
        }
    }
    Ok(json!({ "task_states": runs }))
}

fn parse_rows(rows: &[sqlx::postgres::PgRow]) -> Result<Vec<TiRow>, ExecutionError> {
    rows.iter()
        .map(|row| {
            Ok(TiRow {
                id: row.try_get("id")?,
                run_id: row.try_get("run_id")?,
                task_id: row.try_get("task_id")?,
                state: row.try_get("state")?,
                dag_version_id: row.try_get("dag_version_id")?,
                region_id: row.try_get("region_id")?,
                region_index: row.try_get("region_index")?,
                slot: row.try_get("slot")?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()
        .map_err(Into::into)
}

/// `GET /execution/task-instances/breadcrumbs` (`get_task_instance_breadcrumbs`).
pub async fn breadcrumbs(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Value, ExecutionError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(
        "select ti.task_id, {PUBLIC} as map_index, ti.state, ti.operator, ti.duration, \
                ti.region_id, ti.region_index \
           from task_instance ti \
          where ti.working_set and ti.dag_id = $1 and ti.run_id = $2 \
            and ti.state = any($3::text[]) \
          order by ti.task_id, {PUBLIC}, ti.region_id, ti.region_index"
            .replace("{PUBLIC}", PUBLIC_INDEX),
    ))
    .bind(dag_id)
    .bind(run_id)
    .bind(["success", "failed", "skipped", "upstream_failed", "removed"])
    .fetch_all(pool)
    .await?;
    let breadcrumbs: Vec<Value> = rows
        .iter()
        .map(|row| {
            let mut crumb = json!({
                "task_id": row.try_get::<String, _>("task_id")?,
                "map_index": row.try_get::<i32, _>("map_index")?,
                "state": row.try_get::<Option<String>, _>("state")?,
                "operator": row.try_get::<Option<String>, _>("operator")?,
                "duration": row.try_get::<Option<f64>, _>("duration")?,
            });
            let region_id: Uuid = row.try_get("region_id")?;
            if region_id != SENTINEL {
                crumb["region_id"] = json!(region_id.to_string());
                crumb["region_index"] = json!(row.try_get::<i32, _>("region_index")?);
            }
            Ok(crumb)
        })
        .collect::<Result<Vec<Value>, sqlx::Error>>()?;
    Ok(json!({ "breadcrumbs": breadcrumbs }))
}

/// One candidate row of the previous-TI walk.
#[derive(Debug, Clone)]
struct PreviousRow {
    row: TiRow,
    dag_id: String,
    logical_date: Option<DateTime<Utc>>,
    start_date: Option<DateTime<Utc>>,
    end_date: Option<DateTime<Utc>>,
    try_number: i32,
    duration: Option<f64>,
}

#[expect(clippy::too_many_arguments)]
async fn previous_candidates(
    pool: &PgPool,
    dag_id: &str,
    task_id: &str,
    map_index: i32,
    state: Option<&str>,
    before: Option<DateTime<Utc>>,
    region_index: Option<i32>,
    regional_only: bool,
    run_id: Option<&str>,
    limit: Option<i64>,
) -> Result<Vec<PreviousRow>, ExecutionError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(
        "select ti.id, ti.dag_id, ti.run_id, ti.task_id, ti.state, ti.region_id, ti.region_index, \
                ti.dag_version_id, {PUBLIC} as slot, dr.logical_date, ti.start_date, ti.end_date, \
                ti.try_number, ti.duration \
           from task_instance ti \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where ti.working_set is true and ti.dag_id = $1 and ti.task_id = $2 \
            and $3::int is not null and {PUBLIC} = $3 \
            and ($4::text is null or ti.state = $4) \
            and ($5::timestamptz is null or dr.logical_date < $5) \
            and ($6::int is null or ti.region_index = $6) \
            and (not $7::bool or ti.region_id <> '00000000-0000-0000-0000-000000000000') \
            and ($8::text is null or ti.run_id = $8) \
          order by dr.logical_date desc, ti.region_index desc \
          limit $9"
            .replace("{PUBLIC}", PUBLIC_INDEX),
    ))
    .bind(dag_id)
    .bind(task_id)
    .bind(map_index)
    .bind(state)
    .bind(before)
    .bind(region_index)
    .bind(regional_only)
    .bind(run_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(PreviousRow {
                row: TiRow {
                    id: row.try_get("id")?,
                    run_id: row.try_get("run_id")?,
                    task_id: row.try_get("task_id")?,
                    state: row.try_get("state")?,
                    dag_version_id: row.try_get("dag_version_id")?,
                    region_id: row.try_get("region_id")?,
                    region_index: row.try_get("region_index")?,
                    slot: row.try_get("slot")?,
                },
                dag_id: row.try_get("dag_id")?,
                logical_date: row.try_get("logical_date")?,
                start_date: row.try_get("start_date")?,
                end_date: row.try_get("end_date")?,
                try_number: row.try_get("try_number")?,
                duration: row.try_get("duration")?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()
        .map_err(Into::into)
}

fn parse_previous_rows(rows: &[sqlx::postgres::PgRow]) -> Result<Vec<PreviousRow>, ExecutionError> {
    rows.iter()
        .map(|row| {
            Ok(PreviousRow {
                row: TiRow {
                    id: row.try_get("id")?,
                    run_id: row.try_get("run_id")?,
                    task_id: row.try_get("task_id")?,
                    state: row.try_get("state")?,
                    dag_version_id: row.try_get("dag_version_id")?,
                    region_id: row.try_get("region_id")?,
                    region_index: row.try_get("region_index")?,
                    slot: row.try_get("slot")?,
                },
                dag_id: row.try_get("dag_id")?,
                logical_date: row.try_get("logical_date")?,
                start_date: row.try_get("start_date")?,
                end_date: row.try_get("end_date")?,
                try_number: row.try_get("try_number")?,
                duration: row.try_get("duration")?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()
        .map_err(Into::into)
}

async fn load_previous_row(pool: &PgPool, id: Uuid) -> Result<Option<PreviousRow>, ExecutionError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(
        "select ti.id, ti.dag_id, ti.run_id, ti.task_id, ti.state, ti.region_id, ti.region_index, \
                ti.dag_version_id, {PUBLIC} as slot, dr.logical_date, ti.start_date, ti.end_date, \
                ti.try_number, ti.duration \
           from task_instance ti \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where ti.id = $1 and ti.working_set is true"
            .replace("{PUBLIC}", PUBLIC_INDEX),
    ))
    .bind(id)
    .fetch_all(pool)
    .await?;
    Ok(parse_previous_rows(&rows)?.pop())
}

/// `GET /execution/task-instances/previous/{dag_id}/{task_id}` (`get_previous_task_instance`).
pub async fn previous(
    pool: &PgPool,
    dag_id: &str,
    task_id: &str,
    logical_date: Option<DateTime<Utc>>,
    map_index: i32,
    state: Option<&str>,
    requester: Option<Uuid>,
) -> Result<Value, ExecutionError> {
    let mut resolver = Resolver::new(pool);
    let mut before = logical_date;
    let mut iterations: Option<Vec<(String, i32)>> = None;
    let mut requester_row: Option<PreviousRow> = None;
    let found = loop {
        let mut candidates = previous_candidates(
            pool,
            dag_id,
            task_id,
            map_index,
            state,
            before,
            None,
            false,
            None,
            Some(1),
        )
        .await?;
        let Some(candidate) = candidates.pop() else {
            return Ok(Value::Null);
        };
        if candidate.row.region_id == SENTINEL {
            break candidate;
        }
        if iterations.is_none() {
            requester_row = match requester {
                Some(id) => load_previous_row(pool, id).await?,
                None => None,
            };
            iterations = Some(match &requester_row {
                Some(row)
                    if (row.dag_id.as_str(), row.row.task_id.as_str()) == (dag_id, task_id) =>
                {
                    resolver.loop_iterations(dag_id, &row.row).await?
                }
                _ => Vec::new(),
            });
        }
        let current_iterations = iterations.clone().unwrap_or_default();
        if !current_iterations.is_empty() {
            let narrowed = match &requester_row {
                Some(row) => !resolver
                    .task_info(row.row.dag_version_id, &row.row.task_id)
                    .await?
                    .is_some_and(|info| info.mapped),
                None => false,
            };
            let region_index = narrowed
                .then(|| current_iterations.last().map(|(_, iteration)| *iteration))
                .flatten();
            let rows = previous_candidates(
                pool,
                dag_id,
                task_id,
                map_index,
                state,
                before,
                region_index,
                narrowed,
                None,
                Some(500),
            )
            .await?;
            let mut matched = None;
            for row in rows {
                let row_iterations = match resolver.loop_iterations(dag_id, &row.row).await {
                    Ok(iterations) => iterations,
                    Err(ExecutionError::Internal(_)) => Vec::new(),
                    Err(error) => return Err(error),
                };
                if row_iterations == current_iterations {
                    matched = Some(row);
                    break;
                }
            }
            match matched {
                Some(row) => break row,
                None => return Ok(Value::Null),
            }
        }
        let single: HashSet<(String, String)> =
            HashSet::from([(candidate.row.run_id.clone(), task_id.to_string())]);
        let superseded = resolver.superseded(dag_id, &single).await?;
        if !superseded.contains(&candidate.row.id) {
            break candidate;
        }
        let run_rows = previous_candidates(
            pool,
            dag_id,
            task_id,
            map_index,
            state,
            None,
            None,
            false,
            Some(&candidate.row.run_id),
            None,
        )
        .await?;
        match run_rows
            .iter()
            .find(|row| !superseded.contains(&row.row.id))
        {
            Some(row) => break row.clone(),
            None => {
                before = candidate.logical_date;
                if before.is_none() {
                    return Ok(Value::Null);
                }
            }
        }
    };

    let mut body = Map::new();
    body.insert("task_id".into(), json!(found.row.task_id));
    body.insert("dag_id".into(), json!(found.dag_id));
    body.insert("run_id".into(), json!(found.row.run_id));
    body.insert(
        "logical_date".into(),
        crate::port::isoformat_utc(found.logical_date),
    );
    body.insert(
        "start_date".into(),
        crate::port::isoformat_utc(found.start_date),
    );
    body.insert(
        "end_date".into(),
        crate::port::isoformat_utc(found.end_date),
    );
    body.insert(
        "state".into(),
        found.row.state.map_or(Value::Null, Value::String),
    );
    body.insert("try_number".into(), json!(found.try_number));
    body.insert("map_index".into(), json!(found.row.slot));
    if found.row.region_id != SENTINEL {
        body.insert("region_id".into(), json!(found.row.region_id.to_string()));
        body.insert("region_index".into(), json!(found.row.region_index));
    }
    body.insert("duration".into(), json!(found.duration));
    Ok(Value::Object(body))
}

#[cfg(test)]
#[rustfmt::skip]
mod tests {
    use super::*;

    fn region(node: &str, parent: Option<(Uuid, i32)>, fork: Option<Uuid>) -> Region {
        Region {
            node_id: node.into(),
            parent_region_id: parent.map(|p| p.0),
            parent_region_index: parent.map(|p| p.1),
            forked_from_region_id: fork,
        }
    }

    #[test]
    fn group_ids_are_prefixed_like_the_serialized_task_group() {
        let root = json!({"task_group": {"_group_id": null, "prefix_group_id": true, "children": {
            "outer": ["taskgroup", {"_group_id": "outer", "prefix_group_id": true, "children": {
                "a": ["operator", "outer.a"],
                "inner": ["taskgroup", {"_group_id": "inner", "prefix_group_id": true, "children": {
                    "b": ["operator", "outer.inner.b"]}}]}}],
            "plain": ["taskgroup", {"_group_id": "plain", "prefix_group_id": false, "children": {
                "c": ["operator", "plain.c"]}}]}}});
        let groups = group_dict(&root);
        assert!(groups.contains_key("outer"));
        assert!(groups.contains_key("outer.inner"));
        assert!(groups.contains_key("plain"));
        let mut tasks = group_task_ids(&groups["outer"]);
        tasks.sort();
        assert_eq!(tasks, ["outer.a", "outer.inner.b"]);
    }

    #[test]
    fn the_enclosing_loop_is_the_innermost_one() {
        let root = json!({"task_group": {"_group_id": null, "prefix_group_id": true, "children": {
            "body": ["taskgroup", {"_group_id": "body", "prefix_group_id": true,
                "loop": {"max_iterations": 3}, "children": {
                    "work": ["operator", "body.work"]}}]}}});
        assert_eq!(enclosing_loop(&root, "body.work").as_deref(), Some("body"));
        assert_eq!(enclosing_loop(&root, "other"), None);
    }

    #[test]
    fn a_loop_pass_is_found_through_nested_parents_and_forks() {
        let original = Uuid::from_u128(1);
        let fork = Uuid::from_u128(2);
        let nested = Uuid::from_u128(3);
        let regions = HashMap::from([
            (original, region("body", None, None)),
            (fork, region("body", None, Some(original))),
            (nested, region("body.work", Some((fork, 3)), None)),
        ]);
        assert_eq!(loop_position(&regions, nested, 0, "body").unwrap(), Some((original, 3)));
        assert_eq!(loop_position(&regions, original, 1, "body").unwrap(), Some((original, 1)));
        assert_eq!(loop_position(&regions, nested, 0, "other").unwrap(), None);
    }

    #[test]
    fn a_public_index_keeps_a_tasks_own_expansion_only() {
        assert!(PUBLIC_INDEX.contains("r.node_id = ti.task_id"));
    }
}
