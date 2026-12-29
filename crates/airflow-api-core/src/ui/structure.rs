//! Native `GET /ui/structure/structure_data`: the DAG graph nodes and edges.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/structure.py` (query surface and
//!   `partial_subset` call);
//! - `.../core_api/services/ui/task_group.py` (`task_group_to_dict`, loop metadata, ui colors);
//! - `airflow-core/src/airflow/utils/dag_edges.py` (the join-node edge rewrite);
//! - `airflow-core/src/airflow/serialization/definitions/dag.py` (`partial_subset`) and
//!   `.../taskgroup.py` (`upstream_join_id`, roots/leaves).
//!
//! The build is pure: [`structure_from_dag`] takes the `data->'dag'` document of a
//! `serialized_dag` row, so the reference fixtures can be replayed without a database. The
//! database wrapper resolves the latest `dag_version` (or `version_number`) and returns 404 with
//! the FastAPI messages.
//!
//! Faithfulness notes:
//! - Only `downstream_task_ids` are stored in the serialized Dag; upstream edges are rebuilt in
//!   [`super::grid::task_metas`], so the upstream walk, the subgraph filter and the topological
//!   sort see the whole graph.
//! - The setup/teardown extras of `partial_subset` (the sibling setup/teardown tasks it keeps
//!   around a subset) are not added: the grid port documents the same stand-in.
//! - A cycle keeps the remaining children in their serialized order, matching the intent of
//!   `_sort_cyclic_projection` without its pass numbering.

use std::collections::{BTreeMap, BTreeSet};

use airflow_ui_api::dto::structure::{GraphEdge, GraphNode, GraphStructure, NodeType};
use airflow_ui_api::query::parse_bool;
use serde_json::Value;
use sqlx::{PgPool, Row};

use super::grid::{TaskMeta, group_label, short_task_id, task_metas};
use crate::error::ApiError;

/// One parsed `/ui/structure/structure_data` query.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StructureQuery {
    pub include_upstream: bool,
    pub include_downstream: bool,
    pub depth: Option<i64>,
    pub root: Option<String>,
    pub version_number: Option<i64>,
}

impl StructureQuery {
    /// Parses the FastAPI query contract. Unknown keys are ignored like FastAPI; an invalid
    /// boolean or integer answers the pydantic 422 body.
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let mut parsed = Self::default();
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            let value = value.into_owned();
            match key.as_ref() {
                "include_upstream" => {
                    parsed.include_upstream = bool_param("include_upstream", &value)?;
                }
                "include_downstream" => {
                    parsed.include_downstream = bool_param("include_downstream", &value)?;
                }
                "depth" => parsed.depth = Some(int_param("depth", &value)?),
                "root" => parsed.root = (!value.is_empty()).then_some(value),
                "version_number" => {
                    parsed.version_number = Some(int_param("version_number", &value)?);
                }
                _ => {}
            }
        }
        Ok(parsed)
    }
}

fn bool_param(field: &str, value: &str) -> Result<bool, ApiError> {
    parse_bool(value).ok_or_else(|| ApiError::Invalid {
        field: field.to_string(),
        input: value.to_string(),
        message: "Input should be a valid boolean, unable to interpret input".to_string(),
        kind: "bool_parsing",
    })
}

fn int_param(field: &str, value: &str) -> Result<i64, ApiError> {
    value.parse().map_err(|_| ApiError::Invalid {
        field: field.to_string(),
        input: value.to_string(),
        message: "Input should be a valid integer, unable to parse string as an integer"
            .to_string(),
        kind: "int_parsing",
    })
}

/// `GET /ui/structure/structure_data` against the serialized Dag of one version.
pub async fn structure_data(
    pool: &PgPool,
    dag_id: &str,
    query: &StructureQuery,
) -> Result<GraphStructure, ApiError> {
    let dag: Value = match query.version_number {
        Some(version) => {
            let row = sqlx::query(
                "select sd.data->'dag' as dag, sd.data_compressed from serialized_dag sd \
                 join dag_version v on v.id = sd.dag_version_id \
                 where sd.dag_id = $1 and v.version_number = $2 \
                 order by sd.created_at desc limit 1",
            )
            .bind(dag_id)
            .bind(version)
            .fetch_optional(pool)
            .await
            .map_err(internal)?;
            let Some(row) = row else {
                return Err(not_found(format!(
                    "Dag with id {dag_id} and version number {version} was not found"
                )));
            };
            airflow_db::serialized_row_dag(&row).map_err(internal)?
        }
        None => {
            let row = sqlx::query(
                "select sd.data->'dag' as dag, sd.data_compressed from serialized_dag sd \
                 join dag_version v on v.id = sd.dag_version_id \
                 where sd.dag_id = $1 \
                 order by v.version_number desc, sd.created_at desc limit 1",
            )
            .bind(dag_id)
            .fetch_optional(pool)
            .await
            .map_err(internal)?;
            let Some(row) = row else {
                return Err(not_found(format!("Dag with id {dag_id} was not found")));
            };
            airflow_db::serialized_row_dag(&row).map_err(internal)?
        }
    };
    let order = airflow_config::get("api", "grid_view_sorting_order")
        .unwrap_or_else(|| "topological".to_string());
    Ok(structure_from_dag(&dag, query, &order))
}

/// Convenience wrapper that opens the process pool, like the other BFF entry points.
pub async fn structure_data_native(
    dag_id: &str,
    query: &StructureQuery,
) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let structure = structure_data(pool, dag_id, query).await?;
    serde_json::to_string(&structure).map_err(|error| ApiError::Internal(error.to_string()))
}

/// Builds the structure response from the `data->'dag'` document.
///
/// `order` is `[api] grid_view_sorting_order`; the top level is always topological, matching
/// `structure.py`'s `dag.task_group.topological_sort()`.
pub fn structure_from_dag(dag: &Value, query: &StructureQuery, order: &str) -> GraphStructure {
    let metas = task_metas(dag);
    let Some(root_value) = dag.get("task_group") else {
        return GraphStructure::default();
    };
    let mut root = parse_group(root_value, None, false, &metas);
    sort_serialized_children(&mut root);
    sort_children(&mut root, &metas, order, true);

    let keep: BTreeSet<String> = match query.root.as_deref() {
        Some(root_id) => subset_keep(&metas, root_id, query),
        None => metas.keys().cloned().collect(),
    };
    if query.root.is_some() {
        root = prune_group(&root, &keep);
        let mut group_ids = BTreeSet::new();
        collect_group_ids(&root, &mut group_ids);
        intersect_dependencies(&mut root, &group_ids, &keep);
    }
    let nodes = build_children(&root, &metas, false);
    let edges = build_edges(&root, &metas, &keep, dag.get("edge_info"));
    GraphStructure { nodes, edges }
}

fn internal(error: sqlx::Error) -> ApiError {
    ApiError::Internal(error.to_string())
}

fn not_found(message: String) -> ApiError {
    ApiError::Response {
        status: 404,
        message,
    }
}

/// The parsed task-group tree. `full_id` is `None` for the root group.
#[derive(Debug, Clone)]
struct GroupModel {
    full_id: Option<String>,
    label: String,
    tooltip: String,
    is_loop: bool,
    loop_max_iterations: Option<i64>,
    loop_exit_task_id: Option<String>,
    loop_exit_criteria_doc: Option<String>,
    is_mapped: bool,
    ui_color: String,
    ui_fgcolor: String,
    upstream_group_ids: BTreeSet<String>,
    downstream_group_ids: BTreeSet<String>,
    upstream_task_ids: BTreeSet<String>,
    downstream_task_ids: BTreeSet<String>,
    children: Vec<ChildModel>,
}

#[derive(Debug, Clone)]
enum ChildModel {
    Task(String),
    Group(Box<GroupModel>),
}

fn parse_group(
    value: &Value,
    full_id: Option<String>,
    parent_mapped: bool,
    metas: &BTreeMap<String, TaskMeta>,
) -> GroupModel {
    let own_mapped = value
        .get("is_mapped")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let inherited_mapped = parent_mapped || own_mapped;
    let prefix_group_id = value
        .get("prefix_group_id")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let loop_node = value.get("loop");
    let has_until = loop_node
        .and_then(|looped| looped.get("has_until"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let gate = loop_node
        .and_then(|looped| looped.get("gate_task_id"))
        .and_then(Value::as_str);
    let loop_exit_task_id = gate
        .filter(|gate| has_until && metas.contains_key(*gate))
        .map(str::to_string);
    let loop_exit_criteria_doc = loop_exit_task_id
        .as_deref()
        .and_then(|gate| metas.get(gate))
        .and_then(|meta| meta.doc_md.clone());

    let mut children = Vec::new();
    if let Some(map) = value.get("children").and_then(Value::as_object) {
        for (child_id, child) in map {
            let Some(kind) = child.get(0).and_then(Value::as_str) else {
                continue;
            };
            match kind {
                "operator" => children.push(ChildModel::Task(child_id.clone())),
                "taskgroup" => {
                    let Some(sub) = child.get(1) else {
                        continue;
                    };
                    let local = sub.get("_group_id").and_then(Value::as_str);
                    let child_full = match (full_id.as_deref(), local) {
                        (Some(parent), Some(local)) if !parent.is_empty() && prefix_group_id => {
                            Some(format!("{parent}.{local}"))
                        }
                        (_, Some(local)) => Some(local.to_string()),
                        _ => None,
                    };
                    children.push(ChildModel::Group(Box::new(parse_group(
                        sub,
                        child_full,
                        inherited_mapped,
                        metas,
                    ))));
                }
                _ => {}
            }
        }
    }

    GroupModel {
        label: group_label(value, full_id.as_deref().unwrap_or("")),
        tooltip: value
            .get("tooltip")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        is_loop: loop_node.is_some(),
        loop_max_iterations: loop_node
            .and_then(|looped| looped.get("max_iterations"))
            .and_then(Value::as_i64),
        loop_exit_task_id,
        loop_exit_criteria_doc,
        is_mapped: own_mapped,
        ui_color: value
            .get("ui_color")
            .and_then(Value::as_str)
            .unwrap_or("CornflowerBlue")
            .to_string(),
        ui_fgcolor: value
            .get("ui_fgcolor")
            .and_then(Value::as_str)
            .unwrap_or("#000")
            .to_string(),
        upstream_group_ids: string_set(value.get("upstream_group_ids")),
        downstream_group_ids: string_set(value.get("downstream_group_ids")),
        upstream_task_ids: string_set(value.get("upstream_task_ids")),
        downstream_task_ids: string_set(value.get("downstream_task_ids")),
        children,
        full_id,
    }
}

/// `deserialize_task_group` builds `children` from `sorted(encoded_group["children"].items())`,
/// so the serialized order the topological sweep sees is alphabetical by child id.
fn sort_serialized_children(group: &mut GroupModel) {
    group.children.sort_by_key(child_id);
    for child in &mut group.children {
        if let ChildModel::Group(child_group) = child {
            sort_serialized_children(child_group);
        }
    }
}

fn string_set(value: Option<&Value>) -> BTreeSet<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn child_id(child: &ChildModel) -> String {
    match child {
        ChildModel::Task(id) => id.clone(),
        ChildModel::Group(group) => group.full_id.clone().unwrap_or_default(),
    }
}

fn child_is_group(child: &ChildModel) -> bool {
    matches!(child, ChildModel::Group(_))
}

fn child_upstream_ids(child: &ChildModel, metas: &BTreeMap<String, TaskMeta>) -> Vec<String> {
    match child {
        ChildModel::Task(id) => metas
            .get(id)
            .map(|meta| meta.upstream.clone())
            .unwrap_or_default(),
        ChildModel::Group(group) => group
            .upstream_group_ids
            .iter()
            .chain(&group.upstream_task_ids)
            .cloned()
            .collect(),
    }
}

/// Sorts every group's children, deepest first. The top level is always topological
/// (`structure.py`); nested groups honour `[api] grid_view_sorting_order`.
fn sort_children(
    group: &mut GroupModel,
    metas: &BTreeMap<String, TaskMeta>,
    order: &str,
    top_level: bool,
) {
    for child in &mut group.children {
        if let ChildModel::Group(child_group) = child {
            sort_children(child_group, metas, order, false);
        }
    }
    if top_level || order == "topological" {
        topological_sort(&mut group.children, metas);
    } else {
        group.children.sort_by(|left, right| {
            (!child_is_group(left), child_id(left)).cmp(&(!child_is_group(right), child_id(right)))
        });
    }
}

/// `SerializedTaskGroup.topological_sort`: a child follows its upstream siblings. Siblings that
/// are ready in the same sweep keep their serialized order.
fn topological_sort(children: &mut Vec<ChildModel>, metas: &BTreeMap<String, TaskMeta>) {
    let ids: Vec<String> = children.iter().map(child_id).collect();
    let mut projected: Vec<Vec<usize>> = vec![Vec::new(); children.len()];
    for (index, child) in children.iter().enumerate() {
        let mut dependencies = BTreeSet::new();
        for dependency in child_upstream_ids(child, metas) {
            if let Some(target) = ids.iter().position(|id| *id == dependency) {
                if target != index {
                    dependencies.insert(target);
                }
                continue;
            }
            for (target, candidate) in children.iter().enumerate() {
                let ChildModel::Group(group) = candidate else {
                    continue;
                };
                let group_id = group.full_id.as_deref().unwrap_or_default();
                if dependency == group_id || dependency.starts_with(&format!("{group_id}.")) {
                    if target != index {
                        dependencies.insert(target);
                    }
                    break;
                }
            }
        }
        projected[index] = dependencies.into_iter().collect();
    }

    let mut emitted = vec![false; projected.len()];
    let mut order = Vec::with_capacity(children.len());
    let mut pending = Vec::new();
    for index in 0..children.len() {
        if projected[index]
            .iter()
            .all(|dependency| emitted[*dependency])
        {
            emitted[index] = true;
            order.push(index);
        } else {
            pending.push(index);
        }
    }
    while !pending.is_empty() {
        let previous_len = pending.len();
        let mut next = Vec::new();
        for index in std::mem::take(&mut pending) {
            if projected[index]
                .iter()
                .all(|dependency| emitted[*dependency])
            {
                emitted[index] = true;
                order.push(index);
            } else {
                next.push(index);
            }
        }
        if next.len() == previous_len {
            for index in next {
                if !emitted[index] {
                    emitted[index] = true;
                    order.push(index);
                }
            }
            break;
        }
        pending = next;
    }
    let mut slots: Vec<Option<ChildModel>> =
        std::mem::take(children).into_iter().map(Some).collect();
    for index in order {
        if let Some(child) = slots[index].take() {
            children.push(child);
        }
    }
}

fn prune_group(group: &GroupModel, keep: &BTreeSet<String>) -> GroupModel {
    let mut pruned = group.clone();
    pruned.children = group
        .children
        .iter()
        .filter_map(|child| match child {
            ChildModel::Task(id) => keep.contains(id).then(|| ChildModel::Task(id.clone())),
            ChildModel::Group(child_group) => {
                let child_group = prune_group(child_group, keep);
                (!child_group.children.is_empty())
                    .then_some(ChildModel::Group(Box::new(child_group)))
            }
        })
        .collect();
    pruned
}

fn collect_group_ids(group: &GroupModel, ids: &mut BTreeSet<String>) {
    if let Some(id) = &group.full_id {
        ids.insert(id.clone());
    }
    for child in &group.children {
        if let ChildModel::Group(child_group) = child {
            collect_group_ids(child_group, ids);
        }
    }
}

fn intersect_dependencies(
    group: &mut GroupModel,
    group_ids: &BTreeSet<String>,
    keep: &BTreeSet<String>,
) {
    group.upstream_group_ids.retain(|id| group_ids.contains(id));
    group
        .downstream_group_ids
        .retain(|id| group_ids.contains(id));
    group.upstream_task_ids.retain(|id| keep.contains(id));
    group.downstream_task_ids.retain(|id| keep.contains(id));
    for child in &mut group.children {
        if let ChildModel::Group(child_group) = child {
            intersect_dependencies(child_group, group_ids, keep);
        }
    }
}

/// The ids kept by `partial_subset(task_ids=root, ...)`.
///
/// A string `task_ids` matches every task whose id contains it, so a group id selects its whole
/// subtree (task ids are prefixed with the group id).
fn subset_keep(
    metas: &BTreeMap<String, TaskMeta>,
    root: &str,
    query: &StructureQuery,
) -> BTreeSet<String> {
    let seed: BTreeSet<String> = metas
        .keys()
        .filter(|task_id| task_id.contains(root))
        .cloned()
        .collect();
    let mut keep = seed.clone();
    if query.include_upstream {
        walk_dependencies(
            &seed,
            |task_id| {
                metas
                    .get(task_id)
                    .map(|meta| meta.upstream.clone())
                    .unwrap_or_default()
            },
            query.depth,
            &mut keep,
        );
    }
    if query.include_downstream {
        walk_dependencies(
            &seed,
            |task_id| {
                metas
                    .get(task_id)
                    .map(|meta| meta.downstream.clone())
                    .unwrap_or_default()
            },
            query.depth,
            &mut keep,
        );
    }
    keep
}

fn walk_dependencies(
    seeds: &BTreeSet<String>,
    next: impl Fn(&str) -> Vec<String>,
    depth: Option<i64>,
    keep: &mut BTreeSet<String>,
) {
    let mut queue: Vec<(String, i64)> = seeds.iter().map(|id| (id.clone(), 0)).collect();
    while let Some((task_id, level)) = queue.pop() {
        if depth.is_some_and(|limit| level >= limit) {
            continue;
        }
        for dependency in next(&task_id) {
            if keep.insert(dependency.clone()) {
                queue.push((dependency, level + 1));
            }
        }
    }
}

fn build_children(
    group: &GroupModel,
    metas: &BTreeMap<String, TaskMeta>,
    parent_mapped: bool,
) -> Vec<GraphNode> {
    group
        .children
        .iter()
        .map(|child| match child {
            ChildModel::Task(id) => task_node(id, metas, parent_mapped),
            ChildModel::Group(child_group) => group_node(child_group, metas, parent_mapped),
        })
        .collect()
}

fn task_node(task_id: &str, metas: &BTreeMap<String, TaskMeta>, parent_mapped: bool) -> GraphNode {
    let Some(meta) = metas.get(task_id) else {
        return GraphNode::new(task_id, short_task_id(task_id), NodeType::Task);
    };
    GraphNode {
        id: task_id.to_string(),
        label: meta.display_name.clone(),
        node_type: NodeType::Task,
        is_mapped: (meta.is_mapped || parent_mapped).then_some(true),
        setup_teardown_type: meta.setup_teardown,
        operator: Some(meta.operator.clone()),
        ui_color: Some(meta.ui_color.clone().unwrap_or_else(|| "#fff".to_string())),
        ui_fgcolor: Some(
            meta.ui_fgcolor
                .clone()
                .unwrap_or_else(|| "#000".to_string()),
        ),
        ..GraphNode::default()
    }
}

fn group_node(
    group: &GroupModel,
    metas: &BTreeMap<String, TaskMeta>,
    parent_mapped: bool,
) -> GraphNode {
    let mut children = build_children(group, metas, parent_mapped || group.is_mapped);
    let id = group.full_id.clone().unwrap_or_default();
    if !group.upstream_group_ids.is_empty() || !group.upstream_task_ids.is_empty() {
        children.push(join_node(format!("{id}.upstream_join_id")));
    }
    if !group.downstream_group_ids.is_empty() || !group.downstream_task_ids.is_empty() {
        children.push(join_node(format!("{id}.downstream_join_id")));
    }
    GraphNode {
        id,
        label: group.label.clone(),
        node_type: NodeType::Task,
        children: Some(children),
        is_mapped: Some(group.is_mapped),
        is_loop: group.is_loop.then_some(true),
        loop_max_iterations: group.loop_max_iterations,
        loop_exit_task_id: group.loop_exit_task_id.clone(),
        loop_exit_criteria_doc: group.loop_exit_criteria_doc.clone(),
        tooltip: Some(group.tooltip.clone()),
        ui_color: Some(group.ui_color.clone()),
        ui_fgcolor: Some(group.ui_fgcolor.clone()),
        ..GraphNode::default()
    }
}

fn join_node(id: String) -> GraphNode {
    GraphNode {
        id,
        label: String::new(),
        node_type: NodeType::Join,
        ..GraphNode::default()
    }
}

#[derive(Debug, Default)]
struct GroupInfo {
    roots: Vec<String>,
    leaves: Vec<String>,
    downstream_group_ids: BTreeSet<String>,
    upstream_task_ids: BTreeSet<String>,
    downstream_task_ids: BTreeSet<String>,
}

fn build_edges(
    root: &GroupModel,
    metas: &BTreeMap<String, TaskMeta>,
    keep: &BTreeSet<String>,
    edge_info: Option<&Value>,
) -> Vec<GraphEdge> {
    let mut groups: BTreeMap<String, GroupInfo> = BTreeMap::new();
    collect_group_infos(root, metas, &mut groups);

    let mut edges: BTreeSet<(String, String)> = BTreeSet::new();
    let mut skipped: BTreeSet<(String, String)> = BTreeSet::new();
    let mut setup_teardown: BTreeSet<(String, String)> = BTreeSet::new();

    for (group_id, info) in &groups {
        let downstream_join = join_id(group_id, "downstream");
        let upstream_join = join_id(group_id, "upstream");
        for target_id in &info.downstream_group_ids {
            let Some(target) = groups.get(target_id) else {
                continue;
            };
            let target_upstream_join = join_id(target_id, "upstream");
            edges.insert((downstream_join.clone(), target_upstream_join.clone()));
            for leaf in &info.leaves {
                edges.insert((leaf.clone(), downstream_join.clone()));
                for root in &target.roots {
                    skipped.insert((leaf.clone(), root.clone()));
                }
                skipped.insert((leaf.clone(), target_upstream_join.clone()));
            }
            for root in &target.roots {
                edges.insert((target_upstream_join.clone(), root.clone()));
                skipped.insert((downstream_join.clone(), root.clone()));
            }
        }
        for target_id in &info.downstream_task_ids {
            edges.insert((downstream_join.clone(), target_id.clone()));
            for leaf in &info.leaves {
                edges.insert((leaf.clone(), downstream_join.clone()));
                skipped.insert((leaf.clone(), target_id.clone()));
            }
        }
        for source_id in &info.upstream_task_ids {
            edges.insert((source_id.clone(), upstream_join.clone()));
            for root in &info.roots {
                edges.insert((upstream_join.clone(), root.clone()));
                skipped.insert((source_id.clone(), root.clone()));
            }
        }
    }

    for (task_id, meta) in metas {
        if !keep.contains(task_id) {
            continue;
        }
        for downstream in &meta.downstream {
            if !keep.contains(downstream) {
                continue;
            }
            edges.insert((task_id.clone(), downstream.clone()));
            if meta.is_setup
                && metas
                    .get(downstream)
                    .is_some_and(|target| target.is_teardown)
            {
                setup_teardown.insert((task_id.clone(), downstream.clone()));
            }
        }
    }

    edges
        .difference(&skipped)
        .map(|(source_id, target_id)| {
            let label = edge_info
                .and_then(|info| info.get(source_id))
                .and_then(|targets| targets.get(target_id))
                .and_then(|info| info.get("label"))
                .and_then(Value::as_str)
                .map(str::to_string);
            GraphEdge {
                source_id: source_id.clone(),
                target_id: target_id.clone(),
                is_setup_teardown: setup_teardown
                    .contains(&(source_id.clone(), target_id.clone()))
                    .then_some(true),
                label,
                ..GraphEdge::default()
            }
        })
        .collect()
}

fn join_id(group_id: &str, direction: &str) -> String {
    format!("{group_id}.{direction}_join_id")
}

fn collect_group_infos(
    group: &GroupModel,
    metas: &BTreeMap<String, TaskMeta>,
    infos: &mut BTreeMap<String, GroupInfo>,
) {
    if let Some(group_id) = &group.full_id {
        let mut task_ids = BTreeSet::new();
        collect_task_ids(group, &mut task_ids);
        infos.insert(
            group_id.clone(),
            GroupInfo {
                roots: group_roots(&task_ids, metas),
                leaves: group_leaves(&task_ids, metas),
                downstream_group_ids: group.downstream_group_ids.clone(),
                upstream_task_ids: group.upstream_task_ids.clone(),
                downstream_task_ids: group.downstream_task_ids.clone(),
            },
        );
    }
    for child in &group.children {
        if let ChildModel::Group(child_group) = child {
            collect_group_infos(child_group, metas, infos);
        }
    }
}

fn collect_task_ids(group: &GroupModel, ids: &mut BTreeSet<String>) {
    for child in &group.children {
        match child {
            ChildModel::Task(id) => {
                ids.insert(id.clone());
            }
            ChildModel::Group(child_group) => collect_task_ids(child_group, ids),
        }
    }
}

fn group_roots(task_ids: &BTreeSet<String>, metas: &BTreeMap<String, TaskMeta>) -> Vec<String> {
    task_ids
        .iter()
        .filter(|task_id| {
            metas.get(*task_id).is_none_or(|meta| {
                meta.upstream
                    .iter()
                    .all(|upstream| !task_ids.contains(upstream))
            })
        })
        .cloned()
        .collect()
}

/// `get_leaves` without the setup/teardown path that only exists when a teardown is itself a
/// leaf. The recursive walk is the reference's `recurse_for_first_non_teardown`.
fn group_leaves(task_ids: &BTreeSet<String>, metas: &BTreeMap<String, TaskMeta>) -> Vec<String> {
    let mut leaves = BTreeSet::new();
    for task_id in task_ids {
        let Some(meta) = metas.get(task_id) else {
            continue;
        };
        if meta
            .downstream
            .iter()
            .all(|downstream| !task_ids.contains(downstream))
        {
            if !meta.is_teardown {
                leaves.insert(task_id.clone());
            } else {
                teardown_leaves(task_id, task_ids, metas, &mut leaves);
            }
        }
    }
    leaves.into_iter().collect()
}

fn teardown_leaves(
    task_id: &str,
    task_ids: &BTreeSet<String>,
    metas: &BTreeMap<String, TaskMeta>,
    leaves: &mut BTreeSet<String>,
) {
    let Some(meta) = metas.get(task_id) else {
        return;
    };
    for upstream in &meta.upstream {
        if !task_ids.contains(upstream) {
            continue;
        }
        let Some(upstream_meta) = metas.get(upstream) else {
            continue;
        };
        if upstream_meta.is_teardown {
            teardown_leaves(upstream, task_ids, metas, leaves);
        } else if meta.is_teardown && upstream_meta.is_setup {
            continue;
        } else if !upstream_meta.downstream.iter().any(|downstream| {
            downstream != task_id
                && task_ids.contains(downstream)
                && metas
                    .get(downstream)
                    .is_some_and(|downstream_meta| !downstream_meta.is_teardown)
        }) {
            leaves.insert(upstream.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn group_dag() -> Value {
        json!({
            "tasks": [
                {"__var": {"task_id": "start", "downstream_task_ids": ["g1.a"]}},
                {"__var": {"task_id": "g1.a", "downstream_task_ids": ["g1.b"]}},
                {"__var": {"task_id": "g1.b", "downstream_task_ids": ["g2.a"]}},
                {"__var": {"task_id": "g2.a", "downstream_task_ids": ["g2.b"]}},
                {"__var": {"task_id": "g2.b", "downstream_task_ids": ["end"]}},
                {"__var": {"task_id": "end"}}
            ],
            "task_group": {
                "_group_id": null,
                "children": {
                    "start": ["operator"],
                    "g1": ["taskgroup", {
                        "_group_id": "g1",
                        "prefix_group_id": true,
                        "children": {"g1.a": ["operator"], "g1.b": ["operator"]},
                        "upstream_task_ids": ["start"],
                        "downstream_group_ids": ["g2"]
                    }],
                    "g2": ["taskgroup", {
                        "_group_id": "g2",
                        "prefix_group_id": true,
                        "children": {"g2.a": ["operator"], "g2.b": ["operator"]},
                        "upstream_group_ids": ["g1"],
                        "downstream_task_ids": ["end"]
                    }],
                    "end": ["operator"]
                }
            }
        })
    }

    #[test]
    fn query_defaults_match_the_route() {
        let query = StructureQuery::parse("").unwrap();
        assert_eq!(query, StructureQuery::default());
        assert!(!query.include_upstream);
    }

    #[test]
    fn query_reads_filters_and_rejects_bad_values() {
        let query = StructureQuery::parse(
            "root=g1.a&include_upstream=true&include_downstream=1&depth=2&version_number=7",
        )
        .unwrap();
        assert_eq!(query.root.as_deref(), Some("g1.a"));
        assert!(query.include_upstream);
        assert!(query.include_downstream);
        assert_eq!(query.depth, Some(2));
        assert_eq!(query.version_number, Some(7));
        assert_eq!(
            StructureQuery::parse("include_upstream=maybe")
                .unwrap_err()
                .status(),
            422
        );
        assert_eq!(StructureQuery::parse("depth=x").unwrap_err().status(), 422);
        assert_eq!(
            StructureQuery::parse("version_number=x")
                .unwrap_err()
                .status(),
            422
        );
    }

    #[test]
    fn group_edges_use_join_nodes_and_skip_internal_crossings() {
        let structure = structure_from_dag(&group_dag(), &StructureQuery::default(), "topological");
        let edges: BTreeSet<(String, String)> = structure
            .edges
            .iter()
            .map(|edge| (edge.source_id.clone(), edge.target_id.clone()))
            .collect();
        let expected: BTreeSet<(String, String)> = [
            ("start", "g1.upstream_join_id"),
            ("g1.upstream_join_id", "g1.a"),
            ("g1.a", "g1.b"),
            ("g1.b", "g1.downstream_join_id"),
            ("g1.downstream_join_id", "g2.upstream_join_id"),
            ("g2.upstream_join_id", "g2.a"),
            ("g2.a", "g2.b"),
            ("g2.b", "g2.downstream_join_id"),
            ("g2.downstream_join_id", "end"),
        ]
        .into_iter()
        .map(|(source, target)| (source.to_string(), target.to_string()))
        .collect();
        assert_eq!(edges, expected);
    }

    #[test]
    fn group_nodes_carry_joins_and_metadata() {
        let structure = structure_from_dag(&group_dag(), &StructureQuery::default(), "topological");
        let ids: Vec<&str> = structure
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect();
        assert_eq!(ids, ["start", "g1", "g2", "end"]);

        let g1 = structure.nodes.iter().find(|node| node.id == "g1").unwrap();
        assert_eq!(g1.label, "g1");
        assert_eq!(g1.is_mapped, Some(false));
        assert_eq!(g1.tooltip.as_deref(), Some(""));
        assert_eq!(
            g1.children
                .as_ref()
                .unwrap()
                .iter()
                .map(|child| child.id.as_str())
                .collect::<Vec<_>>(),
            [
                "g1.a",
                "g1.b",
                "g1.upstream_join_id",
                "g1.downstream_join_id"
            ]
        );
        assert_eq!(g1.ui_color.as_deref(), Some("CornflowerBlue"));
    }

    #[test]
    fn root_filter_keeps_the_walk_and_prunes_groups() {
        let structure = structure_from_dag(
            &group_dag(),
            &StructureQuery {
                root: Some("g1.a".to_string()),
                include_upstream: true,
                include_downstream: true,
                depth: None,
                version_number: None,
            },
            "topological",
        );
        let ids: Vec<&str> = structure
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect();
        assert_eq!(ids, ["start", "g1", "g2", "end"]);
        let g2 = structure.nodes.iter().find(|node| node.id == "g2").unwrap();
        assert_eq!(
            g2.children
                .as_ref()
                .unwrap()
                .iter()
                .map(|child| child.id.as_str())
                .collect::<Vec<_>>(),
            [
                "g2.a",
                "g2.b",
                "g2.upstream_join_id",
                "g2.downstream_join_id"
            ]
        );

        let shallow = structure_from_dag(
            &group_dag(),
            &StructureQuery {
                root: Some("start".to_string()),
                include_upstream: false,
                include_downstream: true,
                depth: Some(1),
                version_number: None,
            },
            "topological",
        );
        let ids: Vec<&str> = shallow.nodes.iter().map(|node| node.id.as_str()).collect();
        assert_eq!(ids, ["start", "g1"]);
        let g1 = shallow.nodes.iter().find(|node| node.id == "g1").unwrap();
        assert_eq!(
            g1.children
                .as_ref()
                .unwrap()
                .iter()
                .map(|child| child.id.as_str())
                .collect::<Vec<_>>(),
            ["g1.a", "g1.upstream_join_id"]
        );
    }

    #[test]
    fn edge_labels_and_setup_teardown_follow_the_serialized_dag() {
        let dag = json!({
            "tasks": [
                {"__var": {"task_id": "setup", "is_setup": true, "downstream_task_ids": ["teardown"]}},
                {"__var": {"task_id": "teardown", "is_teardown": true}}
            ],
            "edge_info": {"setup": {"teardown": {"label": "done"}}},
            "task_group": {
                "_group_id": null,
                "children": {
                    "setup": ["operator"],
                    "teardown": ["operator"]
                }
            }
        });
        let structure = structure_from_dag(&dag, &StructureQuery::default(), "topological");
        assert_eq!(structure.edges.len(), 1);
        let edge = &structure.edges[0];
        assert_eq!(edge.source_id, "setup");
        assert_eq!(edge.target_id, "teardown");
        assert_eq!(edge.label.as_deref(), Some("done"));
        assert_eq!(edge.is_setup_teardown, Some(true));
    }

    #[test]
    fn task_labels_and_operators_follow_the_serialized_fields() {
        let dag = json!({
            "tasks": [
                {"__var": {
                    "task_id": "g.task",
                    "_task_display_name": "Clean the table",
                    "_operator_name": "@task",
                    "task_type": "_PythonDecoratedOperator",
                    "ui_color": "#fff"
                }}
            ],
            "task_group": {
                "_group_id": null,
                "children": {
                    "g": ["taskgroup", {
                        "_group_id": "g",
                        "prefix_group_id": true,
                        "children": {"g.task": ["operator"]}
                    }]
                }
            }
        });
        let structure = structure_from_dag(&dag, &StructureQuery::default(), "topological");
        let task = &structure.nodes[0].children.as_ref().unwrap()[0];
        assert_eq!(task.label, "Clean the table");
        assert_eq!(task.operator.as_deref(), Some("@task"));
        assert_eq!(task.ui_color.as_deref(), Some("#fff"));
        assert_eq!(task.ui_fgcolor.as_deref(), Some("#000"));
    }

    #[test]
    fn mapped_tasks_inherit_a_mapped_group_and_loop_metadata_is_kept() {
        let dag = json!({
            "tasks": [
                {"__var": {"task_id": "g.task", "doc_md": "stop", "_is_mapped": true}},
                {"__var": {"task_id": "g.gate", "doc_md": "  stop when done  "}}
            ],
            "task_group": {
                "_group_id": null,
                "children": {
                    "g": ["taskgroup", {
                        "_group_id": "g",
                        "prefix_group_id": true,
                        "is_mapped": true,
                        "ui_color": "purple.500",
                        "ui_fgcolor": "#fff",
                        "loop": {"max_iterations": 4, "has_until": true, "gate_task_id": "g.gate"},
                        "children": {"g.task": ["operator"], "g.gate": ["operator"]}
                    }]
                }
            }
        });
        let structure = structure_from_dag(&dag, &StructureQuery::default(), "topological");
        let group = &structure.nodes[0];
        assert_eq!(group.id, "g");
        assert_eq!(group.is_mapped, Some(true));
        assert_eq!(group.is_loop, Some(true));
        assert_eq!(group.loop_max_iterations, Some(4));
        assert_eq!(group.loop_exit_task_id.as_deref(), Some("g.gate"));
        assert_eq!(
            group.loop_exit_criteria_doc.as_deref(),
            Some("stop when done")
        );
        assert_eq!(group.ui_color.as_deref(), Some("purple.500"));
        assert_eq!(group.ui_fgcolor.as_deref(), Some("#fff"));
        assert_eq!(group.children.as_ref().unwrap().len(), 2);
    }

    #[test]
    fn top_level_order_is_topological_and_groups_first_alphabetically() {
        let dag = group_dag();
        let structure = structure_from_dag(&dag, &StructureQuery::default(), "topological");
        assert_eq!(
            structure
                .nodes
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["start", "g1", "g2", "end"]
        );

        // The top level stays topological in both modes (`structure.py`).
        let alphabetical = structure_from_dag(
            &dag,
            &StructureQuery::default(),
            "hierarchical_alphabetical",
        );
        assert_eq!(
            alphabetical
                .nodes
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["start", "g1", "g2", "end"]
        );

        // Nested groups follow `grid_view_sorting_order`: groups first, then tasks, alphabetical.
        let nested = json!({
            "tasks": [
                {"__var": {"task_id": "g.z"}},
                {"__var": {"task_id": "g.b.task"}},
                {"__var": {"task_id": "g.a"}}
            ],
            "task_group": {
                "_group_id": null,
                "children": {
                    "g": ["taskgroup", {
                        "_group_id": "g",
                        "prefix_group_id": true,
                        "children": {
                            "g.z": ["operator"],
                            "g.b": ["taskgroup", {
                                "_group_id": "b",
                                "prefix_group_id": true,
                                "children": {"g.b.task": ["operator"]}
                            }],
                            "g.a": ["operator"]
                        }
                    }]
                }
            }
        });
        let structure = structure_from_dag(
            &nested,
            &StructureQuery::default(),
            "hierarchical_alphabetical",
        );
        assert_eq!(
            structure.nodes[0]
                .children
                .as_ref()
                .unwrap()
                .iter()
                .map(|child| child.id.as_str())
                .collect::<Vec<_>>(),
            ["g.b", "g.a", "g.z"]
        );
    }
}
