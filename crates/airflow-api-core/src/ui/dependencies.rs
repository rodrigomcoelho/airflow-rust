//! Native `GET /ui/dependencies`: the asset dependency graph used by `/assets/:assetId`.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/dependencies.py` (query contract,
//!   the 400/404 bodies);
//! - `.../core_api/services/ui/dependencies.py` (scheduling and data graphs, gate expansion,
//!   connected-component extraction);
//! - `.../models/serialized_dag.py` (`get_dag_dependencies` and `_DagDependenciesResolver`, which
//!   resolves the serialized asset keys to ids through the asset tables);
//! - `airflow-core/src/airflow/serialization/definitions/assets.py` (`iter_dag_dependencies`).
//!
//! Both graphs take the caller's readable Dags (`None` is the global `DAGs` read) and apply them while
//! they are built, so nothing is reached through an unreadable Dag. FAB has no per-asset grant: the
//! readable assets are all asset ids.
//!
//! Named stand-ins:
//! - Alias-produced assets have no static `TaskOutletAssetReference`; the reference recovers their
//!   producing task from `asset_alias_asset_event` in the data graph. That recovery pass is not
//!   ported, so those assets keep their incoming event edge only.
//! - The team line on a node follows `core.multi_team`'s Dag-bundle association (`service/ui/
//!   dependencies.py` sets it from `DagModel.get_dag_id_to_team_name_mapping`).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use airflow_ui_api::dto::dependencies::{
    AssetConditionType, DependencyEdge, DependencyGraph, DependencyNode, NodeType,
};
use serde::Deserialize;
use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::error::ApiError;

/// The upstream task node id separator (`services/ui/dependencies.py:437`).
const SEPARATOR: &str = "__SEPARATOR__";

/// Dependency kinds that come from an asset trigger condition.
const ASSET_UPSTREAM_DEPENDENCY_TYPES: [&str; 4] =
    ["asset", "asset-alias", "asset-name-ref", "asset-uri-ref"];

type NodeMap = Vec<DependencyNode>;

fn push_node(nodes: &mut NodeMap, seen: &mut HashSet<String>, node: DependencyNode) {
    if seen.insert(node.id.clone()) {
        nodes.push(node);
    }
}

/// One `GET /ui/dependencies` query (`routes/ui/dependencies.py:42-48`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DependenciesQuery {
    pub node_id: Option<String>,
    pub dependency_type: DependencyType,
}

/// The `dependency_type` literal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DependencyType {
    #[default]
    Scheduling,
    Data,
}

impl DependenciesQuery {
    /// Parses the query. Unknown keys are ignored like FastAPI; a `dependency_type` outside the
    /// literal and a repeated value follow pydantic's last-value-wins behaviour with a 422.
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let mut parsed = Self::default();
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "node_id" => parsed.node_id = (!value.is_empty()).then(|| value.into_owned()),
                "dependency_type" => {
                    parsed.dependency_type = match value.as_ref() {
                        "scheduling" => DependencyType::Scheduling,
                        "data" => DependencyType::Data,
                        other => {
                            return Err(ApiError::Invalid {
                                field: "dependency_type".to_string(),
                                input: other.to_string(),
                                message: "Input should be 'scheduling' or 'data'".to_string(),
                                kind: "literal_error",
                            });
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(parsed)
    }
}

/// `GET /ui/dependencies`.
pub async fn dependencies(
    query: &DependenciesQuery,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DependencyGraph, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    match query.dependency_type {
        DependencyType::Data => data_graph(pool, query.node_id.as_deref(), readable_dags).await,
        DependencyType::Scheduling => {
            scheduling_graph(pool, query.node_id.as_deref(), readable_dags).await
        }
    }
}

fn is_readable(readable_dags: Option<&HashSet<String>>, dag_id: &str) -> bool {
    readable_dags.is_none_or(|ids| ids.contains(dag_id))
}

/// `DagModel.get_dag_id_to_team_name_mapping`: one team per Dag through its bundle.
async fn dag_teams(
    pool: &PgPool,
    dag_ids: &BTreeSet<String>,
) -> Result<BTreeMap<String, String>, ApiError> {
    if dag_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let ids: Vec<String> = dag_ids.iter().cloned().collect();
    let rows = sqlx::query(
        "select d.dag_id, bt.team_name from dag d \
         join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
         where d.dag_id = any($1)",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    let mut teams = BTreeMap::new();
    for row in &rows {
        teams.insert(
            row.try_get("dag_id").map_err(internal)?,
            row.try_get("team_name").map_err(internal)?,
        );
    }
    Ok(teams)
}

// ---------------------------------------------------------------------------------------------
// Scheduling graph
// ---------------------------------------------------------------------------------------------

/// One serialized `DagDependency` document (`serialization/dag_dependency.py:24-40`).
#[derive(Clone, Debug, Deserialize)]
struct SerializedDependency {
    source: String,
    target: String,
    #[serde(default)]
    label: Option<String>,
    dependency_type: String,
    #[serde(default)]
    dependency_id: Option<String>,
}

impl SerializedDependency {
    fn label(&self) -> String {
        self.label
            .clone()
            .or_else(|| self.dependency_id.clone())
            .unwrap_or_default()
    }
}

/// The asset tables the resolver needs, indexed by the reference's natural keys.
#[derive(Default)]
struct AssetIndex {
    /// `(name, uri)` → id.
    by_key: BTreeMap<(String, String), i32>,
    /// Active asset name → `(id, name)`.
    active_by_name: BTreeMap<String, (i32, String)>,
    /// Active asset uri → `(id, name)`.
    active_by_uri: BTreeMap<String, (i32, String)>,
    /// Alias name → `[(id, name)]`.
    aliases: BTreeMap<String, Vec<(i32, String)>>,
}

/// A resolved dependency, already carrying the asset ids the resolver found.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Dependency {
    source: String,
    target: String,
    label: String,
    dependency_type: String,
    dependency_id: String,
}

async fn assets_by_key(pool: &PgPool) -> Result<AssetIndex, ApiError> {
    let rows = sqlx::query("select id, name, uri from asset")
        .fetch_all(pool)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    let mut index = AssetIndex::default();
    for row in rows {
        let id: i32 = row.try_get("id").map_err(internal)?;
        let name: String = row.try_get("name").map_err(internal)?;
        let uri: String = row.try_get("uri").map_err(internal)?;
        index.by_key.insert((name, uri), id);
    }
    Ok(index)
}

async fn active_assets(pool: &PgPool) -> Result<AssetIndex, ApiError> {
    let rows = sqlx::query(
        "select a.id, a.name, a.uri from asset a \
         where exists (select 1 from asset_active aa where aa.name = a.name and aa.uri = a.uri)",
    )
    .fetch_all(pool)
    .await
    .map_err(|error| ApiError::Internal(error.to_string()))?;
    let mut index = AssetIndex::default();
    for row in rows {
        let id: i32 = row.try_get("id").map_err(internal)?;
        let name: String = row.try_get("name").map_err(internal)?;
        let uri: String = row.try_get("uri").map_err(internal)?;
        index
            .active_by_name
            .insert(name.clone(), (id, name.clone()));
        index.active_by_uri.insert(uri, (id, name));
    }
    Ok(index)
}

async fn alias_assets(pool: &PgPool) -> Result<AssetIndex, ApiError> {
    let rows = sqlx::query(
        "select aa.name as alias_name, a.id, a.name from asset_alias aa \
         join asset_alias_asset aaa on aaa.alias_id = aa.id \
         join asset a on a.id = aaa.asset_id",
    )
    .fetch_all(pool)
    .await
    .map_err(|error| ApiError::Internal(error.to_string()))?;
    let mut index = AssetIndex::default();
    for row in rows {
        let alias: String = row.try_get("alias_name").map_err(internal)?;
        let id: i32 = row.try_get("id").map_err(internal)?;
        let name: String = row.try_get("name").map_err(internal)?;
        index.aliases.entry(alias).or_default().push((id, name));
    }
    Ok(index)
}

/// A stored unique key: `{"name": ..., "uri": ...}` (`SerializedAssetUniqueKey.to_str`).
fn parse_unique_key(raw: &str) -> Option<(String, String)> {
    let value: Value = serde_json::from_str(raw).ok()?;
    Some((
        value.get("name")?.as_str()?.to_string(),
        value.get("uri")?.as_str()?.to_string(),
    ))
}

async fn all_asset_ids(pool: &PgPool) -> Result<BTreeSet<i32>, ApiError> {
    let ids: Vec<i32> = sqlx::query_scalar("select id from asset")
        .fetch_all(pool)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    Ok(ids.into_iter().collect())
}

async fn scheduling_graph(
    pool: &PgPool,
    node_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DependencyGraph, ApiError> {
    let rows = sqlx::query(
        "select distinct on (sd.dag_id) sd.dag_id, sd.data #> '{dag,dag_dependencies}' as deps, \
         sd.data_compressed from serialized_dag sd join dag d on d.dag_id = sd.dag_id \
         where not coalesce(d.is_stale, false) \
         order by sd.dag_id, sd.created_at desc",
    )
    .fetch_all(pool)
    .await
    .map_err(|error| ApiError::Internal(error.to_string()))?;

    // `get_dag_dependencies` keeps only the latest serialized Dag per id; `dag_id` sorts the map,
    // which is the insertion order of the reference's node dictionary.
    let mut deps_by_dag: Vec<(String, Vec<SerializedDependency>)> = Vec::new();
    for row in rows {
        let dag_id: String = row.try_get("dag_id").map_err(internal)?;
        if !is_readable(readable_dags, &dag_id) {
            continue;
        }
        let deps: Option<Value> =
            match airflow_db::serialized_row_compressed(&row).map_err(internal)? {
                Some(mut document) => document
                    .pointer_mut("/dag/dag_dependencies")
                    .map(Value::take),
                None => row.try_get("deps").map_err(internal)?,
            };
        let deps = deps
            .as_ref()
            .and_then(Value::as_array)
            .map(|deps| {
                deps.iter()
                    .filter_map(|dep| serde_json::from_value(dep.clone()).ok())
                    .collect()
            })
            .unwrap_or_default();
        deps_by_dag.push((dag_id, deps));
    }
    deps_by_dag.sort_by(|left, right| left.0.cmp(&right.0));

    let asset_expressions = dag_asset_expressions(pool, &deps_by_dag).await?;
    let index = dependency_index(pool).await?;

    let resolved: Vec<(String, Vec<Dependency>)> = deps_by_dag
        .into_iter()
        .map(|(dag_id, deps)| {
            let mut deps = resolve_dependencies(&deps, &index);
            deps.retain(|dep| dep.names_only(readable_dags));
            (dag_id, deps)
        })
        .collect();
    let mut graph = build_scheduling_graph(&resolved, &asset_expressions, &index);
    let dag_ids: BTreeSet<String> = graph
        .nodes
        .iter()
        .filter(|node| node.node_type == NodeType::Dag)
        .map(|node| node.label.clone())
        .collect();
    let teams = dag_teams(pool, &dag_ids).await?;
    for node in &mut graph.nodes {
        if node.node_type == NodeType::Dag {
            node.team = teams
                .get(&node.label)
                .filter(|team| !team.is_empty())
                .cloned();
        }
    }

    if let Some(node_id) = node_id {
        graph = single_component(node_id, &graph)?;
    }
    Ok(graph)
}

async fn dag_asset_expressions(
    pool: &PgPool,
    deps_by_dag: &[(String, Vec<SerializedDependency>)],
) -> Result<BTreeMap<String, Value>, ApiError> {
    if deps_by_dag.is_empty() {
        return Ok(BTreeMap::new());
    }
    let dag_ids: Vec<String> = deps_by_dag
        .iter()
        .map(|(dag_id, _)| dag_id.clone())
        .collect();
    let rows = sqlx::query("select dag_id, asset_expression from dag where dag_id = any($1)")
        .bind(&dag_ids)
        .fetch_all(pool)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    let mut expressions = BTreeMap::new();
    for row in rows {
        let dag_id: String = row.try_get("dag_id").map_err(internal)?;
        let expression: Option<Value> = row.try_get("asset_expression").map_err(internal)?;
        if let Some(expression) = expression.filter(|value| !value.is_null()) {
            expressions.insert(dag_id, expression);
        }
    }
    Ok(expressions)
}

/// `_DagDependenciesResolver.resolve`: resolves the serialized asset keys to asset ids and expands
/// aliases/references into the asset nodes they stand for.
fn resolve_dependencies(deps: &[SerializedDependency], index: &AssetIndex) -> Vec<Dependency> {
    let mut resolved = Vec::new();
    for dep in deps {
        match dep.dependency_type.as_str() {
            "asset" => {
                let Some(key) = dep.dependency_id.as_deref().and_then(parse_unique_key) else {
                    continue;
                };
                let Some(id) = index.by_key.get(&key) else {
                    continue;
                };
                resolved.push(Dependency {
                    source: dep.source.clone(),
                    target: dep.target.clone(),
                    label: dep.label.clone().unwrap_or_else(|| key.0.clone()),
                    dependency_type: dep.dependency_type.clone(),
                    dependency_id: id.to_string(),
                });
            }
            "asset-name-ref" => {
                let ref_id = dep.dependency_id.clone().unwrap_or_default();
                match index.active_by_name.get(&ref_id) {
                    Some((id, name)) => {
                        let is_source_ref = dep.source == "asset-name-ref";
                        resolved.push(Dependency {
                            source: if is_source_ref {
                                "asset".to_string()
                            } else {
                                dep.source.clone()
                            },
                            target: if is_source_ref {
                                dep.target.clone()
                            } else {
                                "asset".to_string()
                            },
                            label: name.clone(),
                            dependency_type: "asset".to_string(),
                            dependency_id: id.to_string(),
                        });
                    }
                    None => resolved.push(unresolved(dep)),
                }
            }
            "asset-uri-ref" => {
                let ref_id = dep.dependency_id.clone().unwrap_or_default();
                match index.active_by_uri.get(&ref_id) {
                    Some((id, name)) => {
                        let is_source_ref = dep.source == "asset-uri-ref";
                        resolved.push(Dependency {
                            source: if is_source_ref {
                                "asset".to_string()
                            } else {
                                dep.source.clone()
                            },
                            target: if is_source_ref {
                                dep.target.clone()
                            } else {
                                "asset".to_string()
                            },
                            label: name.clone(),
                            dependency_type: "asset".to_string(),
                            dependency_id: id.to_string(),
                        });
                    }
                    None => resolved.push(unresolved(dep)),
                }
            }
            "asset-alias" => {
                let alias = dep.dependency_id.clone().unwrap_or_default();
                let Some(assets) = index.aliases.get(&alias) else {
                    resolved.push(unresolved(dep));
                    continue;
                };
                for (id, name) in assets {
                    let is_source_alias = dep.source == "asset-alias";
                    resolved.push(Dependency {
                        source: if is_source_alias {
                            "asset".to_string()
                        } else {
                            format!("asset-alias:{alias}")
                        },
                        target: if is_source_alias {
                            format!("asset-alias:{alias}")
                        } else {
                            "asset".to_string()
                        },
                        label: name.clone(),
                        dependency_type: "asset".to_string(),
                        dependency_id: id.to_string(),
                    });
                    resolved.push(Dependency {
                        source: if is_source_alias {
                            format!("asset:{id}")
                        } else {
                            dep.source.clone()
                        },
                        target: if is_source_alias {
                            dep.target.clone()
                        } else {
                            format!("asset:{id}")
                        },
                        label: alias.clone(),
                        dependency_type: "asset-alias".to_string(),
                        dependency_id: alias.clone(),
                    });
                }
            }
            // `sensor`/`trigger`: replace an asset key in an endpoint with its id.
            _ => {
                let mut dep = unresolved(dep);
                for endpoint in ["source", "target"] {
                    let value = match endpoint {
                        "source" => &mut dep.source,
                        _ => &mut dep.target,
                    };
                    if let Some(raw) = value.strip_prefix("asset:")
                        && let Some((name, uri)) = parse_unique_key(raw)
                        && let Some(id) = index.by_key.get(&(name, uri))
                    {
                        *value = format!("asset:{id}");
                    }
                }
                resolved.push(dep);
            }
        }
    }
    resolved
}

fn unresolved(dep: &SerializedDependency) -> Dependency {
    Dependency {
        source: dep.source.clone(),
        target: dep.target.clone(),
        label: dep.label(),
        dependency_type: dep.dependency_type.clone(),
        dependency_id: dep.dependency_id.clone().unwrap_or_default(),
    }
}

impl Dependency {
    /// Whether every Dag named by an endpoint is readable. An endpoint equal to the dependency type
    /// or holding a `:` is not a Dag id.
    fn names_only(&self, readable_dags: Option<&HashSet<String>>) -> bool {
        [&self.source, &self.target].into_iter().all(|endpoint| {
            *endpoint == self.dependency_type
                || endpoint.contains(':')
                || is_readable(readable_dags, endpoint)
        })
    }

    fn node_id(&self) -> String {
        node_id(
            &self.dependency_type,
            &self.source,
            &self.target,
            &self.dependency_id,
        )
    }
}

fn node_id(dependency_type: &str, source: &str, target: &str, dependency_id: &str) -> String {
    if ASSET_UPSTREAM_DEPENDENCY_TYPES.contains(&dependency_type) {
        format!("{dependency_type}:{dependency_id}")
    } else if dependency_id.is_empty() {
        format!("{dependency_type}:{source}:{target}")
    } else {
        // Two triggers between the same Dags stay two nodes (`dag_dependency.py:113-122`).
        format!("{dependency_type}:{source}:{target}:{dependency_id}")
    }
}

/// `get_scheduling_dependencies`: the Dag graph plus the asset-condition gates.
fn build_scheduling_graph(
    deps_by_dag: &[(String, Vec<Dependency>)],
    asset_expressions: &BTreeMap<String, Value>,
    index: &AssetIndex,
) -> DependencyGraph {
    let mut nodes: NodeMap = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut edges: BTreeSet<(String, String)> = BTreeSet::new();

    // Gate expansion per Dag (`get_upstream_assets`).
    let mut expression_nodes: NodeMap = Vec::new();
    let mut expression_seen: HashSet<String> = HashSet::new();
    let mut expression_edges: BTreeSet<(String, String)> = BTreeSet::new();
    let mut gated_dag_ids: BTreeSet<String> = BTreeSet::new();
    for (dag_id, _) in deps_by_dag {
        let Some(expression) = asset_expressions.get(dag_id) else {
            continue;
        };
        let (mut gate_nodes, mut gate_edges) =
            upstream_assets(expression, &format!("dag:{dag_id}"), 0, index);
        if gate_nodes.is_empty() {
            continue;
        }
        gated_dag_ids.insert(dag_id.clone());
        for node in gate_nodes.drain(..) {
            push_node(&mut expression_nodes, &mut expression_seen, node);
        }
        expression_edges.append(&mut gate_edges);
    }

    for (dag_id, dependencies) in deps_by_dag {
        let dag_node_id = format!("dag:{dag_id}");
        if seen.contains(&dag_node_id) {
            continue;
        }
        for dep in dependencies {
            // A gated asset condition is represented by the gate nodes instead of a flat edge.
            if gated_dag_ids.contains(dag_id)
                && dep.target == *dag_id
                && ASSET_UPSTREAM_DEPENDENCY_TYPES.contains(&dep.dependency_type.as_str())
            {
                continue;
            }
            push_node(
                &mut nodes,
                &mut seen,
                DependencyNode {
                    id: dag_node_id.clone(),
                    label: dag_id.clone(),
                    node_type: NodeType::Dag,
                    team: None,
                    asset_condition_type: None,
                },
            );
            let dep_node_id = dep.node_id();
            push_node(
                &mut nodes,
                &mut seen,
                DependencyNode {
                    id: dep_node_id.clone(),
                    label: dep.label.clone(),
                    node_type: node_type(&dep.dependency_type),
                    team: None,
                    asset_condition_type: None,
                },
            );
            if dep.source != dep.dependency_type {
                let source = if dep.source.contains(':') {
                    dep.source.clone()
                } else {
                    format!("dag:{}", dep.source)
                };
                edges.insert((source, dep_node_id.clone()));
            }
            if dep.target != dep.dependency_type {
                let target = if dep.target.contains(':') {
                    dep.target.clone()
                } else {
                    format!("dag:{}", dep.target)
                };
                edges.insert((dep_node_id.clone(), target));
            }
        }
    }

    for node in expression_nodes {
        push_node(&mut nodes, &mut seen, node);
    }
    edges.append(&mut expression_edges);

    // A Dag referenced only as a trigger/sensor endpoint still needs its node.
    let edge_endpoints: Vec<(String, String)> = edges.iter().cloned().collect();
    for (source, target) in edge_endpoints {
        for endpoint in [source, target] {
            if let Some(dag_id) = endpoint.strip_prefix("dag:") {
                push_node(
                    &mut nodes,
                    &mut seen,
                    DependencyNode {
                        id: endpoint.clone(),
                        label: dag_id.to_string(),
                        node_type: NodeType::Dag,
                        team: None,
                        asset_condition_type: None,
                    },
                );
            }
        }
    }

    // `hide_unreadable_assets` with the unrestricted readable set: drop asset nodes without an
    // existing id and every edge that touches them.
    let readable: BTreeSet<i32> = index.by_key.values().copied().collect();
    hide_unreadable_assets(&mut nodes, &mut edges, &readable);
    graph(edges, nodes)
}

fn graph(edges: BTreeSet<(String, String)>, nodes: NodeMap) -> DependencyGraph {
    DependencyGraph {
        edges: edges
            .into_iter()
            .map(|(source_id, target_id)| DependencyEdge {
                source_id,
                target_id,
            })
            .collect(),
        nodes,
    }
}

fn hide_unreadable_assets(
    nodes: &mut NodeMap,
    edges: &mut BTreeSet<(String, String)>,
    readable: &BTreeSet<i32>,
) {
    let hidden: BTreeSet<String> = nodes
        .iter()
        .filter(|node| {
            node.node_type == NodeType::Asset && !is_readable_asset_node(&node.id, readable)
        })
        .map(|node| node.id.clone())
        .collect();
    if hidden.is_empty() {
        return;
    }
    nodes.retain(|node| !hidden.contains(&node.id));
    let kept: BTreeSet<(String, String)> = edges
        .iter()
        .filter(|(source, target)| !hidden.contains(source) && !hidden.contains(target))
        .cloned()
        .collect();
    *edges = kept;
}

fn is_readable_asset_node(node_id: &str, readable: &BTreeSet<i32>) -> bool {
    node_id
        .strip_prefix("asset:")
        .and_then(|suffix| suffix.parse::<i32>().ok())
        .is_some_and(|id| readable.contains(&id))
}

fn node_type(dependency_type: &str) -> NodeType {
    match dependency_type {
        "asset" => NodeType::Asset,
        "asset-alias" => NodeType::AssetAlias,
        "asset-name-ref" => NodeType::AssetNameRef,
        "asset-uri-ref" => NodeType::AssetUriRef,
        "dag" => NodeType::Dag,
        "sensor" => NodeType::Sensor,
        "trigger" => NodeType::Trigger,
        "task" => NodeType::Task,
        _ => NodeType::Other,
    }
}

/// `get_upstream_assets`: expands a Dag's asset trigger condition into AND/OR gate nodes.
///
/// `level` names the nested gate (`{entry}-{gate}-{level}`); the reference passes the sibling
/// index for nested conditions so two gates of the same kind never collide.
fn upstream_assets(
    expression: &Value,
    entry_node: &str,
    level: usize,
    index: &AssetIndex,
) -> (NodeMap, BTreeSet<(String, String)>) {
    let (gate_kind, entries) = if let Some(items) = expression.get("any").and_then(Value::as_array)
    {
        ("or-gate", items)
    } else if let Some(items) = expression.get("all").and_then(Value::as_array) {
        ("and-gate", items)
    } else {
        return (Vec::new(), BTreeSet::new());
    };

    let mut assets: Vec<(String, String, NodeType)> = Vec::new();
    let mut nested: Vec<&Value> = Vec::new();
    for item in entries {
        let Some((key, value)) = item.as_object().and_then(|object| object.iter().next()) else {
            continue;
        };
        match key.as_str() {
            "any" | "all" => nested.push(item),
            "asset" => {
                if let (Some(id), Some(label)) = (
                    value.get("id").and_then(Value::as_i64),
                    value.get("name").and_then(Value::as_str),
                ) {
                    assets.push((format!("asset:{id}"), label.to_string(), NodeType::Asset));
                }
            }
            "alias" => {
                let label = value
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                assets.push((format!("asset-alias:{label}"), label, NodeType::AssetAlias));
            }
            "asset-name-ref" | "asset-uri-ref" | "asset_ref" => {
                let (kind, raw) = if key == "asset_ref" {
                    if let Some(name) = value.get("name").and_then(Value::as_str) {
                        ("asset-name-ref", name.to_string())
                    } else {
                        (
                            "asset-uri-ref",
                            value
                                .get("uri")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string(),
                        )
                    }
                } else {
                    (key.as_str(), value.as_str().unwrap_or_default().to_string())
                };
                let resolved = match kind {
                    "asset-name-ref" => index.active_by_name.get(&raw),
                    _ => index.active_by_uri.get(&raw),
                };
                match resolved {
                    Some((id, name)) => {
                        assets.push((format!("asset:{id}"), name.clone(), NodeType::Asset));
                    }
                    None => assets.push((format!("{kind}:{raw}"), raw, node_type(kind))),
                }
            }
            _ => {}
        }
    }

    let branch_count = assets.len() + nested.len();
    if branch_count == 0 {
        return (Vec::new(), BTreeSet::new());
    }
    if branch_count == 1 {
        if let Some((id, label, kind)) = assets.first() {
            let mut edges = BTreeSet::new();
            edges.insert((id.clone(), entry_node.to_string()));
            let nodes = vec![DependencyNode {
                id: id.clone(),
                label: label.clone(),
                node_type: *kind,
                team: None,
                asset_condition_type: None,
            }];
            return (nodes, edges);
        }
        let Some(nested) = nested.first() else {
            return (Vec::new(), BTreeSet::new());
        };
        return upstream_assets(nested, entry_node, level, index);
    }

    let condition_id = format!("{entry_node}-{gate_kind}-{level}");
    let mut nodes = vec![DependencyNode {
        id: condition_id.clone(),
        label: condition_id.clone(),
        node_type: NodeType::AssetCondition,
        team: None,
        asset_condition_type: Some(if gate_kind == "or-gate" {
            AssetConditionType::OrGate
        } else {
            AssetConditionType::AndGate
        }),
    }];
    let mut edges = BTreeSet::new();
    edges.insert((condition_id.clone(), entry_node.to_string()));
    for (id, label, kind) in assets {
        edges.insert((id.clone(), condition_id.clone()));
        nodes.push(DependencyNode {
            id,
            label,
            node_type: kind,
            team: None,
            asset_condition_type: None,
        });
    }
    for (sibling, nested_expression) in nested.into_iter().enumerate() {
        let (mut nested_nodes, mut nested_edges) =
            upstream_assets(nested_expression, &condition_id, sibling, index);
        nodes.append(&mut nested_nodes);
        edges.append(&mut nested_edges);
    }
    (nodes, edges)
}

/// `extract_single_connected_component` plus its 404 body.
fn single_component(node_id: &str, graph: &DependencyGraph) -> Result<DependencyGraph, ApiError> {
    let mut adjacency: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for edge in &graph.edges {
        adjacency
            .entry(edge.source_id.as_str())
            .or_default()
            .push(edge.target_id.as_str());
        adjacency
            .entry(edge.target_id.as_str())
            .or_default()
            .push(edge.source_id.as_str());
    }
    let mut visited: HashSet<&str> = HashSet::new();
    let mut stack = vec![node_id];
    let mut component: HashSet<&str> = HashSet::new();
    while let Some(current) = stack.pop() {
        if !visited.insert(current) {
            continue;
        }
        component.insert(current);
        if let Some(neighbours) = adjacency.get(current) {
            stack.extend(neighbours.iter().copied());
        }
    }
    // `component` always contains `node_id`; the reference errors when no node in the graph
    // matches it.
    let known = graph.nodes.iter().any(|node| node.id == node_id);
    if !known {
        return Err(ApiError::Response {
            status: 404,
            message: format!(
                "Unique connected component not found, got [] for connected components of node {node_id}, expected only 1 connected component."
            ),
        });
    }
    Ok(DependencyGraph {
        nodes: graph
            .nodes
            .iter()
            .filter(|node| component.contains(node.id.as_str()))
            .cloned()
            .collect(),
        edges: graph
            .edges
            .iter()
            .filter(|edge| {
                component.contains(edge.source_id.as_str())
                    && component.contains(edge.target_id.as_str())
            })
            .cloned()
            .collect(),
    })
}

fn internal(error: sqlx::Error) -> ApiError {
    ApiError::Internal(error.to_string())
}

// ---------------------------------------------------------------------------------------------
// Data graph
// ---------------------------------------------------------------------------------------------

struct AssetRow {
    id: i32,
    name: String,
    scheduled_dags: Vec<String>,
    producing_tasks: Vec<(String, String)>,
    consuming_tasks: Vec<(String, String)>,
}

/// The assets with their references to readable Dags only.
async fn load_assets(
    pool: &PgPool,
    ids: &BTreeSet<i32>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Vec<AssetRow>, ApiError> {
    let ids: Vec<i32> = ids.iter().copied().collect();
    let rows = sqlx::query("select id, name from asset where id = any($1) order by id")
        .bind(&ids)
        .fetch_all(pool)
        .await
        .map_err(internal)?;
    let outlets = sqlx::query(
        "select asset_id, dag_id, task_id from task_outlet_asset_reference where asset_id = any($1)",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    let inlets = sqlx::query(
        "select asset_id, dag_id, task_id from task_inlet_asset_reference where asset_id = any($1)",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    let scheduled = sqlx::query(
        "select asset_id, dag_id from dag_schedule_asset_reference where asset_id = any($1)",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await
    .map_err(internal)?;

    let mut assets: BTreeMap<i32, AssetRow> = BTreeMap::new();
    for row in rows {
        let id: i32 = row.try_get("id").map_err(internal)?;
        let name: String = row.try_get("name").map_err(internal)?;
        assets.insert(
            id,
            AssetRow {
                id,
                name,
                scheduled_dags: Vec::new(),
                producing_tasks: Vec::new(),
                consuming_tasks: Vec::new(),
            },
        );
    }
    for (rows, into) in [(outlets, true), (inlets, false)] {
        for row in rows {
            let asset_id: i32 = row.try_get("asset_id").map_err(internal)?;
            let dag_id: String = row.try_get("dag_id").map_err(internal)?;
            let task_id: String = row.try_get("task_id").map_err(internal)?;
            if !is_readable(readable_dags, &dag_id) {
                continue;
            }
            if let Some(asset) = assets.get_mut(&asset_id) {
                if into {
                    asset.producing_tasks.push((dag_id, task_id));
                } else {
                    asset.consuming_tasks.push((dag_id, task_id));
                }
            }
        }
    }
    for row in scheduled {
        let asset_id: i32 = row.try_get("asset_id").map_err(internal)?;
        let dag_id: String = row.try_get("dag_id").map_err(internal)?;
        if !is_readable(readable_dags, &dag_id) {
            continue;
        }
        if let Some(asset) = assets.get_mut(&asset_id) {
            asset.scheduled_dags.push(dag_id);
        }
    }
    Ok(assets.into_values().collect())
}

async fn dag_entry_points(
    pool: &PgPool,
    dag_ids: &BTreeSet<String>,
) -> Result<BTreeMap<String, (String, Option<Value>)>, ApiError> {
    if dag_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let dag_ids: Vec<String> = dag_ids.iter().cloned().collect();
    let rows = sqlx::query(
        "select distinct on (sd.dag_id) sd.dag_id, sd.data -> 'dag' as dag, sd.data_compressed, \
         d.asset_expression from serialized_dag sd join dag d on d.dag_id = sd.dag_id \
         where sd.dag_id = any($1) \
         order by sd.dag_id, sd.created_at desc",
    )
    .bind(&dag_ids)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    let mut entry_points = BTreeMap::new();
    for row in rows {
        let dag_id: String = row.try_get("dag_id").map_err(internal)?;
        let dag = airflow_db::serialized_row_dag(&row).map_err(internal)?;
        let expression: Option<Value> = row.try_get("asset_expression").map_err(internal)?;
        let Some(task_id) = entry_task_id(&dag) else {
            continue;
        };
        entry_points.insert(
            dag_id,
            (task_id, expression.filter(|value| !value.is_null())),
        );
    }
    Ok(entry_points)
}

/// `_entry_task_id_from_serialized_data`: the topologically-first root task, min on ties.
fn entry_task_id(dag: &Value) -> Option<String> {
    let tasks = dag.get("tasks")?.as_array()?;
    let mut task_ids: BTreeSet<String> = BTreeSet::new();
    let mut downstream: BTreeSet<String> = BTreeSet::new();
    for task in tasks {
        let Some(data) = task.get("__var") else {
            continue;
        };
        let Some(task_id) = data.get("task_id").and_then(Value::as_str) else {
            continue;
        };
        task_ids.insert(task_id.to_string());
        if let Some(ids) = data.get("downstream_task_ids").and_then(Value::as_array) {
            for id in ids.iter().filter_map(Value::as_str) {
                downstream.insert(id.to_string());
            }
        }
    }
    if task_ids.is_empty() {
        return None;
    }
    let roots: BTreeSet<String> = task_ids.difference(&downstream).cloned().collect();
    roots
        .into_iter()
        .next()
        .or_else(|| task_ids.into_iter().next())
}

fn task_node(dag_id: &str, task_id: &str) -> DependencyNode {
    DependencyNode {
        id: format!("task:{dag_id}{SEPARATOR}{task_id}"),
        label: format!("{dag_id}.{task_id}"),
        node_type: NodeType::Task,
        team: None,
        asset_condition_type: None,
    }
}

async fn data_graph(
    pool: &PgPool,
    node_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DependencyGraph, ApiError> {
    let Some(node_id) = node_id else {
        return Err(ApiError::BadRequest(
            "Data dependencies require an asset node_id (e.g., 'asset:123')".to_string(),
        ));
    };
    let Some(raw_id) = node_id.strip_prefix("asset:") else {
        return Err(ApiError::BadRequest(
            "Data dependencies require an asset node_id (e.g., 'asset:123')".to_string(),
        ));
    };
    let asset_id: i32 = raw_id
        .parse()
        .map_err(|_| ApiError::BadRequest(format!("Invalid asset node_id: {node_id}")))?;

    let all_ids = all_asset_ids(pool).await?;
    let index = dependency_index(pool).await?;
    let mut nodes: NodeMap = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut edges: BTreeSet<(String, String)> = BTreeSet::new();

    let mut processed_assets: BTreeSet<i32> = BTreeSet::new();
    let mut processed_tasks: BTreeSet<(String, String)> = BTreeSet::new();
    let mut processed_dags: BTreeSet<String> = BTreeSet::new();
    let mut frontier: BTreeSet<i32> = [asset_id].into_iter().collect();

    while !frontier.is_empty() {
        let round: BTreeSet<i32> = frontier.difference(&processed_assets).copied().collect();
        processed_assets.extend(round.iter().copied());
        if round.is_empty() {
            break;
        }
        let assets = load_assets(pool, &round, readable_dags).await?;
        // An asset without a link to a readable Dag answers like a missing one.
        if readable_dags.is_some()
            && let [asset] = assets.as_slice()
            && asset.id == asset_id
            && asset.producing_tasks.is_empty()
            && asset.consuming_tasks.is_empty()
            && asset.scheduled_dags.is_empty()
        {
            break;
        }
        let mut next: BTreeSet<i32> = BTreeSet::new();
        let mut pending_dags: BTreeSet<String> = BTreeSet::new();
        let mut triggering_by_dag: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut pending_inlets: BTreeSet<(String, String)> = BTreeSet::new();
        let mut pending_outlets: BTreeSet<(String, String)> = BTreeSet::new();

        for asset in &assets {
            let asset_node_id = format!("asset:{}", asset.id);
            push_node(
                &mut nodes,
                &mut seen,
                DependencyNode {
                    id: asset_node_id.clone(),
                    label: asset.name.clone(),
                    node_type: NodeType::Asset,
                    team: None,
                    asset_condition_type: None,
                },
            );
            for (dag_id, task_id) in &asset.producing_tasks {
                let node = task_node(dag_id, task_id);
                push_node(&mut nodes, &mut seen, node.clone());
                edges.insert((node.id.clone(), asset_node_id.clone()));
                let key = (dag_id.clone(), task_id.clone());
                if processed_tasks.insert(key.clone()) {
                    pending_inlets.insert(key);
                }
            }
            for (dag_id, task_id) in &asset.consuming_tasks {
                let node = task_node(dag_id, task_id);
                push_node(&mut nodes, &mut seen, node.clone());
                edges.insert((asset_node_id.clone(), node.id.clone()));
                let key = (dag_id.clone(), task_id.clone());
                if processed_tasks.insert(key.clone()) {
                    pending_outlets.insert(key);
                }
            }
            for dag_id in &asset.scheduled_dags {
                if processed_dags.contains(dag_id) {
                    continue;
                }
                pending_dags.insert(dag_id.clone());
                triggering_by_dag
                    .entry(dag_id.clone())
                    .or_default()
                    .insert(asset_node_id.clone());
            }
        }
        processed_dags.extend(pending_dags.iter().cloned());

        let entry_points = dag_entry_points(pool, &pending_dags).await?;
        for dag_id in &pending_dags {
            let Some((entry_task, expression)) = entry_points.get(dag_id) else {
                continue;
            };
            let node = task_node(dag_id, entry_task);
            push_node(&mut nodes, &mut seen, node.clone());
            let upstream = expression
                .as_ref()
                .map(|expression| upstream_assets(expression, &node.id, 0, &index))
                .unwrap_or_default();
            let (upstream_nodes, upstream_edges) = upstream;
            if upstream_nodes.is_empty() {
                for triggering in triggering_by_dag.get(dag_id).into_iter().flatten() {
                    edges.insert((triggering.clone(), node.id.clone()));
                }
            } else {
                for upstream_node in upstream_nodes {
                    if let Some(raw) = upstream_node.id.strip_prefix("asset:")
                        && let Ok(sibling) = raw.parse::<i32>()
                        && !processed_assets.contains(&sibling)
                    {
                        next.insert(sibling);
                    }
                    push_node(&mut nodes, &mut seen, upstream_node);
                }
                for edge in upstream_edges {
                    edges.insert(edge);
                }
            }
            let key = (dag_id.clone(), entry_task.clone());
            if processed_tasks.insert(key.clone()) {
                pending_outlets.insert(key);
            }
        }

        if !pending_inlets.is_empty() {
            let inlets = task_asset_refs(pool, &pending_inlets, "inlet").await?;
            next.extend(
                inlets
                    .into_iter()
                    .filter(|id| !processed_assets.contains(id)),
            );
        }
        if !pending_outlets.is_empty() {
            let outlets = task_asset_refs(pool, &pending_outlets, "outlet").await?;
            next.extend(
                outlets
                    .into_iter()
                    .filter(|id| !processed_assets.contains(id)),
            );
        }
        frontier = next;
    }

    if !all_ids.contains(&asset_id) || nodes.is_empty() {
        return Err(ApiError::Response {
            status: 404,
            message: format!("Asset with id {asset_id} was not found"),
        });
    }

    let mut graph = graph(edges, nodes);
    hide_unreadable_assets(&mut graph.nodes, &mut BTreeSet::new(), &all_ids);
    let dag_ids: BTreeSet<String> = graph
        .nodes
        .iter()
        .filter_map(|node| {
            let rest = node.id.strip_prefix("task:")?;
            rest.split_once(SEPARATOR)
                .map(|(dag_id, _)| dag_id.to_string())
        })
        .collect();
    let teams = dag_teams(pool, &dag_ids).await?;
    for node in &mut graph.nodes {
        if let Some(rest) = node.id.strip_prefix("task:")
            && let Some((dag_id, _)) = rest.split_once(SEPARATOR)
        {
            node.team = teams.get(dag_id).filter(|team| !team.is_empty()).cloned();
        }
    }
    Ok(graph)
}

async fn dependency_index(pool: &PgPool) -> Result<AssetIndex, ApiError> {
    let mut index = assets_by_key(pool).await?;
    let active = active_assets(pool).await?;
    let aliases = alias_assets(pool).await?;
    index.active_by_name = active.active_by_name;
    index.active_by_uri = active.active_by_uri;
    index.aliases = aliases.aliases;
    Ok(index)
}

async fn task_asset_refs(
    pool: &PgPool,
    keys: &BTreeSet<(String, String)>,
    direction: &str,
) -> Result<BTreeSet<i32>, ApiError> {
    let dag_ids: Vec<String> = keys.iter().map(|(dag_id, _)| dag_id.clone()).collect();
    let task_ids: Vec<String> = keys.iter().map(|(_, task_id)| task_id.clone()).collect();
    let table = if direction == "inlet" {
        "task_inlet_asset_reference"
    } else {
        "task_outlet_asset_reference"
    };
    let sql = format!(
        "select asset_id from {table} where (dag_id, task_id) in \
         (select * from unnest($1::text[], $2::text[]))"
    );
    let ids: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(&dag_ids)
        .bind(&task_ids)
        .fetch_all(pool)
        .await
        .map_err(internal)?;
    Ok(ids.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn index() -> AssetIndex {
        let mut index = AssetIndex::default();
        index
            .by_key
            .insert(("raw".to_string(), "s3://b/raw".to_string()), 1);
        index
            .by_key
            .insert(("curated".to_string(), "s3://b/curated".to_string()), 2);
        index
            .active_by_name
            .insert("raw".to_string(), (1, "raw".to_string()));
        index
            .active_by_uri
            .insert("s3://b/curated".to_string(), (2, "curated".to_string()));
        index
            .aliases
            .insert("orders".to_string(), vec![(1, "raw".to_string())]);
        index
    }

    #[test]
    fn parses_the_query_contract() {
        let query = DependenciesQuery::parse("node_id=asset%3A1&dependency_type=data").unwrap();
        assert_eq!(query.node_id.as_deref(), Some("asset:1"));
        assert_eq!(query.dependency_type, DependencyType::Data);
        let default = DependenciesQuery::parse("").unwrap();
        assert_eq!(default.dependency_type, DependencyType::Scheduling);
        let error = DependenciesQuery::parse("dependency_type=other").unwrap_err();
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("'scheduling' or 'data'"));
    }

    #[test]
    fn a_single_asset_dependency_points_at_the_dag() {
        let dep = SerializedDependency {
            source: "asset".to_string(),
            target: "d".to_string(),
            label: Some("raw".to_string()),
            dependency_type: "asset".to_string(),
            dependency_id: Some(r#"{"name":"raw","uri":"s3://b/raw"}"#.to_string()),
        };
        let resolved = resolve_dependencies(&[dep], &index());
        assert_eq!(resolved[0].node_id(), "asset:1");
        let graph =
            build_scheduling_graph(&[("d".to_string(), resolved)], &BTreeMap::new(), &index());
        let ids: Vec<&str> = graph.nodes.iter().map(|node| node.id.as_str()).collect();
        assert_eq!(ids, ["dag:d", "asset:1"]);
        assert_eq!(graph.edges.len(), 1);
        assert_eq!(graph.edges[0].source_id, "asset:1");
        assert_eq!(graph.edges[0].target_id, "dag:d");
    }

    #[test]
    fn a_dependency_on_an_unreadable_dag_is_not_visible() {
        let dep = |source: &str, target: &str, kind: &str| Dependency {
            source: source.to_string(),
            target: target.to_string(),
            label: "label".to_string(),
            dependency_type: kind.to_string(),
            dependency_id: "1".to_string(),
        };
        let readable = HashSet::from(["mine".to_string()]);
        let visible = |dep: &Dependency| dep.names_only(Some(&readable));

        assert!(visible(&dep("asset", "mine", "asset")));
        assert!(visible(&dep("mine", "asset", "asset")));
        assert!(visible(&dep("asset-alias:a", "asset", "asset")));
        assert!(visible(&dep("mine", "mine", "trigger")));
        assert!(!visible(&dep("mine", "hidden", "trigger")));
        assert!(!visible(&dep("hidden", "mine", "sensor")));
        assert!(dep("hidden", "mine", "sensor").names_only(None));
    }

    #[test]
    fn an_and_condition_becomes_a_gate() {
        let expression = json!({
            "all": [
                {"asset": {"id": 1, "name": "raw", "uri": "s3://b/raw"}},
                {"asset": {"id": 2, "name": "curated", "uri": "s3://b/curated"}}
            ]
        });
        let (nodes, edges) = upstream_assets(&expression, "dag:d", 0, &index());
        let gate = nodes
            .iter()
            .find(|node| node.node_type == NodeType::AssetCondition)
            .expect("a gate node");
        assert_eq!(gate.asset_condition_type, Some(AssetConditionType::AndGate));
        assert_eq!(edges.len(), 3);
        assert!(edges.contains(&("asset:1".to_string(), gate.id.clone())));
        assert!(edges.contains(&("asset:2".to_string(), gate.id.clone())));
        assert!(edges.contains(&(gate.id.clone(), "dag:d".to_string())));
    }

    #[test]
    fn a_single_branch_condition_has_no_gate() {
        let expression = json!({"all": [{"asset": {"id": 1, "name": "raw", "uri": "s3://b/raw"}}]});
        let (nodes, edges) = upstream_assets(&expression, "dag:d", 0, &index());
        assert_eq!(nodes.len(), 1);
        assert_eq!(edges.len(), 1);
        assert_eq!(edges.iter().next().unwrap().0, "asset:1");
    }

    #[test]
    fn unreadable_asset_nodes_and_their_edges_are_dropped() {
        let dep = SerializedDependency {
            source: "asset".to_string(),
            target: "d".to_string(),
            label: Some("gone".to_string()),
            dependency_type: "asset".to_string(),
            dependency_id: Some(r#"{"name":"gone","uri":"s3://b/gone"}"#.to_string()),
        };
        let resolved = resolve_dependencies(&[dep], &index());
        assert!(resolved.is_empty(), "an unknown asset key is not resolved");
    }

    #[test]
    fn the_entry_task_is_the_first_root() {
        let dag = json!({
            "tasks": [
                {"__var": {"task_id": "extract", "downstream_task_ids": ["load"]}},
                {"__var": {"task_id": "load", "downstream_task_ids": []}},
                {"__var": {"task_id": "cleanup", "downstream_task_ids": []}}
            ]
        });
        assert_eq!(entry_task_id(&dag).as_deref(), Some("cleanup"));
    }

    #[test]
    fn a_missing_node_is_a_404_component() {
        let graph = DependencyGraph {
            edges: vec![DependencyEdge {
                source_id: "asset:1".to_string(),
                target_id: "dag:d".to_string(),
            }],
            nodes: vec![
                DependencyNode {
                    id: "asset:1".to_string(),
                    ..DependencyNode::default()
                },
                DependencyNode {
                    id: "dag:d".to_string(),
                    ..DependencyNode::default()
                },
            ],
        };
        let error = single_component("asset:9", &graph).unwrap_err();
        assert_eq!(error.status(), 404);
        let component = single_component("dag:d", &graph).unwrap();
        assert_eq!(component.nodes.len(), 2);
        assert_eq!(component.edges.len(), 1);
    }
}
