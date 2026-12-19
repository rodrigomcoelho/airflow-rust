//! `applies_to` scoping, ported from `src/utils/pluginAppliesTo.ts` (Airflow 3.4.0).
//!
//! The rules, restated because they are easy to "fix" while porting:
//!
//! - values are OR within one path and AND across paths, but only across paths the current
//!   destination can evaluate;
//! - an unqualified path is rooted at the entity the `destination` is about; a first segment
//!   naming a related record (`dag`, `dag_run`, `task`, `task_instance`, `asset`) re-roots it;
//! - a path whose root record the surface does not have is **skipped** (`undefined`), not false.
//!   This is what lets one block serve a Dag-level and a task-level destination;
//! - a field that does not exist is also skipped. At match time a typo is indistinguishable
//!   from a field only a sibling record has; the Python loader catches typos at load time;
//! - an empty array is a definite "no values", so the path matches nothing (the record answered);
//! - an array fans out; only string/bool/number leaves are comparable. A path that stops on an
//!   object or `null` answers "no match" rather than "unevaluable";
//! - a contribution with no criteria shows everywhere, and a scoped contribution is withheld
//!   while the context is loading (`isAppliesToPending`), so it cannot flicker in after first
//!   paint.
//!
//! `applies_to` is display gating only, never authorization
//! (`docs/administration-and-deployment/plugins.rst`, "Security").

use serde_json::Value;

use crate::plugins::types::{AppliesTo, ExternalView, PluginAction, PluginResponse, ReactApp};

/// The records the current route resolved, as the API returns them.
///
/// Keeping them as `serde_json::Value` rather than the full DTOs is deliberate: a path may
/// address any field the REST response has, and `applies_to` is judged by the API's own JSON.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AppliesToContext {
    pub asset: Option<Value>,
    pub dag: Option<Value>,
    pub dag_run: Option<Value>,
    pub task: Option<Value>,
    pub task_instance: Option<Value>,
    /// True while a record the route *does* have is still being fetched.
    pub is_loading: bool,
}

impl AppliesToContext {
    pub fn is_loaded(&self) -> bool {
        !self.is_loading
    }
}

/// The record half of a table row or header card's scoping context.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EntityContext {
    pub dag: Option<Value>,
    pub dag_run: Option<Value>,
    pub task_instance: Option<Value>,
}

/// Which record an unqualified path is rooted at, keyed by the destination the API spells.
fn entity_root(destination: &str) -> Option<&'static str> {
    match destination {
        "asset" => Some("asset"),
        "dag" | "dag_overview" => Some("dag"),
        "dag_run" => Some("dag_run"),
        "task" | "task_overview" => Some("task"),
        "task_instance" => Some("task_instance"),
        _ => None,
    }
}

/// A related record named as the first segment of a path.
fn prefix_root(head: &str) -> Option<&'static str> {
    match head {
        "asset" => Some("asset"),
        "dag" => Some("dag"),
        "dag_run" => Some("dag_run"),
        "task" => Some("task"),
        "task_instance" => Some("task_instance"),
        _ => None,
    }
}

fn root_value<'a>(name: &str, context: &'a AppliesToContext) -> Option<&'a Value> {
    match name {
        "asset" => context.asset.as_ref(),
        "dag" => context.dag.as_ref(),
        "dag_run" => context.dag_run.as_ref(),
        "task" => context.task.as_ref(),
        "task_instance" => context.task_instance.as_ref(),
        _ => None,
    }
}

/// `Resolution` in `pluginAppliesTo.ts:81`: missing = the page cannot judge, empty = judgeable
/// and nothing matched.
enum Resolution {
    Missing,
    Found(Vec<Value>),
}

fn resolve_path(path: &str, destination: Option<&str>, context: &AppliesToContext) -> Resolution {
    let mut segments = path.split('.');
    let head = segments.next().unwrap_or_default();
    let tail: Vec<&str> = segments.collect();
    let named_root = prefix_root(head);
    let is_qualified = named_root.is_some() && !tail.is_empty();

    let root_name = if is_qualified {
        named_root
    } else {
        destination.and_then(entity_root)
    };
    let Some(root) = root_name.and_then(|name| root_value(name, context)) else {
        return Resolution::Missing;
    };

    let walk: Vec<&str> = if is_qualified {
        tail
    } else {
        path.split('.').collect()
    };
    let mut nodes: Vec<Value> = vec![root.clone()];

    for segment in walk {
        if nodes.is_empty() {
            // The previous segment was present but fanned out to nothing (a Dag with no tags):
            // a definite "no values", not a path this page cannot judge.
            return Resolution::Found(Vec::new());
        }

        let mut next = Vec::new();
        let mut readable = false;
        for node in nodes {
            if let Value::Object(map) = node
                && let Some(value) = map.get(segment)
            {
                readable = true;
                match value {
                    Value::Array(values) => next.extend(values.iter().cloned()),
                    other => next.push(other.clone()),
                }
            }
        }

        if !readable {
            // Indistinguishable from an author typo at runtime, so unevaluable. `operator`
            // exists on a task instance but not a task, and a block naming both sources must
            // still work on both pages; the cost is that a typo widens the scope.
            return Resolution::Missing;
        }
        nodes = next;
    }

    Resolution::Found(nodes)
}

/// JS `String(value)` for the leaf types the matcher compares.
fn comparable(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Bool(value) => Some(value.to_string()),
        Value::Number(value) => Some(
            value
                .as_i64()
                .map(|number| number.to_string())
                .or_else(|| value.as_u64().map(|number| number.to_string()))
                .unwrap_or_else(|| value.to_string()),
        ),
        _ => None,
    }
}

fn matches_path(
    path: &str,
    allowed: &[String],
    destination: Option<&str>,
    context: &AppliesToContext,
) -> Option<bool> {
    match resolve_path(path, destination, context) {
        Resolution::Missing => None,
        Resolution::Found(values) => Some(values.iter().any(|value| {
            comparable(value).is_some_and(|value| allowed.iter().any(|allowed| allowed == &value))
        })),
    }
}

/// Whether a contribution configures any non-empty path.
pub fn has_criteria(applies_to: Option<&AppliesTo>) -> bool {
    applies_to.is_some_and(|applies_to| applies_to.values().any(|values| !values.is_empty()))
}

/// Whether a contribution should be withheld while the records its paths need are in flight.
pub fn is_pending(applies_to: Option<&AppliesTo>, context: &AppliesToContext) -> bool {
    has_criteria(applies_to) && context.is_loading
}

/// [`matchesAppliesTo`](pluginAppliesTo.ts:229): missing `applies_to` (or no paths) shows
/// everywhere; otherwise every evaluable path must match.
pub fn matches_applies_to(
    applies_to: Option<&AppliesTo>,
    destination: Option<&str>,
    context: &AppliesToContext,
) -> bool {
    let Some(applies_to) = applies_to else {
        return true;
    };
    applies_to
        .iter()
        .filter(|(_, allowed)| !allowed.is_empty())
        .filter_map(|(path, allowed)| matches_path(path, allowed, destination, context))
        .all(|verdict| verdict)
}

/// The visibility predicate shared by views and actions: matching destination, not pending, and
/// admitted by `applies_to`.
pub trait ScopableView {
    fn applies_to(&self) -> Option<&AppliesTo>;
    fn destination_str(&self) -> Option<&'static str>;
}

impl ScopableView for ExternalView {
    fn applies_to(&self) -> Option<&AppliesTo> {
        self.applies_to.as_ref()
    }

    fn destination_str(&self) -> Option<&'static str> {
        ExternalView::destination_str(self)
    }
}

impl ScopableView for ReactApp {
    fn applies_to(&self) -> Option<&AppliesTo> {
        self.applies_to.as_ref()
    }

    fn destination_str(&self) -> Option<&'static str> {
        ReactApp::destination_str(self)
    }
}

impl ScopableView for PluginAction {
    fn applies_to(&self) -> Option<&AppliesTo> {
        PluginAction::applies_to(self)
    }

    fn destination_str(&self) -> Option<&'static str> {
        Some(PluginAction::destination_str(self))
    }
}

/// Whether `view` may render for `destination` with this context.
pub fn is_visible<V: ScopableView + ?Sized>(
    view: &V,
    destination: &str,
    context: &AppliesToContext,
) -> bool {
    view.destination_str() == Some(destination)
        && !is_pending(view.applies_to(), context)
        && matches_applies_to(view.applies_to(), Some(destination), context)
}

/// `filterScopedViews`: keep the contributions for this destination that are admitted.
pub fn filter_visible<'a, V: ScopableView>(
    views: impl IntoIterator<Item = &'a V>,
    destination: &str,
    context: &AppliesToContext,
) -> Vec<&'a V> {
    views
        .into_iter()
        .filter(|view| is_visible(*view, destination, context))
        .collect()
}

/// Every `external_views` element with a `url_route`, scoped for `destination`, in the order
/// `usePluginTabs` walks them (`plugin -> external_views then react_apps`).
pub fn scoped_views<'a>(
    plugins: &'a [PluginResponse],
    destination: &str,
    context: &AppliesToContext,
) -> Vec<ViewRef<'a>> {
    let mut views = Vec::new();
    for plugin in plugins {
        views.extend(
            plugin
                .external_views
                .iter()
                .filter(|view| view.tab_route().is_some())
                .map(ViewRef::External),
        );
        views.extend(
            plugin
                .react_apps
                .iter()
                .filter(|app| app.tab_route().is_some())
                .map(ViewRef::React),
        );
    }
    views.retain(|view| is_visible(view, destination, context));
    views
}

/// A borrowed view from either contribution kind, for the tab builder.
#[derive(Clone, Copy, Debug)]
pub enum ViewRef<'a> {
    External(&'a ExternalView),
    React(&'a ReactApp),
}

impl<'a> ViewRef<'a> {
    pub fn name(&self) -> &'a str {
        match self {
            Self::External(view) => &view.name,
            Self::React(view) => &view.name,
        }
    }

    pub fn url_route(&self) -> &'a str {
        match self {
            Self::External(view) => view.tab_route().unwrap_or_default(),
            Self::React(view) => view.tab_route().unwrap_or_default(),
        }
    }

    pub fn icon_for(&self, dark: bool) -> Option<&'a str> {
        match self {
            Self::External(view) => view.icon_for(dark),
            Self::React(view) => view.icon_for(dark),
        }
    }

    /// The light-mode `icon` field, which is what upstream requires for `show_icon_with_label`.
    pub fn icon(&self) -> Option<&'a str> {
        match self {
            Self::External(view) => view.icon.as_deref(),
            Self::React(view) => view.icon.as_deref(),
        }
    }

    pub fn show_icon_with_label(&self) -> bool {
        match self {
            Self::External(view) => view.show_icon_with_label == Some(true),
            Self::React(view) => view.show_icon_with_label == Some(true),
        }
    }
}

impl ScopableView for ViewRef<'_> {
    fn applies_to(&self) -> Option<&AppliesTo> {
        match self {
            Self::External(view) => view.applies_to(),
            Self::React(view) => view.applies_to(),
        }
    }

    fn destination_str(&self) -> Option<&'static str> {
        match self {
            Self::External(view) => view.destination_str(),
            Self::React(view) => view.destination_str(),
        }
    }
}

/// `mergeAppliesToContext`: the row's record wins for the entity it *is*; the route's Dag wins
/// only when it is the same Dag, because a details record is richer than a list row.
pub fn merge_applies_to_context(
    route: AppliesToContext,
    record: EntityContext,
) -> AppliesToContext {
    let dag = match (record.dag, route.dag) {
        (Some(record_dag), Some(route_dag)) => {
            // Upstream compares `dag_id`s: the richer route record wins for the same Dag, and a
            // record with no id (both `undefined`) counts as the same Dag.
            if dag_id(&record_dag) == dag_id(&route_dag) {
                Some(route_dag)
            } else {
                Some(record_dag)
            }
        }
        (Some(record_dag), None) => Some(record_dag),
        (None, route_dag) => route_dag,
    };
    AppliesToContext {
        asset: route.asset,
        dag,
        dag_run: record.dag_run.or(route.dag_run),
        is_loading: route.is_loading,
        task: route.task,
        task_instance: record.task_instance.or(route.task_instance),
    }
}

fn dag_id(value: &Value) -> Option<&str> {
    value.get("dag_id").and_then(Value::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dag(dag_id: &str, tags: &[&str]) -> Value {
        json!({
            "dag_id": dag_id,
            "is_paused": false,
            "tags": tags.iter().map(|name| json!({"name": name})).collect::<Vec<_>>(),
        })
    }

    fn applies_to(path: &str, values: &[&str]) -> AppliesTo {
        let mut map = AppliesTo::new();
        map.insert(
            path.to_string(),
            values.iter().map(|v| (*v).to_string()).collect(),
        );
        map
    }

    fn dag_context() -> AppliesToContext {
        AppliesToContext {
            dag: Some(dag("etl_sales", &["ml", "prod"])),
            ..Default::default()
        }
    }

    fn dag_run_context() -> AppliesToContext {
        AppliesToContext {
            dag: Some(dag("etl_sales", &["ml", "prod"])),
            dag_run: Some(
                json!({"dag_id": "etl_sales", "dag_run_id": "manual__1", "state": "failed"}),
            ),
            ..Default::default()
        }
    }

    fn task_instance_context() -> AppliesToContext {
        AppliesToContext {
            dag: Some(dag("etl_sales", &["ml"])),
            dag_run: Some(
                json!({"dag_id": "etl_sales", "dag_run_id": "manual__1", "state": "failed"}),
            ),
            task_instance: Some(json!({
                "dag_id": "etl_sales",
                "map_index": -1,
                "operator": "KubernetesPodOperator",
                "state": "failed",
                "task_id": "train_model",
                "try_number": 2,
            })),
            ..Default::default()
        }
    }

    #[test]
    fn no_criteria_shows_everywhere() {
        assert!(matches_applies_to(
            None,
            Some("dag_run"),
            &dag_run_context()
        ));
        let empty = AppliesTo::new();
        assert!(matches_applies_to(
            Some(&empty),
            Some("dag_run"),
            &dag_run_context()
        ));
    }

    #[test]
    fn an_unqualified_path_is_rooted_at_the_destination_entity() {
        let criterion = applies_to("state", &["failed"]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &dag_run_context()
        ));
        assert!(!matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &AppliesToContext {
                dag_run: Some(json!({"state": "success"})),
                ..Default::default()
            }
        ));
    }

    #[test]
    fn values_are_or_within_a_path() {
        let criterion = applies_to("state", &["failed", "upstream_failed"]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &dag_run_context()
        ));
    }

    #[test]
    fn non_string_leaves_compare_as_strings() {
        let context = task_instance_context();
        for (path, values) in [
            ("try_number", ["2"]),
            ("map_index", ["-1"]),
            ("state", ["failed"]),
        ] {
            let criterion = applies_to(path, &values);
            assert!(
                matches_applies_to(Some(&criterion), Some("task_instance"), &context),
                "{path}"
            );
        }
        let paused = applies_to("is_paused", &["false"]);
        assert!(matches_applies_to(
            Some(&paused),
            Some("dag"),
            &dag_context()
        ));
    }

    #[test]
    fn qualified_paths_reach_related_records() {
        let criterion = applies_to("dag.dag_id", &["etl_sales"]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &dag_run_context()
        ));
        let other = applies_to("dag.dag_id", &["other"]);
        assert!(!matches_applies_to(
            Some(&other),
            Some("dag_run"),
            &dag_run_context()
        ));
    }

    #[test]
    fn arrays_fan_out_and_an_empty_array_is_a_definite_no() {
        let criterion = applies_to("dag.tags.name", &["ml"]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &dag_run_context()
        ));
        let missing = applies_to("dag.tags.name", &["finance"]);
        assert!(!matches_applies_to(
            Some(&missing),
            Some("dag_run"),
            &dag_run_context()
        ));
        let empty = matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &AppliesToContext {
                dag: Some(dag("etl_sales", &[])),
                ..Default::default()
            },
        );
        assert!(!empty, "an untagged Dag has definitively answered");
    }

    #[test]
    fn a_missing_root_is_skipped_not_failed() {
        let criterion = applies_to("task_instance.state", &["failed"]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("dag"),
            &dag_context()
        ));
        let asset = applies_to("asset.name", &["orders"]);
        assert!(matches_applies_to(
            Some(&asset),
            Some("dag"),
            &dag_context()
        ));
        let nav = applies_to("state", &["failed"]);
        assert!(matches_applies_to(
            Some(&nav),
            Some("nav"),
            &dag_run_context()
        ));
    }

    #[test]
    fn a_missing_field_is_skipped() {
        let criterion = applies_to("operator", &["KubernetesPodOperator"]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("task"),
            &dag_context()
        ));
    }

    #[test]
    fn inherited_members_do_not_exist_on_json_objects() {
        let criterion = applies_to("toString", &["[object Object]"]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &dag_run_context()
        ));
    }

    #[test]
    fn a_path_stopping_on_an_object_matches_nothing() {
        let criterion = applies_to("dag.tags", &["ml"]);
        assert!(!matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &dag_run_context()
        ));
        let null_state = applies_to("state", &["failed"]);
        assert!(!matches_applies_to(
            Some(&null_state),
            Some("dag_run"),
            &AppliesToContext {
                dag_run: Some(json!({"state": null})),
                ..Default::default()
            }
        ));
    }

    #[test]
    fn paths_are_anded_only_when_both_are_evaluable() {
        let both = {
            let mut map = applies_to("dag.tags.name", &["ml"]);
            map.extend(applies_to("state", &["failed"]));
            map
        };
        assert!(matches_applies_to(
            Some(&both),
            Some("dag_run"),
            &dag_run_context()
        ));
        let mut failing = applies_to("dag.tags.name", &["finance"]);
        failing.extend(applies_to("state", &["failed"]));
        assert!(!matches_applies_to(
            Some(&failing),
            Some("dag_run"),
            &dag_run_context()
        ));
    }

    #[test]
    fn one_block_serves_task_and_task_instance() {
        let block = {
            let mut map = applies_to("operator", &["KubernetesPodOperator"]);
            map.extend(applies_to(
                "task.class_ref.class_name",
                &["KubernetesPodOperator"],
            ));
            map
        };
        let task_context = AppliesToContext {
            dag: Some(dag("etl_sales", &["ml"])),
            task: Some(json!({"operator_name": "KubernetesPodOperator"})),
            ..Default::default()
        };
        assert!(matches_applies_to(
            Some(&block),
            Some("task"),
            &task_context
        ));
        let instance_block = applies_to("operator", &["KubernetesPodOperator"]);
        assert!(matches_applies_to(
            Some(&instance_block),
            Some("task_instance"),
            &task_instance_context()
        ));
    }

    #[test]
    fn empty_value_lists_are_ignored() {
        let criterion = applies_to("state", &[]);
        assert!(matches_applies_to(
            Some(&criterion),
            Some("dag_run"),
            &dag_run_context()
        ));
        assert!(!has_criteria(Some(&criterion)));
    }

    #[test]
    fn has_criteria_ignores_empty_blocks_and_empty_lists() {
        let empty = AppliesTo::new();
        assert!(!has_criteria(None));
        assert!(!has_criteria(Some(&empty)));
        let mixed = {
            let mut map = applies_to("dag.dag_id", &[]);
            map.extend(applies_to("state", &["failed"]));
            map
        };
        assert!(has_criteria(Some(&mixed)));
    }

    #[test]
    fn pending_only_withholds_scoped_contributions() {
        let loading = AppliesToContext {
            is_loading: true,
            ..Default::default()
        };
        assert!(!is_pending(None, &loading));
        let empty = AppliesTo::new();
        assert!(!is_pending(Some(&empty), &loading));
        let scoped = applies_to("state", &["failed"]);
        assert!(is_pending(Some(&scoped), &loading));
        assert!(!is_pending(Some(&scoped), &dag_run_context()));
    }

    #[test]
    fn filter_visible_applies_destination_and_scoping() {
        let views = vec![
            ReactApp {
                name: "overview".into(),
                destination: Some(crate::plugins::types::ReactAppDestination::DagOverview),
                applies_to: Some(applies_to("dag.tags.name", &["ml"])),
                ..Default::default()
            },
            ReactApp {
                name: "other".into(),
                destination: Some(crate::plugins::types::ReactAppDestination::Dashboard),
                ..Default::default()
            },
        ];
        let visible = filter_visible(&views, "dag_overview", &dag_context());
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].name, "overview");
    }

    #[test]
    fn merge_lets_the_row_win_and_keeps_the_richer_same_dag() {
        let route = dag_run_context();
        let row_run = json!({"dag_id": "etl_sales", "dag_run_id": "manual__2", "state": "success"});
        let merged = merge_applies_to_context(
            route.clone(),
            EntityContext {
                dag_run: Some(row_run.clone()),
                ..Default::default()
            },
        );
        assert_eq!(merged.dag_run, Some(row_run));

        let row_dag = dag("etl_sales", &["sales"]);
        let merged = merge_applies_to_context(
            route,
            EntityContext {
                dag: Some(row_dag),
                ..Default::default()
            },
        );
        assert_eq!(
            merged.dag,
            dag_context().dag,
            "the route keeps the richer record"
        );

        let other_dag = dag("other", &["ml"]);
        let merged = merge_applies_to_context(
            dag_context(),
            EntityContext {
                dag: Some(other_dag.clone()),
                ..Default::default()
            },
        );
        assert_eq!(merged.dag, Some(other_dag));

        let merged = merge_applies_to_context(dag_run_context(), EntityContext::default());
        assert!(merged.dag_run.is_some());
        assert!(merged.dag.is_some());

        let merged = merge_applies_to_context(
            AppliesToContext {
                is_loading: true,
                ..Default::default()
            },
            EntityContext::default(),
        );
        assert!(merged.is_loading);
    }
}
