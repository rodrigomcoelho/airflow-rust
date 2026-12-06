//! The serialized props contract with the React island.
//!
//! Source: `airflow-core/src/airflow/ui/src/pages/ReactPlugin.tsx:16-34,92-160` (Airflow 3.4.0).
//! The React host passes the route parameters and the full API records it finds in the query
//! cache; a plugin receives the same object whether it is a route-level React app or an action
//! surface (actions add `open`, `onClose` and `triggerRef` in the island).
//!
//! Records are `serde_json::Value`, not typed DTOs: the host must hand the plugin exactly the JSON
//! the API returned, including fields a page has not typed yet. Fields with no value are omitted
//! from the JSON, matching React's `undefined`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `PluginProps` from `ReactPlugin.tsx`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginProps {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dag: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dag_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dag_run: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub map_index: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_instance: Option<Value>,
}

impl PluginProps {
    /// The route parameters every plugin slot is given before any record is fetched.
    pub fn from_params(params: &PluginParams) -> Self {
        Self {
            asset_id: params.asset_id.clone(),
            asset_uri: params.asset_uri.clone(),
            dag_id: params.dag_id.clone(),
            map_index: params.map_index.clone(),
            run_id: params.run_id.clone(),
            task_id: params.task_id.clone(),
            ..Self::default()
        }
    }

    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Fill every identifier the route carries when the caller has not supplied it.
    ///
    /// A route-level plugin gets ids even before any record query resolves; a caller that already
    /// has a full record keeps it.
    pub fn with_params(mut self, params: &PluginParams) -> Self {
        self.asset_id = self.asset_id.or_else(|| params.asset_id.clone());
        self.asset_uri = self.asset_uri.or_else(|| params.asset_uri.clone());
        self.dag_id = self.dag_id.or_else(|| params.dag_id.clone());
        self.map_index = self.map_index.or_else(|| params.map_index.clone());
        self.run_id = self.run_id.or_else(|| params.run_id.clone());
        self.task_id = self.task_id.or_else(|| params.task_id.clone());
        self
    }

    pub fn is_empty(&self) -> bool {
        self.asset.is_none()
            && self.asset_id.is_none()
            && self.asset_uri.is_none()
            && self.dag.is_none()
            && self.dag_id.is_none()
            && self.dag_run.is_none()
            && self.map_index.is_none()
            && self.run_id.is_none()
            && self.task_id.is_none()
            && self.task_instance.is_none()
    }
}

/// The route-derived identifiers shared by the React plugin, the iframe and the island payload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PluginParams {
    pub asset_id: Option<String>,
    pub asset_uri: Option<String>,
    pub dag_id: Option<String>,
    pub map_index: Option<String>,
    pub page: Option<String>,
    pub run_id: Option<String>,
    pub task_id: Option<String>,
    /// The `:..rest` splat below `/plugin/:page/*` (decoded path segments, no leading slash).
    pub splat: Vec<String>,
    /// The current query string, with or without its leading `?`; used by the iframe deep link.
    pub search: Option<String>,
    /// The current fragment, with or without its leading `#`; used by the iframe deep link.
    pub hash: Option<String>,
}

impl PluginParams {
    pub fn props(&self) -> PluginProps {
        PluginProps::from_params(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_wire_names_are_the_camel_case_react_ones() {
        let props = PluginProps {
            asset_id: Some("asset:1".into()),
            asset_uri: Some("s3://bucket/key".into()),
            dag_id: Some("etl".into()),
            map_index: Some("-1".into()),
            run_id: Some("manual__1".into()),
            task_id: Some("consume".into()),
            dag: Some(json!({"dag_id": "etl"})),
            ..Default::default()
        };
        let json = props.to_json();
        for field in [
            "assetId", "assetUri", "dagId", "mapIndex", "runId", "taskId", "dag",
        ] {
            assert!(json.get(field).is_some(), "missing {field}");
        }
        for field in ["asset_id", "dag_id", "map_index", "run_id", "task_id"] {
            assert!(json.get(field).is_none(), "snake_case leaked: {field}");
        }
    }

    #[test]
    fn absent_fields_are_omitted_like_react_undefined() {
        let json = PluginProps::default().to_json();
        assert_eq!(json, json!({}));
    }

    #[test]
    fn params_fill_every_route_identifier() {
        let params = PluginParams {
            asset_id: Some("a".into()),
            dag_id: Some("d".into()),
            map_index: Some("2".into()),
            run_id: Some("r".into()),
            task_id: Some("t".into()),
            ..Default::default()
        };
        let props = params.props();
        assert_eq!(props.asset_id.as_deref(), Some("a"));
        assert_eq!(props.dag_id.as_deref(), Some("d"));
        assert_eq!(props.map_index.as_deref(), Some("2"));
        assert_eq!(props.run_id.as_deref(), Some("r"));
        assert_eq!(props.task_id.as_deref(), Some("t"));
    }
}
