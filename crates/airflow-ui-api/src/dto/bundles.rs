//! Dag bundle responses for the `/dag_bundles` pages (RT-28).
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/dag_bundles.py`
//! (`DagBundleResponse`, `DagBundleCollectionResponse`, `DagBundleDetailResponse`,
//! `DagBundleFileResponse`, `DagBundleFileCollectionResponse`) and
//! `datamodels/ui/dag_bundles.py` (`DagBundleCountResponse`) of Apache Airflow 3.4.1. Field
//! order and wire names match the serializers, so a payload from the REST route and one from the
//! UI BFF are interchangeable.

use serde::{Deserialize, Serialize};

/// `DagBundleResponse` (`datamodels/dag_bundles.py:29-66`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagBundleResponse {
    pub name: String,
    pub active: Option<bool>,
    pub version: Option<String>,
    pub last_refreshed: Option<String>,
    pub bundle_url: Option<String>,
    pub team_name: Option<String>,
    pub import_error_count: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagBundleCollection {
    pub dag_bundles: Vec<DagBundleResponse>,
    pub total_entries: i64,
}

/// `DagBundleDetailResponse`: the collection row plus `dag_count`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagBundleDetail {
    pub name: String,
    pub active: Option<bool>,
    pub version: Option<String>,
    pub last_refreshed: Option<String>,
    pub bundle_url: Option<String>,
    pub team_name: Option<String>,
    pub import_error_count: i64,
    pub dag_count: i64,
}

/// `DagBundleFileResponse` (`datamodels/dag_bundles.py:93-107`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagBundleFileResponse {
    pub relative_fileloc: String,
    pub dag_count: i64,
    pub last_parsed_time: Option<String>,
    pub last_parse_duration: Option<f64>,
    pub import_error_count: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagBundleFileCollection {
    pub dag_bundle_files: Vec<DagBundleFileResponse>,
    pub total_entries: i64,
}

/// `DagBundleCountResponse` (`datamodels/ui/dag_bundles.py:24-28`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagBundleCountResponse {
    pub total_entries: i64,
}
