//! Bounded in-memory cache of parsed Dag facts for the native scheduler.
//!
//! The scheduler re-reads `serialized_dag` every pass in the naive port. This cache keeps only
//! the parsed [`DagFacts`] (never the raw JSON), drops the least recently used Dag past its
//! bound, and reconciles entries by `(dag_version_id, dag_hash)`: a version change, an in-place
//! rewrite of the same version (the serialized Dag can be rewritten while no task instance is
//! pinned to it) or a deleted Dag evicts the entry.

use std::collections::HashMap;
use std::sync::Arc;

use crate::state::DagFacts;

/// `[scheduler] dag_cache_size` as 3.4.1 ships it.
pub const DEFAULT_CAPACITY: usize = 512;

struct Entry {
    version: String,
    hash: String,
    facts: Arc<DagFacts>,
    used: u64,
}

pub struct DagCache {
    capacity: usize,
    clock: u64,
    entries: HashMap<String, Entry>,
}

impl DagCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            clock: 0,
            entries: HashMap::new(),
        }
    }

    /// `[scheduler] dag_cache_size`; `RUST_SCHEDULER_DAG_CACHE_SIZE` overrides it.
    /// shortcut: `dag_cache_ttl` (0, off, by default) is not applied; add it if someone sets it.
    pub fn configured_capacity() -> Result<usize, crate::port::SchedulerError> {
        let set = std::env::var("RUST_SCHEDULER_DAG_CACHE_SIZE")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| airflow_config::get("scheduler", "dag_cache_size"));
        parse_capacity(set.as_deref()).map_err(crate::port::SchedulerError::Config)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn dag_ids(&self) -> Vec<String> {
        self.entries.keys().cloned().collect()
    }

    /// The cached facts when the stored version and hash match.
    pub fn get(&mut self, dag_id: &str, version: &str, hash: &str) -> Option<Arc<DagFacts>> {
        self.clock += 1;
        let clock = self.clock;
        let entry = self.entries.get_mut(dag_id)?;
        if entry.version != version || entry.hash != hash {
            return None;
        }
        entry.used = clock;
        Some(entry.facts.clone())
    }

    /// The cached facts without a version check: the pass reconcile validated the versions.
    pub fn peek(&mut self, dag_id: &str) -> Option<Arc<DagFacts>> {
        self.clock += 1;
        let clock = self.clock;
        let entry = self.entries.get_mut(dag_id)?;
        entry.used = clock;
        Some(entry.facts.clone())
    }

    pub fn insert(&mut self, dag_id: &str, version: String, hash: String, facts: Arc<DagFacts>) {
        self.clock += 1;
        if !self.entries.contains_key(dag_id)
            && self.entries.len() >= self.capacity
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(id, _)| id.clone())
        {
            self.entries.remove(&oldest);
        }
        self.entries.insert(
            dag_id.to_string(),
            Entry {
                version,
                hash,
                facts,
                used: self.clock,
            },
        );
    }

    /// Drop entries whose Dag disappeared or whose version/hash moved; `current` is the
    /// `(dag_id, dag_version_id, dag_hash)` snapshot of the database.
    pub fn reconcile(&mut self, current: &[(String, String, String)]) {
        let versions: HashMap<&str, (&str, &str)> = current
            .iter()
            .map(|(dag_id, version, hash)| (dag_id.as_str(), (version.as_str(), hash.as_str())))
            .collect();
        self.entries.retain(|dag_id, entry| {
            versions.get(dag_id.as_str()) == Some(&(entry.version.as_str(), entry.hash.as_str()))
        });
    }
}

/// 3.4.1 `_create_scheduler_dag_bag`: 0 means no size limit, a negative or unreadable value is
/// an error.
fn parse_capacity(value: Option<&str>) -> Result<usize, String> {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        None => Ok(DEFAULT_CAPACITY),
        Some(value) => match value.parse::<usize>() {
            Ok(0) => Ok(usize::MAX),
            Ok(size) => Ok(size),
            Err(_) => Err(format!(
                "[scheduler] dag_cache_size must be greater than or equal to 0, got {value:?}"
            )),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn facts() -> Arc<DagFacts> {
        let data = json!({"dag": {"tasks": [{"__var": {"task_id": "only"}}]}});
        let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
        Arc::new(DagFacts::from_tasks(&tasks, data.get("dag").unwrap()))
    }

    #[test]
    fn entries_are_bounded_and_least_recently_used_go_first() {
        let mut cache = DagCache::new(2);
        cache.insert("a", "1".into(), "h".into(), facts());
        cache.insert("b", "1".into(), "h".into(), facts());
        assert!(cache.get("a", "1", "h").is_some());
        cache.insert("c", "1".into(), "h".into(), facts());
        assert_eq!(cache.len(), 2);
        assert!(
            cache.get("b", "1", "h").is_none(),
            "b was the least recently used"
        );
        assert!(cache.get("a", "1", "h").is_some());
        assert!(cache.get("c", "1", "h").is_some());
    }

    #[test]
    fn the_configured_size_reads_as_in_3_4_1() {
        assert_eq!(parse_capacity(None), Ok(DEFAULT_CAPACITY));
        assert_eq!(parse_capacity(Some("2000")), Ok(2000));
        assert_eq!(parse_capacity(Some("0")), Ok(usize::MAX));
        assert!(parse_capacity(Some("-1")).is_err());
        assert!(parse_capacity(Some("many")).is_err());
    }

    #[test]
    fn a_version_change_is_a_miss() {
        let mut cache = DagCache::new(4);
        cache.insert("a", "1".into(), "h".into(), facts());
        assert!(cache.get("a", "2", "h").is_none());
        assert!(cache.get("a", "1", "h").is_some());
    }

    #[test]
    fn an_in_place_rewrite_under_the_same_version_is_a_miss() {
        // A serialized Dag is rewritten in place under the same dag_version_id while no task
        // instance is pinned to it; only the hash tells the two documents apart.
        let mut cache = DagCache::new(4);
        cache.insert("a", "1".into(), "hash_v1".into(), facts());
        assert!(cache.get("a", "1", "hash_v2").is_none());
        assert!(cache.get("a", "1", "hash_v1").is_some());
    }

    #[test]
    fn reconcile_drops_changed_and_deleted_dags_only() {
        let mut cache = DagCache::new(4);
        cache.insert("keep", "1".into(), "h1".into(), facts());
        cache.insert("moved", "1".into(), "h1".into(), facts());
        cache.insert("rewritten", "1".into(), "h1".into(), facts());
        cache.insert("gone", "1".into(), "h1".into(), facts());
        cache.reconcile(&[
            ("keep".to_string(), "1".to_string(), "h1".to_string()),
            ("moved".to_string(), "2".to_string(), "h1".to_string()),
            ("rewritten".to_string(), "1".to_string(), "h2".to_string()),
        ]);
        assert_eq!(cache.len(), 1);
        assert!(cache.get("keep", "1", "h1").is_some());
        assert!(cache.get("moved", "1", "h1").is_none());
        assert!(cache.get("rewritten", "1", "h1").is_none());
        assert!(cache.get("gone", "1", "h1").is_none());
    }

    #[test]
    fn the_cache_stays_bounded_with_1000_dags() {
        let dag = json!({
            "catchup": false,
            "dagrun_timeout": {"__type": "timedelta", "__var": 3600.0},
            "tasks": (0..8).map(|n| json!({"__var": {
                "task_id": format!("task_{n}"),
                "task_type": "BashOperator",
                "downstream_task_ids": [format!("task_{}", n + 1)],
                "trigger_rule": "all_success",
                "retry_delay": 300.0,
            }})).collect::<Vec<_>>(),
        });
        let data = json!({"dag": dag});
        let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
        let serialized_bytes = data.to_string().len();
        let rss_before = process_rss_kib();
        let mut cache = DagCache::new(DEFAULT_CAPACITY);
        for index in 0..1000 {
            cache.insert(
                &format!("dag_{index}"),
                "1".into(),
                "h".into(),
                Arc::new(DagFacts::from_tasks(&tasks, data.get("dag").unwrap())),
            );
        }
        let rss_after = process_rss_kib();
        println!(
            "1000 Dags, cache bound {}: RSS {} -> {} KiB (delta {} KiB); one serialized Dag is {} bytes",
            DEFAULT_CAPACITY,
            rss_before.unwrap_or(0),
            rss_after.unwrap_or(0),
            rss_after
                .unwrap_or(0)
                .saturating_sub(rss_before.unwrap_or(0)),
            serialized_bytes,
        );
        assert_eq!(cache.len(), DEFAULT_CAPACITY);
    }

    /// The test process RSS in KiB (`ps`), so the bound above is reported with a real number.
    fn process_rss_kib() -> Option<u64> {
        let pid = std::process::id().to_string();
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()?;
        String::from_utf8_lossy(&out.stdout).trim().parse().ok()
    }
}
