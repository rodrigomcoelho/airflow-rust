//! Bounded in-memory cache of parsed Dag facts for the native scheduler.
//!
//! The scheduler re-reads `serialized_dag` every pass in the naive port. This cache keeps only
//! the parsed [`DagFacts`] (never the raw JSON), drops the least recently used Dag past its
//! bound, and reconciles entries by `dag_version_id`: a version change (or a deleted Dag) evicts
//! the entry, a plain version compare on purpose (ADR-033).

use std::collections::HashMap;
use std::sync::Arc;

use crate::state::DagFacts;

/// Default bound: enough for the running set of a medium deployment without unbounded growth.
pub const DEFAULT_CAPACITY: usize = 128;

struct Entry {
    version: String,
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

    pub fn capacity_from_env() -> usize {
        std::env::var("RUST_SCHEDULER_DAG_CACHE_SIZE")
            .ok()
            .and_then(|value| value.trim().parse().ok())
            .filter(|value: &usize| *value > 0)
            .unwrap_or(DEFAULT_CAPACITY)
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

    /// The cached facts when the stored version matches.
    pub fn get(&mut self, dag_id: &str, version: &str) -> Option<Arc<DagFacts>> {
        self.clock += 1;
        let clock = self.clock;
        let entry = self.entries.get_mut(dag_id)?;
        if entry.version != version {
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

    pub fn insert(&mut self, dag_id: &str, version: String, facts: Arc<DagFacts>) {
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
                facts,
                used: self.clock,
            },
        );
    }

    /// Drop entries whose Dag disappeared or whose version moved; `current` is the
    /// `(dag_id, dag_version_id)` snapshot of the database.
    pub fn reconcile(&mut self, current: &[(String, String)]) {
        let versions: HashMap<&str, &str> = current
            .iter()
            .map(|(dag_id, version)| (dag_id.as_str(), version.as_str()))
            .collect();
        self.entries
            .retain(|dag_id, entry| versions.get(dag_id.as_str()) == Some(&entry.version.as_str()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn facts() -> Arc<DagFacts> {
        Arc::new(DagFacts::from_serialized(&json!({
            "tasks": [{"__var": {"task_id": "only"}}]
        })))
    }

    #[test]
    fn entries_are_bounded_and_least_recently_used_goes_first() {
        let mut cache = DagCache::new(2);
        cache.insert("a", "1".into(), facts());
        cache.insert("b", "1".into(), facts());
        assert!(cache.get("a", "1").is_some());
        cache.insert("c", "1".into(), facts());
        assert_eq!(cache.len(), 2);
        assert!(
            cache.get("b", "1").is_none(),
            "b was the least recently used"
        );
        assert!(cache.get("a", "1").is_some());
        assert!(cache.get("c", "1").is_some());
    }

    #[test]
    fn a_version_change_is_a_miss() {
        let mut cache = DagCache::new(4);
        cache.insert("a", "1".into(), facts());
        assert!(cache.get("a", "2").is_none());
        assert!(cache.get("a", "1").is_some());
    }

    #[test]
    fn reconcile_drops_changed_and_deleted_dags_only() {
        let mut cache = DagCache::new(4);
        cache.insert("keep", "1".into(), facts());
        cache.insert("moved", "1".into(), facts());
        cache.insert("gone", "1".into(), facts());
        cache.reconcile(&[
            ("keep".to_string(), "1".to_string()),
            ("moved".to_string(), "2".to_string()),
        ]);
        assert_eq!(cache.len(), 1);
        assert!(cache.get("keep", "1").is_some());
        assert!(cache.get("moved", "1").is_none());
        assert!(cache.get("gone", "1").is_none());
    }

    #[test]
    fn a_thousand_dags_stay_within_the_bound() {
        let mut cache = DagCache::new(DEFAULT_CAPACITY);
        for index in 0..1000 {
            cache.insert(&format!("dag_{index}"), "1".into(), facts());
        }
        assert_eq!(cache.len(), DEFAULT_CAPACITY);
    }
}
