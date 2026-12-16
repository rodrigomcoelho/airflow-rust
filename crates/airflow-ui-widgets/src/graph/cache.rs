//! Layout cache keyed by graph structure, open groups, direction and DAG version.
//!
//! Upstream caches through React Query with the key
//! `["graphLayout", nodes, openGroupIds, versionNumber, edges, direction]`
//! (`useGraphLayout.ts:99`). The server equivalent hashes the serialized
//! structure instead of retaining a second copy of the graph, and sorts the open
//! group ids so a different UI ordering does not force a new layout.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock, Mutex};

use super::elk::{LayoutError, compute_layout};
use super::types::{Direction, GraphLayout, GraphStructure, LayoutOptions};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct LayoutKey {
    structure: u64,
    open_groups: Vec<String>,
    direction: Direction,
    dag_version: Option<i64>,
    text_widths: Vec<(String, u64)>,
}

/// A bounded in-process cache of ELK layouts.
///
/// The key is the FNV-1a hash of the serialized `(nodes, edges)` structure. A
/// 64-bit hash is used instead of the full structure to keep memory bounded; a
/// collision would only return a layout for a different DAG, never corrupt one.
pub struct LayoutCache {
    entries: Mutex<HashMap<LayoutKey, Arc<GraphLayout>>>,
    capacity: usize,
}

impl LayoutCache {
    /// A cache that is cleared once it holds `capacity` layouts.
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            capacity: capacity.max(1),
        }
    }

    /// Returns the cached layout or computes and stores it.
    pub fn get_or_compute(
        &self,
        structure: &GraphStructure,
        options: &LayoutOptions,
    ) -> Result<Arc<GraphLayout>, LayoutError> {
        let key = LayoutKey {
            structure: structure_hash(structure),
            open_groups: normalized_groups(&options.open_group_ids),
            direction: options.direction,
            dag_version: options.dag_version,
            text_widths: options
                .text_widths
                .iter()
                .map(|(text, width)| (text.clone(), width.to_bits()))
                .collect(),
        };

        if let Some(layout) = self
            .entries
            .lock()
            .expect("layout cache mutex")
            .get(&key)
            .cloned()
        {
            return Ok(layout);
        }

        // Compute outside the lock so one slow DAG does not block other layouts.
        let layout = Arc::new(compute_layout(structure, options)?);
        let mut entries = self.entries.lock().expect("layout cache mutex");
        if entries.len() >= self.capacity {
            entries.clear();
        }
        entries.insert(key, Arc::clone(&layout));

        Ok(layout)
    }

    /// Number of cached layouts.
    pub fn len(&self) -> usize {
        self.entries.lock().expect("layout cache mutex").len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Drops every cached layout.
    pub fn clear(&self) {
        self.entries.lock().expect("layout cache mutex").clear();
    }
}

impl Default for LayoutCache {
    fn default() -> Self {
        Self::new(64)
    }
}

/// The process-wide cache used by the server function.
pub static LAYOUT_CACHE: LazyLock<LayoutCache> = LazyLock::new(LayoutCache::default);

/// Computes (or reuses) a layout in the process-wide cache.
pub fn layout_cached(
    structure: &GraphStructure,
    options: &LayoutOptions,
) -> Result<Arc<GraphLayout>, LayoutError> {
    LAYOUT_CACHE.get_or_compute(structure, options)
}

fn normalized_groups(open_group_ids: &[String]) -> Vec<String> {
    let mut groups = open_group_ids.to_vec();
    groups.sort_unstable();
    groups.dedup();
    groups
}

fn structure_hash(structure: &GraphStructure) -> u64 {
    let mut hasher = Fnv1a::default();
    // Serialization cannot fail for these plain data types; fall back to an
    // empty structure instead of panicking if it ever does.
    if let Ok(json) = serde_json::to_vec(structure) {
        hasher.write(&json);
    }
    hasher.finish()
}

/// FNV-1a, used only for the cache key.
#[derive(Default)]
struct Fnv1a(u64);

impl Hasher for Fnv1a {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = if self.0 == 0 {
            0xcbf2_9ce4_8422_2325
        } else {
            self.0
        };
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.0 = hash;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::{GraphEdge, GraphNode, NodeType};

    fn structure(label: &str) -> GraphStructure {
        GraphStructure {
            edges: vec![GraphEdge::new("a", "b")],
            nodes: vec![
                GraphNode::new("a", label, NodeType::Task),
                GraphNode::new("b", "b", NodeType::Task),
            ],
        }
    }

    #[test]
    fn identical_inputs_hit_the_cache() {
        let cache = LayoutCache::new(4);
        let graph = structure("a");
        let options = LayoutOptions::default();

        let first = cache.get_or_compute(&graph, &options).unwrap();
        let second = cache.get_or_compute(&graph, &options).unwrap();

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn every_key_component_misses() {
        let cache = LayoutCache::new(8);
        let graph = structure("a");
        let base = LayoutOptions::default();
        cache.get_or_compute(&graph, &base).unwrap();

        let changed_structure = structure("different");
        assert!(!Arc::ptr_eq(
            &cache.get_or_compute(&graph, &base).unwrap(),
            &cache.get_or_compute(&changed_structure, &base).unwrap()
        ));

        let changed_direction = LayoutOptions {
            direction: Direction::Down,
            ..LayoutOptions::default()
        };
        assert!(!Arc::ptr_eq(
            &cache.get_or_compute(&graph, &base).unwrap(),
            &cache.get_or_compute(&graph, &changed_direction).unwrap()
        ));

        let changed_version = LayoutOptions {
            dag_version: Some(2),
            ..LayoutOptions::default()
        };
        assert!(!Arc::ptr_eq(
            &cache.get_or_compute(&graph, &base).unwrap(),
            &cache.get_or_compute(&graph, &changed_version).unwrap()
        ));

        let changed_widths = LayoutOptions {
            text_widths: [("a".to_string(), 300.0)].into(),
            ..LayoutOptions::default()
        };
        assert!(!Arc::ptr_eq(
            &cache.get_or_compute(&graph, &base).unwrap(),
            &cache.get_or_compute(&graph, &changed_widths).unwrap()
        ));

        let changed_groups = LayoutOptions {
            open_group_ids: vec!["a".to_string()],
            ..LayoutOptions::default()
        };
        assert!(!Arc::ptr_eq(
            &cache.get_or_compute(&graph, &base).unwrap(),
            &cache.get_or_compute(&graph, &changed_groups).unwrap()
        ));
    }

    #[test]
    fn open_group_order_does_not_split_the_cache_entry() {
        let cache = LayoutCache::new(4);
        let graph = structure("a");
        let first = cache
            .get_or_compute(
                &graph,
                &LayoutOptions {
                    open_group_ids: vec!["b".to_string(), "a".to_string()],
                    ..LayoutOptions::default()
                },
            )
            .unwrap();
        let second = cache
            .get_or_compute(
                &graph,
                &LayoutOptions {
                    open_group_ids: vec!["a".to_string(), "b".to_string()],
                    ..LayoutOptions::default()
                },
            )
            .unwrap();

        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn the_cache_is_bounded() {
        let cache = LayoutCache::new(2);
        for index in 0..5 {
            cache
                .get_or_compute(
                    &structure(&format!("node-{index}")),
                    &LayoutOptions::default(),
                )
                .unwrap();
        }
        assert!(cache.len() <= 2);
    }
}
