//! Which URL prefixes the front door sends to the Dioxus router instead of the React SPA.
//!
//! A route family is added here only when every navigable tab of the family is ported, because a
//! Dioxus shell cannot host a React tab in the same panel; an unported tab would otherwise render
//! an empty page instead of falling back. `/pools` was the first owned family (RT-26, ADR-123);
//! `/connections` follows (RT-24), then the two global lists `/dag_runs` and `/task_instances`
//! (RT-03, RT-04). Every other URL keeps the React SPA.
//!
//! Prefixes are segment-based: `/dags` owns `/dags` and `/dags/<anything>`, never `/dagsx`.

/// URL prefixes owned by the Dioxus UI.
pub const OWNED_PREFIXES: &[&str] = &["/pools", "/connections", "/dag_runs", "/task_instances"];

/// Whether `path` belongs to one of `prefixes`, matching whole path segments only.
///
/// The path is compared after removing one trailing slash so `/dags/` and `/dags` agree, and
/// percent-encoded segments are left encoded: ownership is a prefix decision, and an owned
/// family owns its encoded children too.
pub fn owned_by(prefixes: &[&str], path: &str) -> bool {
    let path = path.trim_end_matches('/');
    prefixes.iter().any(|prefix| {
        let prefix = prefix.trim_end_matches('/');
        path == prefix
            || path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

/// Whether the current manifest owns `path`.
pub fn owned(path: &str) -> bool {
    owned_by(OWNED_PREFIXES, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_families_and_the_global_lists_are_owned() {
        assert!(owned("/pools"));
        assert!(owned("/pools/"));
        assert!(owned("/connections"));
        assert!(owned("/dag_runs"));
        assert!(owned("/dag_runs/"));
        assert!(owned("/task_instances"));
        assert!(owned("/connections/"));
        assert!(!owned("/"));
        assert!(!owned("/home"));
        assert!(!owned("/dags/canary"));
        assert!(!owned("/variables"));
        assert!(!owned("/poolsx"));
        assert!(!owned("/dag_runsx"));
        assert!(!owned("/connectionsx"));
    }

    #[test]
    fn prefixes_match_whole_segments_only() {
        assert!(owned_by(&["/dags"], "/dags"));
        assert!(owned_by(&["/dags"], "/dags/"));
        assert!(owned_by(&["/dags"], "/dags/canary"));
        assert!(owned_by(&["/dags"], "/dags/canary/runs/1"));
        assert!(owned_by(&["/pools"], "/pools"));
        assert!(!owned_by(&["/pools"], ""));
        assert!(!owned_by(&["/dags"], "/dagsx"));
        assert!(!owned_by(&["/pool"], "/pools"));
        assert!(owned_by(&["/pools"], "/pools/"));
    }

    #[test]
    fn the_root_prefix_owns_everything() {
        assert!(owned_by(&["/"], "/"));
        assert!(owned_by(&["/"], "/dags"));
        assert!(owned_by(&[""], "/dags"));
        assert!(!owned_by(&[], "/"));
    }
}
