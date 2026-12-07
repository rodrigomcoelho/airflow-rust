//! Which URL prefixes the front door sends to the Dioxus router instead of the React SPA.
//!
//! A route family is added here only when every navigable tab of the family is ported, because a
//! Dioxus shell cannot host a React tab in the same panel; an unported tab would otherwise render
//! an empty page instead of falling back. `/pools` (RT-26, ADR-123), `/connections` (RT-24) and
//! the four read-only admin pages `/configs`, `/plugins`, `/providers` and `/jobs` (RT-27) are
//! owned; `/` and `/home` are owned exact routes (RT-01). Every other URL keeps the React SPA.
//!
//! Prefixes are segment-based: `/dags` owns `/dags` and `/dags/<anything>`, never `/dagsx`.
//! Exact routes exist for the root family because `/` as a prefix would own every URL.

/// URL prefixes owned by the Dioxus UI.
pub const OWNED_PREFIXES: &[&str] = &[
    "/pools",
    "/connections",
    "/configs",
    "/plugins",
    "/providers",
    "/jobs",
];

/// Exact URLs owned by the Dioxus UI (`/` cannot be a prefix).
pub const OWNED_EXACT: &[&str] = &["/", "/home"];

/// Whether `path` is one of the exact owned URLs, ignoring one trailing slash.
pub fn owned_exactly(path: &str) -> bool {
    let path = if path == "/" {
        "/"
    } else {
        path.trim_end_matches('/')
    };
    OWNED_EXACT.contains(&path)
}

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
    owned_exactly(path) || owned_by(OWNED_PREFIXES, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ported_families_are_owned() {
        for path in [
            "/pools",
            "/connections",
            "/configs",
            "/plugins",
            "/providers",
            "/jobs",
        ] {
            assert!(owned(path), "{path}");
            assert!(owned(&format!("{path}/")), "{path}/");
        }
        assert!(owned("/"));
        assert!(owned("/home"));
        assert!(owned("/home/"));
        assert!(!owned("/required_actions"));
        assert!(!owned("/dags/canary"));
        assert!(!owned("/variables"));
        assert!(!owned("/poolsx"));
        // `/pluginsv2` is the legacy FAB-proxy prefix, not the Plugins page.
        assert!(!owned("/pluginsv2"));
        assert!(!owned("/connectionsx"));
        assert!(!owned("/homepage"));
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
