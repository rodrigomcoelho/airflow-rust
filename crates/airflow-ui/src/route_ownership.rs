//! Which URL prefixes the front door sends to the Dioxus router instead of the React SPA.
//!
//! A route family is added here only when every navigable tab of the family is ported, because a
//! Dioxus shell cannot host a React tab in the same panel; an unported tab would otherwise render
//! an empty page instead of falling back. `/pools` (RT-26, ADR-123), `/dags` (RT-02), the two
//! global lists `/dag_runs` and `/task_instances` (RT-03, RT-04), `/connections` (RT-24),
//! `/variables` (RT-25) and the four read-only admin pages `/configs`, `/plugins`, `/providers`
//! and `/jobs` (RT-27) are owned; every other URL keeps the React SPA.
//!
//! Prefixes are segment-based: `/pools` owns `/pools` and `/pools/<anything>`, never `/poolsx`.
//! An exact route (`/assets`, `/dags`) owns that URL only, because its children are a different
//! unit (RT-23, RT-05+) and must keep falling back to React.

/// URL prefixes owned by the Dioxus UI.
pub const OWNED_PREFIXES: &[&str] = &[
    "/configs",
    "/connections",
    "/dag_runs",
    "/jobs",
    "/plugins",
    "/pools",
    "/providers",
    "/task_instances",
    "/variables",
];
/// Single URLs owned without their children (`/assets` is the list, `/assets/:id` is RT-23;
/// `/dags` is the list, `/dags/:id` is RT-05+).
pub const OWNED_ROUTES: &[&str] = &["/assets", "/dags"];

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
    let path = path.trim_end_matches('/');
    OWNED_ROUTES.contains(&path) || owned_by(OWNED_PREFIXES, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ported_families_are_owned() {
        for path in [
            "/configs",
            "/connections",
            "/dag_runs",
            "/dags",
            "/jobs",
            "/plugins",
            "/pools",
            "/providers",
            "/task_instances",
            "/variables",
        ] {
            assert!(owned(path), "{path}");
            assert!(owned(&format!("{path}/")), "{path}/");
        }
        assert!(owned("/assets"));
        assert!(owned("/assets/"));
        assert!(!owned("/"));
        assert!(!owned("/home"));
        assert!(!owned("/dags/canary"));
        assert!(!owned("/dags/canary/runs/1"));
        assert!(!owned("/variablesx"));
        assert!(!owned("/poolsx"));
        // `/pluginsv2` is the legacy FAB-proxy prefix, not the Plugins page.
        assert!(!owned("/pluginsv2"));
        assert!(!owned("/connectionsx"));
        assert!(!owned("/assetsx"));
    }

    #[test]
    fn the_asset_list_does_not_own_its_detail_routes() {
        // RT-23 (`/assets/:asset_id` and its state store) still renders the React page.
        assert!(!owned("/assets/1"));
        assert!(!owned("/assets/1/asset-state-store"));
        assert!(!owned("/assets/1/plugin/page"));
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
