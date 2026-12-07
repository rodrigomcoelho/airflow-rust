//! Which URL prefixes the front door sends to the Dioxus router instead of the React SPA.
//!
//! Ownership lives next to each page module (`crate::pages`) and is collected here: a route family
//! is owned only when every navigable tab of the family is ported, because a Dioxus shell cannot
//! host a React tab in the same panel; an unported tab would otherwise render an empty page
//! instead of falling back. Every other URL keeps the React SPA.
//!
//! Prefixes are segment-based: `/pools` owns `/pools` and `/pools/<anything>`, never `/poolsx`.
//! An exact route (`/dags`) owns that URL only, because its children are a different unit and must
//! keep falling back to React.

use crate::pages::UNITS;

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
    // Keep the root path as `/`: trimming it would turn it into the empty prefix.
    let path = if path == "/" {
        path
    } else {
        path.trim_end_matches('/')
    };
    UNITS
        .iter()
        .any(|unit| unit.owned_routes.contains(&path) || owned_by(unit.owned_prefixes, path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_registered_route_is_owned() {
        for unit in UNITS {
            for prefix in unit.owned_prefixes {
                assert!(owned(prefix), "{prefix}");
                assert!(owned(&format!("{prefix}/")), "{prefix}/");
                assert!(!owned(&format!("{prefix}x")), "{prefix}x");
            }
            for route in unit.owned_routes {
                assert!(owned(route), "{route}");
                if *route != "/" {
                    assert!(owned(&format!("{route}/")), "{route}/");
                    assert!(!owned(&format!("{route}/child")), "{route}/child");
                }
                assert!(!owned(&format!("{route}x")), "{route}x");
            }
        }
    }

    #[test]
    fn unregistered_paths_keep_the_react_spa() {
        assert!(!owned(""));
        // `/pluginsv2` is the legacy FAB-proxy prefix, not the Plugins page.
        assert!(!owned("/pluginsv2"));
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
