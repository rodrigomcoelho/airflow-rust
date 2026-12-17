//! Which URL prefixes the front door sends to the Dioxus router instead of the React SPA.
//!
//! Ownership lives next to each page module (`crate::pages`) and is collected here: a route family
//! is owned only when every navigable tab of the family is ported, because a Dioxus shell cannot
//! host a React tab in the same panel; an unported tab would otherwise render an empty page
//! instead of falling back. Every other URL keeps the React SPA.
//!
//! Prefixes are segment-based: `/pools` owns `/pools` and `/pools/<anything>`, never `/poolsx`.
//! A prefix may also name a dynamic segment (`:param`) below a fixed one, which matches exactly
//! one non-empty segment: `/dags/:dag_id/plugin` owns the plugin subtree of any Dag without
//! taking that Dag's other tabs. An exact route (`/dags`) owns that URL only, because its
//! children are a different unit and must keep falling back to React. An exact route may also
//! name a dynamic segment (`:param`), which matches exactly one path segment; that owns a
//! parameterized route without taking its sibling tabs, so a partial detail family can hand only
//! its ported tabs to Dioxus. A parameter the router types as a number (`NUMERIC_PARAMS`) only
//! matches when the segment parses, so a literal sibling such as `/mapped/details` is never
//! captured by `/mapped/:map_index`.

use crate::pages::UNITS;

/// Whether `path` belongs to one of `prefixes`, matching whole path segments only.
///
/// The path is compared after removing one trailing slash so `/dags/` and `/dags` agree, and
/// percent-encoded segments are left encoded: ownership is a prefix decision, and an owned
/// family owns its encoded children too. A `:param` prefix segment matches exactly one non-empty
/// segment; the remaining path after the prefix is owned as-is.
pub fn owned_by(prefixes: &[&str], path: &str) -> bool {
    let path = path.trim_end_matches('/');
    prefixes
        .iter()
        .any(|prefix| prefix_matches(prefix.trim_end_matches('/'), path))
}

/// Whether every segment of `pattern` matches the leading segments of `path`.
///
/// An empty pattern (the root prefix `/`) owns every path, and the pattern may end before the
/// path does; that is the prefix rule. `:param` matches exactly one non-empty segment; a numeric
/// parameter (`NUMERIC_PARAMS`) must parse, like [`route_matches`].
fn prefix_matches(pattern: &str, path: &str) -> bool {
    if pattern.is_empty() || pattern == path {
        return true;
    }
    let mut pattern = pattern.split('/');
    let mut path = path.split('/');
    loop {
        match pattern.next() {
            None => return true,
            Some(segment) => {
                if let Some(name) = segment.strip_prefix(':') {
                    let Some(actual) = path.next().filter(|actual| !actual.is_empty()) else {
                        return false;
                    };
                    if NUMERIC_PARAMS.contains(&name) && actual.parse::<i32>().is_err() {
                        return false;
                    }
                } else if path.next() != Some(segment) {
                    return false;
                }
            }
        }
    }
}

/// Whether the current manifest owns `path`.
pub fn owned(path: &str) -> bool {
    // Keep the root path as `/`: trimming it would turn it into the empty prefix.
    let path = if path == "/" {
        path
    } else {
        path.trim_end_matches('/')
    };
    UNITS.iter().any(|unit| {
        unit.owned_routes
            .iter()
            .any(|route| route_matches(route, path))
            || owned_by(unit.owned_prefixes, path)
    })
}

/// Route parameters the Dioxus router declares as numbers. Without the parse check the pattern
/// `/mapped/:map_index` would also match the literal `details` tab route.
const NUMERIC_PARAMS: &[&str] = &["map_index"];

/// Whether `pattern` matches all of `path`: every segment is compared, a `:param` segment matches
/// exactly one non-empty segment (and a numeric parameter one that parses), and no extra or
/// missing segment is accepted.
fn route_matches(pattern: &str, path: &str) -> bool {
    // Keep the root path as `/`, like `owned`: trimming it would turn it into the empty prefix.
    let path = if path == "/" {
        path
    } else {
        path.trim_end_matches('/')
    };
    let pattern = if pattern == "/" {
        pattern
    } else {
        pattern.trim_end_matches('/')
    };
    if pattern == path {
        return true;
    }
    if !pattern.contains(':') {
        return false;
    }
    let mut pattern = pattern.split('/');
    let mut path = path.split('/');
    loop {
        match (pattern.next(), path.next()) {
            (None, None) => return true,
            (Some(segment), Some(actual)) => {
                if let Some(name) = segment.strip_prefix(':') {
                    if actual.is_empty() {
                        return false;
                    }
                    if NUMERIC_PARAMS.contains(&name) && actual.parse::<i32>().is_err() {
                        return false;
                    }
                } else if segment != actual {
                    return false;
                }
            }
            _ => return false,
        }
    }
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
                    // A route owns no children either: only the exact shape is handed to Dioxus,
                    // so an unported sibling tab keeps falling back to React. A child that another
                    // unit names with its own pattern (a dynamic detail route under a list route)
                    // is that unit's, not a capture by this one.
                    let child = format!("{route}/child");
                    let owned_by_sibling = UNITS.iter().any(|sibling| {
                        sibling.owned_routes.iter().any(|pattern| {
                            pattern != route && *pattern != "/" && route_matches(pattern, &child)
                        })
                    });
                    assert!(owned_by_sibling || !owned(&child), "{child}");
                }
                if !route.contains(':') {
                    assert!(!owned(&format!("{route}x")), "{route}x");
                }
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
    fn parameterized_prefixes_match_one_segment_per_param() {
        assert!(owned_by(&["/dags/:dag_id/plugin"], "/dags/canary/plugin"));
        assert!(owned_by(
            &["/dags/:dag_id/plugin"],
            "/dags/canary/plugin/fixture-embedded"
        ));
        assert!(owned_by(
            &["/dags/:dag_id/plugin"],
            "/dags/canary/plugin/fixture-embedded/deep/"
        ));
        assert!(!owned_by(&["/dags/:dag_id/plugin"], "/dags/canary"));
        assert!(!owned_by(&["/dags/:dag_id/plugin"], "/dags/canary/plugins"));
        assert!(!owned_by(&["/dags/:dag_id/plugin"], "/dags//plugin"));
        assert!(!owned_by(
            &["/dags/:dag_id/plugin"],
            "/assets/canary/plugin"
        ));
        assert!(owned_by(
            &["/dags/:dag_id/runs/:run_id/plugin"],
            "/dags/canary/runs/manual__1/plugin/review"
        ));
        // Percent-encoded segments stay one segment, like the exact-route matcher.
        assert!(owned_by(
            &["/dags/:dag_id/runs/:run_id/plugin"],
            "/dags/canary/runs/scheduled__2026-01-15T06%3A00%3A00%2B00%3A00/plugin/review"
        ));
        assert!(!owned_by(
            &["/dags/:dag_id/runs/:run_id/plugin"],
            "/dags/canary/runs/plugin"
        ));
        assert!(owned_by(
            &["/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/plugin"],
            "/dags/canary/runs/manual__1/tasks/extract/mapped/0/plugin/review"
        ));
        assert!(owned_by(
            &["/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/plugin"],
            "/dags/canary/runs/manual__1/tasks/extract/mapped/0/plugin/review/deep/"
        ));
        assert!(!owned_by(
            &["/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/plugin"],
            "/dags/canary/runs/manual__1/tasks/extract/mapped/details/plugin/review"
        ));
        assert!(!owned_by(
            &["/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/plugin"],
            "/dags/canary/runs/manual__1/tasks/extract/mapped/not-a-number/plugin/review"
        ));
    }

    #[test]
    fn the_root_prefix_owns_everything() {
        assert!(owned_by(&["/"], "/"));
        assert!(owned_by(&["/"], "/dags"));
        assert!(owned_by(&[""], "/dags"));
        assert!(!owned_by(&[], "/"));
    }

    #[test]
    fn parameterized_routes_match_exactly_one_segment_per_param() {
        let pattern = "/dags/:dag_id/runs/:run_id/details";
        assert!(route_matches(pattern, pattern));
        assert!(route_matches(
            pattern,
            "/dags/canary/runs/manual__1/details"
        ));
        assert!(route_matches(pattern, "/dags/a/runs/b/details/"));
        // Percent-encoded segments stay one segment.
        assert!(route_matches(
            pattern,
            "/dags/canary/runs/scheduled__2026-01-15T06%3A00%3A00%2B00%3A00/details"
        ));
    }

    #[test]
    fn parameterized_routes_reject_other_shapes() {
        let pattern = "/dags/:dag_id/runs/:run_id";
        assert!(!route_matches(pattern, "/dags/canary/runs"));
        assert!(!route_matches(
            pattern,
            "/dags/canary/runs/manual__1/events"
        ));
        assert!(!route_matches(pattern, "/dags/canary/runs/"));
        assert!(!route_matches(pattern, "/dags/canary/runs//"));
        assert!(!route_matches(pattern, "/other/canary/runs/manual__1"));
        assert!(route_matches(pattern, "/dags/canary/runs/manual__1/"));
    }

    #[test]
    fn numeric_route_parameters_do_not_capture_literal_tabs() {
        let pattern = "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index";
        assert!(route_matches(pattern, "/dags/d/runs/r/tasks/t/mapped/0"));
        assert!(route_matches(pattern, "/dags/d/runs/r/tasks/t/mapped/-1"));
        assert!(!route_matches(
            pattern,
            "/dags/d/runs/r/tasks/t/mapped/details"
        ));
        assert!(!route_matches(
            pattern,
            "/dags/d/runs/r/tasks/t/mapped/not-a-number"
        ));
        // The aggregate list and its details tab have their own exact routes.
        assert!(owned("/dags/d/runs/r/tasks/t/mapped"));
        assert!(owned("/dags/d/runs/r/tasks/t/mapped/details"));
        assert!(!owned("/dags/d/runs/r/tasks/t/mapped/not-a-number"));
        // The mapped plugin subtree keeps the numeric rule too.
        assert!(owned("/dags/d/runs/r/tasks/t/mapped/0/plugin/review/deep"));
        assert!(!owned(
            "/dags/d/runs/r/tasks/t/mapped/details/plugin/review"
        ));
        assert!(!owned(
            "/dags/d/runs/r/tasks/t/mapped/not-a-number/plugin/review"
        ));
    }

    #[test]
    fn literal_routes_stay_exact() {
        assert!(route_matches("/dags", "/dags"));
        assert!(!route_matches("/dags", "/dags/canary"));
        assert!(!route_matches("/dags", "/dagsx"));
    }
}
