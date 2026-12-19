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

    /// Every concrete page URL of the Airflow 3.4.0 React router, expanded from
    /// `router.tsx` at `apache/airflow@3.4.0` (commit
    /// `619a787ac81e8b7c8a9102fc78e3f0b00625d04e`). The first field is the upstream route path
    /// (`TaskInstanceTab` enum entries and index routes expanded per family); the second is the
    /// concrete URL the front door sees. Legacy `required_actions` aliases, the landing redirect
    /// source and the task-instance default-tab index are already rows of this table.
    #[rustfmt::skip]
    const UI_ROUTES: &[(&str, &str)] = &[
        // BaseLayout root and direct children: router.tsx:103-207.
        ("/ (LandingPage index)", "/"),
        ("home", "/home"),
        ("required_actions", "/required_actions"),
        ("dags", "/dags"),
        ("dag_runs", "/dag_runs"),
        ("task_instances", "/task_instances"),
        ("assets", "/assets"),
        ("configs", "/configs"),
        ("settings", "/settings"),
        // Asset family: router.tsx:150-158.
        ("assets/:assetId (AssetEvents index)", "/assets/asset:1"),
        ("assets/:assetId/partitions", "/assets/asset:1/partitions"),
        ("assets/:assetId/asset-state-store", "/assets/asset:1/asset-state-store"),
        ("assets/:assetId/plugin/:page/*", "/assets/asset:1/plugin/plugin-page/extra/deep"),
        // Dag bundles and root browse/admin pages: router.tsx:159-207.
        ("dag_bundles", "/dag_bundles"),
        ("dag_bundles/:bundleName", "/dag_bundles/main"),
        ("deadlines", "/deadlines"),
        ("events", "/events"),
        ("xcoms", "/xcoms"),
        ("variables", "/variables"),
        ("pools", "/pools"),
        ("providers", "/providers"),
        ("plugins", "/plugins"),
        ("security/:page/*", "/security/roles/any/deep"),
        ("connections", "/connections"),
        ("jobs", "/jobs"),
        ("plugin/:page/*", "/plugin/plugin-page/extra/deep"),
        // Dag family: router.tsx:208-243.
        ("dags/:dagId (Overview index)", "/dags/dag:1"),
        ("dags/:dagId/runs", "/dags/dag:1/runs"),
        ("dags/:dagId/tasks", "/dags/dag:1/tasks"),
        ("dags/:dagId/calendar", "/dags/dag:1/calendar"),
        ("dags/:dagId/required_actions (legacy alias)", "/dags/dag:1/required_actions"),
        ("dags/:dagId/backfills", "/dags/dag:1/backfills"),
        ("dags/:dagId/backfills/:backfillId", "/dags/dag:1/backfills/backfill:1"),
        ("dags/:dagId/events", "/dags/dag:1/events"),
        ("dags/:dagId/code", "/dags/dag:1/code"),
        ("dags/:dagId/versions", "/dags/dag:1/versions"),
        ("dags/:dagId/details", "/dags/dag:1/details"),
        ("dags/:dagId/plugin/:page/*", "/dags/dag:1/plugin/plugin-page/extra/deep"),
        // Dag run family: router.tsx:244-259.
        ("dags/:dagId/runs/:runId (TaskInstances index)", "/dags/dag:1/runs/run:1"),
        ("dags/:dagId/runs/:runId/required_actions (legacy alias)", "/dags/dag:1/runs/run:1/required_actions"),
        ("dags/:dagId/runs/:runId/events", "/dags/dag:1/runs/run:1/events"),
        ("dags/:dagId/runs/:runId/code", "/dags/dag:1/runs/run:1/code"),
        ("dags/:dagId/runs/:runId/details", "/dags/dag:1/runs/run:1/details"),
        ("dags/:dagId/runs/:runId/asset_events", "/dags/dag:1/runs/run:1/asset_events"),
        ("dags/:dagId/runs/:runId/callbacks", "/dags/dag:1/runs/run:1/callbacks"),
        ("dags/:dagId/runs/:runId/plugin/:page/*", "/dags/dag:1/runs/run:1/plugin/plugin-page/extra/deep"),
        // Task-instance family, normal path: router.tsx:88-101 + 260-264.
        ("dags/:dagId/runs/:runId/tasks/:taskId (TaskInstanceTab index)", "/dags/dag:1/runs/run:1/tasks/task:1"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/logs (TaskInstanceTab.Logs)", "/dags/dag:1/runs/run:1/tasks/task:1/logs"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/events (TaskInstanceTab.Events)", "/dags/dag:1/runs/run:1/tasks/task:1/events"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/xcom (TaskInstanceTab.XCom)", "/dags/dag:1/runs/run:1/tasks/task:1/xcom"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/task-state-store (TaskInstanceTab.TaskStateStore)", "/dags/dag:1/runs/run:1/tasks/task:1/task-state-store"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/code (TaskInstanceTab.Code)", "/dags/dag:1/runs/run:1/tasks/task:1/code"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/details (TaskInstanceTab.Details)", "/dags/dag:1/runs/run:1/tasks/task:1/details"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/rendered_templates (TaskInstanceTab.RenderedTemplates)", "/dags/dag:1/runs/run:1/tasks/task:1/rendered_templates"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/task_instances (TaskInstanceTab.TaskInstances)", "/dags/dag:1/runs/run:1/tasks/task:1/task_instances"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/asset_events (TaskInstanceTab.AssetEvents)", "/dags/dag:1/runs/run:1/tasks/task:1/asset_events"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/required_actions (TaskInstanceTab.RequiredActions)", "/dags/dag:1/runs/run:1/tasks/task:1/required_actions"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/plugin/:page/*", "/dags/dag:1/runs/run:1/tasks/task:1/plugin/plugin-page/extra/deep"),
        // Mapped aggregate family: router.tsx:265-272.
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped (TaskInstances index)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/details", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/details"),
        // Group task-instance family: router.tsx:273-280.
        ("dags/:dagId/runs/:runId/tasks/group/:groupId (GroupTaskInstances index)", "/dags/dag:1/runs/run:1/tasks/group/group:1"),
        ("dags/:dagId/runs/:runId/tasks/group/:groupId/iterations", "/dags/dag:1/runs/run:1/tasks/group/group:1/iterations"),
        // Task group family: router.tsx:281-290.
        ("dags/:dagId/tasks/group/:groupId (TaskOverview index)", "/dags/dag:1/tasks/group/group:1"),
        ("dags/:dagId/tasks/group/:groupId/task_instances", "/dags/dag:1/tasks/group/group:1/task_instances"),
        ("dags/:dagId/tasks/group/:groupId/required_actions", "/dags/dag:1/tasks/group/group:1/required_actions"),
        ("dags/:dagId/tasks/group/:groupId/plugin/:page/*", "/dags/dag:1/tasks/group/group:1/plugin/plugin-page/extra/deep"),
        // Task-instance family, mapped-index path: router.tsx:88-101 + 291-295.
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex (TaskInstanceTab index)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/logs (TaskInstanceTab.Logs)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/logs"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/events (TaskInstanceTab.Events)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/events"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/xcom (TaskInstanceTab.XCom)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/xcom"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/task-state-store (TaskInstanceTab.TaskStateStore)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/task-state-store"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/code (TaskInstanceTab.Code)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/code"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/details (TaskInstanceTab.Details)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/details"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/rendered_templates (TaskInstanceTab.RenderedTemplates)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/rendered_templates"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/task_instances (TaskInstanceTab.TaskInstances)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/task_instances"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/asset_events (TaskInstanceTab.AssetEvents)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/asset_events"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/required_actions (TaskInstanceTab.RequiredActions)", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/required_actions"),
        ("dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex/plugin/:page/*", "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/plugin/plugin-page/extra/deep"),
        // Task family: router.tsx:296-306.
        ("dags/:dagId/tasks/:taskId (TaskOverview index)", "/dags/dag:1/tasks/task:1"),
        ("dags/:dagId/tasks/:taskId/task_instances", "/dags/dag:1/tasks/task:1/task_instances"),
        ("dags/:dagId/tasks/:taskId/required_actions", "/dags/dag:1/tasks/task:1/required_actions"),
        ("dags/:dagId/tasks/:taskId/events", "/dags/dag:1/tasks/task:1/events"),
        ("dags/:dagId/tasks/:taskId/plugin/:page/*", "/dags/dag:1/tasks/task:1/plugin/plugin-page/extra/deep"),
    ];

    #[test]
    fn every_airflow_3_4_ui_route_is_owned_by_the_rust_ui() {
        // Keep the ownership examples in lockstep with the frozen route table fixture.
        let examples: Vec<&str> = UI_ROUTES.iter().map(|(_, url)| *url).collect();
        assert_eq!(examples.as_slice(), crate::routes::tests::ROUTES);
        for (route, url) in UI_ROUTES {
            assert!(owned(url), "{route} ({url}) is not owned by the Rust UI");
        }
    }

    #[test]
    fn unknown_children_of_owned_prefixes_use_the_rust_error_page() {
        // Upstream `path: "*"` (router.tsx:307-310) is RT-34: unknown children of owned prefixes
        // render the Rust error page, while unowned top-level URLs keep proxying to the reference
        // because they may be backend prefixes such as `/pluginsv2` or `/health`.
        assert!(owned("/pools/no-such-page"));
        assert!(owned("/configs/no-such-page"));
        assert!(!owned("/no-such-page"));
        assert!(!owned("/pluginsv2"));
    }
}
