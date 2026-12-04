//! The alias/redirect table of the 3.4.0 router.
//!
//! Sources: `airflow-core/src/airflow/ui/src/router.tsx:218-296` (old deep links kept alive),
//! `pages/LandingPage.tsx:23-31` (root lands on the Dag list when the stored setting asks for
//! it), `pages/TaskInstance/DefaultTab.tsx:27-35` and `utils/links.ts:113-116` (the TI index
//! redirects to the stored default tab).

use crate::storage::task_instance_default_path;

/// One pattern-to-target rule; `:name` segments capture and are substituted in the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedirectRule {
    pub pattern: &'static str,
    pub target: &'static str,
    /// Why the old path exists, straight from the upstream comment.
    pub reason: &'static str,
}

/// The static redirect table. Conditional redirects (landing page, default tab) are resolved by
/// [`redirect_for`] because they depend on localStorage.
pub const REDIRECTS: &[RedirectRule] = &[
    RedirectRule {
        pattern: "/dags/:dagId/required_actions",
        target: "/dags/:dagId",
        reason: "Required Actions is a modal; old deep links render the overview",
    },
    RedirectRule {
        pattern: "/dags/:dagId/runs/:runId/required_actions",
        target: "/dags/:dagId/runs/:runId",
        reason: "Required Actions is a modal; old deep links render the task instances",
    },
];

/// Match a path against one rule, returning the captured `(name, value)` pairs.
fn match_rule(rule: &RedirectRule, path: &str) -> Option<Vec<(&'static str, String)>> {
    let pattern: Vec<&str> = rule.pattern.split('/').filter(|s| !s.is_empty()).collect();
    let actual: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if pattern.len() != actual.len() {
        return None;
    }
    let mut captures = Vec::new();
    for (expected, actual) in pattern.iter().zip(&actual) {
        match expected.strip_prefix(':') {
            Some(name) => captures.push((name, actual.to_string())),
            None if expected == actual => {}
            None => return None,
        }
    }
    Some(captures)
}

fn render(target: &str, captures: &[(&str, String)]) -> String {
    target
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(|segment| match segment.strip_prefix(':') {
            Some(name) => captures
                .iter()
                .find(|(candidate, _)| *candidate == name)
                .map(|(_, value)| value.clone())
                .unwrap_or_default(),
            None => segment.to_string(),
        })
        .fold(String::new(), |mut path, segment| {
            path.push('/');
            path.push_str(&segment);
            path
        })
}

/// Resolve a static alias for `path`.
pub fn redirect(path: &str) -> Option<(&'static RedirectRule, String)> {
    REDIRECTS.iter().find_map(|rule| {
        match_rule(rule, path).map(|captures| (rule, render(rule.target, &captures)))
    })
}

/// `getDefaultTaskInstanceTabPath`: append the stored tab to a task-instance index path. Logs is
/// the index route (`""`), so it returns `None` instead of adding a trailing slash.
pub fn task_instance_default_path_for(path: &str, tab: &str) -> Option<String> {
    let tab_path = task_instance_default_path(tab);
    if tab_path.is_empty() || !is_task_instance_index(path) {
        return None;
    }
    Some(format!("{path}/{tab_path}"))
}

fn is_task_instance_index(path: &str) -> bool {
    let segments: Vec<&str> = path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    matches!(
        segments.as_slice(),
        ["dags", _, "runs", _, "tasks", _] | ["dags", _, "runs", _, "tasks", _, "mapped", _]
    )
}

/// All redirects that depend on stored state, in one place.
///
/// `stored_tab` is `default_task_instance_tab`; `landing_page` is `default_landing_page`.
/// Returns the path (with the original query) the router should navigate to.
pub fn redirect_for(
    path: &str,
    query: &crate::query::QueryParams,
    landing_page: &str,
    stored_tab: &str,
) -> Option<String> {
    let with_query = |target: String| {
        let query = query.to_query_string();
        if query.is_empty() {
            target
        } else {
            format!("{target}?{query}")
        }
    };

    if path == "/" && landing_page == "dags" {
        return Some(with_query("/dags".to_string()));
    }
    if let Some((_, target)) = redirect(path) {
        return Some(with_query(target));
    }
    task_instance_default_path_for(path, stored_tab).map(with_query)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::QueryParams;

    #[test]
    fn table_has_the_two_required_action_aliases() {
        assert_eq!(REDIRECTS.len(), 2);
        for rule in REDIRECTS {
            assert!(rule.reason.contains("modal"));
        }
    }

    #[test]
    fn dag_required_actions_renders_the_overview() {
        let (rule, target) = redirect("/dags/canary/required_actions").unwrap();
        assert_eq!(rule.pattern, "/dags/:dagId/required_actions");
        assert_eq!(target, "/dags/canary");
    }

    #[test]
    fn run_required_actions_renders_task_instances() {
        let (_, target) = redirect("/dags/canary/runs/scheduled__1/required_actions").unwrap();
        assert_eq!(target, "/dags/canary/runs/scheduled__1");
    }

    #[test]
    fn unrelated_paths_do_not_redirect() {
        assert!(redirect("/dags/canary").is_none());
        assert!(redirect("/dags/canary/required_actions/extra").is_none());
        assert!(redirect("/required_actions").is_none());
    }

    #[test]
    fn landing_page_redirects_only_for_dags() {
        let query = QueryParams::parse("limit=10");
        assert_eq!(
            redirect_for("/", &query, "dags", "logs").as_deref(),
            Some("/dags?limit=10")
        );
        assert_eq!(redirect_for("/", &query, "dashboard", "logs"), None);
    }

    #[test]
    fn task_instance_index_uses_the_stored_tab() {
        let query = QueryParams::new();
        assert_eq!(
            redirect_for("/dags/c/runs/r/tasks/t", &query, "dashboard", "xcom").as_deref(),
            Some("/dags/c/runs/r/tasks/t/xcom")
        );
        assert_eq!(
            redirect_for(
                "/dags/c/runs/r/tasks/t/mapped/-1",
                &query,
                "dashboard",
                "details"
            )
            .as_deref(),
            Some("/dags/c/runs/r/tasks/t/mapped/-1/details")
        );
        assert_eq!(
            redirect_for("/dags/c/runs/r/tasks/t", &query, "dashboard", "logs"),
            None
        );
    }

    #[test]
    fn explicit_tabs_are_not_redirected() {
        let query = QueryParams::new();
        assert_eq!(
            redirect_for("/dags/c/runs/r/tasks/t/logs", &query, "dashboard", "xcom"),
            None
        );
        assert_eq!(task_instance_default_path_for("/dags/c", "xcom"), None);
    }
}
