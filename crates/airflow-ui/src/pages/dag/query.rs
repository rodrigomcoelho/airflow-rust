//! URL-backed filters of the Dag page family.
//!
//! Ports `pages/Dag/Tasks/TaskFilters/TaskFilters.tsx` and the `Tasks.tsx` reader: the search box
//! writes `name_pattern`, the operator / trigger-rule / retries selects append repeated values of
//! `operator` / `trigger_rule` / `retries`, and the mapped select writes `mapped` (clearing
//! `offset` on every change). The page keeps them in the URL exactly like `useSearchParams`.
//!
//! TODO(FND-19): the raw query is read once per mount because `routes.rs` has no query variant;
//! the url-contract unit owns the isomorphic reader and history writer.

use airflow_ui_api::{QueryKey, QueryParams};

use crate::data::server_fns::TaskRow;

/// The filtered state of the Tasks tab.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TaskFilters {
    pub name_pattern: String,
    pub operators: Vec<String>,
    pub trigger_rules: Vec<String>,
    pub retries: Vec<String>,
    /// `Some("true" | "false")`; `None` is "all".
    pub mapped: Option<String>,
}

impl TaskFilters {
    pub(crate) fn read(params: &QueryParams) -> Self {
        Self {
            name_pattern: params
                .get(QueryKey::NamePattern)
                .unwrap_or_default()
                .to_string(),
            operators: strings(params.get_all(QueryKey::Operator)),
            trigger_rules: strings(params.get_all(QueryKey::TriggerRule)),
            retries: strings(params.get_all(QueryKey::Retries)),
            mapped: params.get(QueryKey::Mapped).map(str::to_string),
        }
    }

    /// Writes every filter back, dropping `offset` like the reference handlers.
    pub(crate) fn write(&self, params: &mut QueryParams) {
        params.remove(QueryKey::NamePattern);
        params.remove(QueryKey::Operator);
        params.remove(QueryKey::TriggerRule);
        params.remove(QueryKey::Retries);
        params.remove(QueryKey::Mapped);
        params.remove(QueryKey::Offset);
        if !self.name_pattern.is_empty() {
            params.set(QueryKey::NamePattern, self.name_pattern.clone());
        }
        for value in &self.operators {
            params.append(QueryKey::Operator, value.clone());
        }
        for value in &self.trigger_rules {
            params.append(QueryKey::TriggerRule, value.clone());
        }
        for value in &self.retries {
            params.append(QueryKey::Retries, value.clone());
        }
        if let Some(mapped) = &self.mapped {
            params.set(QueryKey::Mapped, mapped.clone());
        }
    }

    /// `searchParams.size`, the count the reset button shows.
    pub(crate) fn count(&self) -> usize {
        usize::from(!self.name_pattern.is_empty())
            + self.operators.len()
            + self.trigger_rules.len()
            + self.retries.len()
            + usize::from(self.mapped.is_some())
    }

    /// `filterTasks` (`Tasks.tsx:101-129`).
    pub(crate) fn matches(&self, task: &TaskRow) -> bool {
        let operator_ok = self.operators.is_empty()
            || task
                .operator_name
                .as_ref()
                .is_some_and(|operator| self.operators.contains(operator));
        let trigger_rule_ok = self.trigger_rules.is_empty()
            || task
                .trigger_rule
                .as_ref()
                .is_some_and(|rule| self.trigger_rules.contains(rule));
        let retries = task.retries.to_string();
        let retries_ok = self.retries.is_empty() || self.retries.contains(&retries);
        let mapped_ok = self
            .mapped
            .as_deref()
            .is_none_or(|mapped| mapped == task.is_mapped.to_string());
        let name_ok = self.name_pattern.is_empty()
            || task
                .task_display_name
                .as_deref()
                .unwrap_or(&task.task_id)
                .contains(&self.name_pattern);
        operator_ok && trigger_rule_ok && retries_ok && mapped_ok && name_ok
    }
}

fn strings(values: Vec<&str>) -> Vec<String> {
    values.into_iter().map(str::to_string).collect()
}

/// Reads the request query: the server request URI or `window.location.search`.
pub(crate) fn current_query() -> QueryParams {
    QueryParams::parse(&raw_query())
}

#[cfg(feature = "server")]
fn raw_query() -> String {
    dioxus::fullstack::FullstackContext::current()
        .and_then(|context| context.parts_mut().uri.query().map(str::to_string))
        .unwrap_or_default()
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn raw_query() -> String {
    web_sys::window()
        .and_then(|window| window.location().search().ok())
        .unwrap_or_default()
}

#[cfg(not(any(feature = "server", all(feature = "web", target_arch = "wasm32"))))]
fn raw_query() -> String {
    String::new()
}

/// `setSearchParams(params)`: the reference pushes a history entry for every task-filter change.
pub(crate) fn push_url(path: &str, params: &QueryParams) {
    write_history(path, params, true);
}

fn write_history(path: &str, params: &QueryParams, push: bool) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        };
        if let Some(window) = web_sys::window()
            && let Ok(history) = window.history()
        {
            let state = &wasm_bindgen::JsValue::NULL;
            let _ = if push {
                history.push_state_with_url(state, "", Some(&airflow_ui_api::with_base(&url)))
            } else {
                history.replace_state_with_url(state, "", Some(&airflow_ui_api::with_base(&url)))
            };
        }
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = (path, params, push);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: &str, operator: &str, rule: &str, retries: f64, mapped: bool) -> TaskRow {
        TaskRow {
            task_id: id.to_string(),
            task_display_name: Some(id.to_string()),
            operator_name: Some(operator.to_string()),
            trigger_rule: Some(rule.to_string()),
            retries,
            is_mapped: mapped,
        }
    }

    fn tasks() -> Vec<TaskRow> {
        vec![
            task("extract", "BashOperator", "all_success", 0.0, false),
            task("transform", "PythonOperator", "all_success", 2.0, false),
            task("load", "PythonOperator", "all_done", 0.0, false),
        ]
    }

    fn names(filters: &TaskFilters) -> Vec<String> {
        tasks()
            .iter()
            .filter(|task| filters.matches(task))
            .map(|task| task.task_id.clone())
            .collect()
    }

    #[test]
    fn the_reference_filters_narrow_the_list() {
        let by_operator = TaskFilters {
            operators: vec!["PythonOperator".into()],
            ..TaskFilters::default()
        };
        assert_eq!(names(&by_operator), ["transform", "load"]);

        let by_rule = TaskFilters {
            trigger_rules: vec!["all_done".into()],
            ..TaskFilters::default()
        };
        assert_eq!(names(&by_rule), ["load"]);

        let by_retries = TaskFilters {
            retries: vec!["2".into()],
            ..TaskFilters::default()
        };
        assert_eq!(names(&by_retries), ["transform"]);
    }

    #[test]
    fn the_name_search_is_a_substring_of_the_display_name() {
        let filters = TaskFilters {
            name_pattern: "trans".into(),
            ..TaskFilters::default()
        };
        assert_eq!(names(&filters), ["transform"]);
    }

    #[test]
    fn mapped_compares_the_boolean_spelling() {
        let filters = TaskFilters {
            mapped: Some("false".into()),
            ..TaskFilters::default()
        };
        assert_eq!(names(&filters), ["extract", "transform", "load"]);
        let filters = TaskFilters {
            mapped: Some("true".into()),
            ..TaskFilters::default()
        };
        assert!(names(&filters).is_empty());
    }

    #[test]
    fn the_url_round_trips_and_counts_every_value() {
        let mut params = QueryParams::parse(
            "operator=BashOperator&operator=PythonOperator&trigger_rule=all_done&retries=0&mapped=false&name_pattern=lo&offset=2",
        );
        let filters = TaskFilters::read(&params);
        assert_eq!(filters.count(), 6);
        filters.write(&mut params);
        assert_eq!(params.get(QueryKey::Offset), None);
        assert_eq!(params.get_all(QueryKey::Operator).len(), 2);
        assert_eq!(params.get(QueryKey::NamePattern), Some("lo"));
        assert_eq!(params.get(QueryKey::Mapped), Some("false"));
    }

    #[test]
    fn clearing_writes_an_empty_query() {
        let mut params = QueryParams::parse("operator=BashOperator&offset=2");
        TaskFilters::default().write(&mut params);
        assert!(params.to_query_string().is_empty());
    }
}
