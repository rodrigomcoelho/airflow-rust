//! `/required_actions`: the global Human-in-the-loop list and its review drawer (RT-31).
//!
//! Ports `pages/HITLTaskInstances/{HITLTaskInstances,HITLFilters}.tsx`,
//! `components/HITLReview/{HITLReviewDrawer,HITLReviewDetail,HITLReviewDetailSummary}.tsx` and the
//! HITL helpers of `utils/hitl.ts` from Apache Airflow 3.4.0. The per-task `required_actions` tab
//! (RT-18) is a different unit and keeps the React page.
//!
//! The list is `GET /api/v2/dags/~/dagRuns/~/hitlDetails` through
//! `/ui/api/required_actions` (native `airflow-dags::hitl`, ADR-118); the response writes through
//! `airflow-api-core::ui::hitl::respond`, which records the answer and resumes the parked task.
//! With `core.multi_team` on, the global page shows the Team column and every page gets the
//! `teams` filter.
//!
//! Stand-ins: the reference opens a right-side Chakra `Drawer`; the kit has no drawer primitive
//! yet, so the same content opens in its `Dialog`.

pub(crate) mod form;

use airflow_ui_api::dto::hitl::{HitlDetail, HitlDetailCollection};
use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::filters::{FilterValue, FilterValues, apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, Dialog, DialogSize, FilterConfig,
    FilterIcon, FilterOption, StateBadge, TaskState, Time, TruncatedText,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::Route;
use crate::data::QueryKey as CacheKey;
use crate::data::config::{use_auto_refresh, use_config};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::HITL_DETAIL_LIST;
use crate::data::refresh::RefetchInterval;
use crate::data::server_fns;
use crate::pages::browse::{
    BrowseFilterBar, api_query, current_query, debounce, list_url_state, push_url, replace_url,
    write_table,
};
use crate::shell::{ShellContext, table_labels, use_shell};

use form::{RequiredActionResponseForm, preloaded_options};

/// The page owns the global list only; the per-task tab is RT-18.
pub(crate) const OWNED_PREFIXES: &[&str] = &["/required_actions"];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::RequiredActions {} => Some(rsx! { RequiredActionsPage {} }),
        _ => None,
    }
}

/// Shared with the task-instance Required Actions tab (RT-18), which mounts the same form.
pub(crate) const REQUIRED_ACTIONS_CSS: &str = include_str!("required_actions.css");
const PAGE_NAME: &str = "/required_actions";

/// The page.
#[component]
pub(crate) fn RequiredActionsPage() -> Element {
    rsx! { RequiredActionsTable { enable_review_drawer: true } }
}

/// The HITL list, mounted by the page and by the detail shells' Required Actions tab.
///
/// The scope props mirror the reference's route params: a present id hides its column and filter
/// and narrows the read, and `path` keeps the table state on the tab's own URL.
#[component]
pub(crate) fn RequiredActionsTable(
    #[props(default)] dag_id: Option<String>,
    #[props(default)] run_id: Option<String>,
    #[props(default)] task_id: Option<String>,
    #[props(default)] path: Option<String>,
    /// Extra column ids to hide on top of the scoped ones.
    #[props(default)] hidden_columns: Vec<String>,
    /// Extra filter keys to omit on top of the scoped ones.
    #[props(default)] hidden_filters: Vec<QueryKey>,
    /// `enableHITLReviewDrawer`: only the standalone page opens the review drawer.
    #[props(default)] enable_review_drawer: bool,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let page = path.unwrap_or_else(|| PAGE_NAME.to_string());
    let page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!(
        "{} - {instance_name}",
        shell.t("common", "browse.requiredActions")
    );
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let show_team_column = multi_team && dag_id.is_none();
    let team_options = crate::pages::teams::use_team_options(multi_team)?;

    let mut hidden = hidden_filters;
    for (present, key) in [
        (dag_id.is_some(), QueryKey::DagDisplayNamePattern),
        (task_id.is_some(), QueryKey::TaskIdPattern),
    ] {
        if present {
            hidden.push(key);
        }
    }
    let mut filters = filter_configs(|namespace, key| shell.t(namespace, key));
    if multi_team {
        let position = filters.len().min(2);
        filters.insert(
            position,
            crate::pages::teams::filter_config(&shell, &team_options),
        );
    }
    let filters = filters
        .into_iter()
        .filter(|config| !hidden.contains(&config.key))
        .collect::<Vec<_>>();
    let mut hidden_columns = hidden_columns;
    for (id, present) in [
        ("task_instance_dag_id", dag_id.is_some()),
        ("run_id", run_id.is_some()),
        ("run_after", run_id.is_some()),
        ("task_display_name", task_id.is_some()),
    ] {
        if present {
            hidden_columns.push(id.to_string());
        }
    }
    let initial_url = use_hook(current_query);
    let mut table = use_signal(|| list_url_state(&initial_url, page_size, &page));
    let mut values = use_signal(|| read_filter_values(&filters, &initial_url));
    let mut advanced = use_signal(|| read_advanced(&initial_url));
    let mut url = use_signal(|| initial_url.clone());
    let mut selected = use_signal(|| Option::<HitlDetail>::None);

    let mut pairs = api_pairs(&table(), &values(), &advanced(), task_id.as_deref());
    pairs.extend(crate::pages::teams::pairs(&values()));
    let mut key = CacheKey::new(HITL_DETAIL_LIST).params(pairs.clone());
    if let Some(dag_id) = dag_id.as_deref() {
        key = key.param("dag_id", dag_id);
    }
    if let Some(run_id) = run_id.as_deref() {
        key = key.param("dag_run_id", run_id);
    }
    let query_string = api_query(&pairs);
    // `useAutoRefresh` + the reference predicate: poll only while a parked row is unanswered.
    let auto_refresh = use_auto_refresh()?;
    let interval = auto_refresh.base().map(|base| {
        RefetchInterval::dynamic(move |data: Option<&HitlDetailCollection>| {
            let pending = data.is_some_and(|data| {
                data.hitl_details.iter().any(|detail| {
                    detail.responded_at.is_none()
                        && is_pending(detail.task_instance.state.as_deref())
                })
            });
            pending.then_some(base)
        })
    });
    let scope_dag = dag_id.clone();
    let scope_run = scoped_run_id(dag_id.as_deref(), run_id.as_deref()).map(str::to_string);
    let required_actions = use_query(
        key,
        move || {
            let query = query_string.clone();
            let dag_id = scope_dag.clone();
            let run_id = scope_run.clone();
            async move {
                match (dag_id, run_id) {
                    // A detail route reads the Dag/run path like the reference's client.
                    (Some(dag_id), Some(run_id)) => {
                        server_fns::required_actions_scoped(dag_id, run_id, Some(query))
                            .await
                            .map_err(QueryError::from_server_fn)
                    }
                    _ => server_fns::required_actions(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn),
                }
            }
        },
        QueryOptions {
            refetch_interval: interval,
            ..QueryOptions::default()
        },
    )?;

    let page_for_table = page.clone();
    let change_table = use_callback(move |next: TableState| {
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        write_table(&mut next_url, &next, page_size, &page_for_table);
        url.set(next_url.clone());
        replace_url(&page_for_table, &next_url);
    });

    let filters_for_change = filters.clone();
    let page_for_filters = page.clone();
    let mut filter_generation = use_signal(|| 0u64);
    let change_filters = use_callback(move |next_values: FilterValues| {
        let next_generation = *filter_generation.peek() + 1;
        filter_generation.set(next_generation);
        let configs = filters_for_change.clone();
        let page = page_for_filters.clone();
        // `useFiltersHandler` debounces filter changes by 100 ms.
        spawn(async move {
            if !next_values.is_empty() {
                debounce().await;
            }
            if *filter_generation.peek() != next_generation {
                return;
            }
            let mut next_table = table();
            next_table.page_index = 0;
            let mut next_url = url.peek().clone();
            apply_filter_values(&mut next_url, &configs, &next_values);
            write_table(&mut next_url, &next_table, page_size, &page);
            table.set(next_table);
            values.set(next_values);
            url.set(next_url.clone());
            push_url(&page, &next_url);
        });
    });

    let mut advanced_for_change = advanced;
    let page_for_advanced = page.clone();
    let change_advanced = use_callback(move |(key, enabled): (QueryKey, bool)| {
        let mut next = advanced_for_change();
        match next.iter_mut().find(|(candidate, _)| *candidate == key) {
            Some(entry) => entry.1 = enabled,
            None => next.push((key, enabled)),
        }
        advanced_for_change.set(next);
        let mut next_url = url.peek().clone();
        next_url.set_advanced_search(key.as_str(), enabled);
        url.set(next_url.clone());
        push_url(&page_for_advanced, &next_url);
    });

    let filters_for_preset = filters.clone();
    let page_for_preset = page.clone();
    let apply_filter_preset = use_callback(move |params: QueryParams| {
        table.set(list_url_state(&params, page_size, &page_for_preset));
        values.set(read_filter_values(&filters_for_preset, &params));
        advanced.set(read_advanced(&params));
        url.set(params.clone());
        push_url(&page_for_preset, &params);
    });

    let is_loading = required_actions.is_loading();
    let data = required_actions.data.clone().filter(|_| !is_loading);
    let rendered = data.clone().unwrap_or(HitlDetailCollection {
        hitl_details: Vec::new(),
        total_entries: 0,
    });
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = rendered
        .hitl_details
        .iter()
        .map(|detail| {
            let detail = detail.clone();
            let ti = detail.task_instance.clone();
            let task_href = task_instance_href(&ti);
            let dag_href = format!("/dags/{}", ti.dag_id);
            let run_href = format!("/dags/{}/runs/{}", ti.dag_id, ti.dag_run_id);
            let mut selected_for_row = selected;
            let open_detail = detail.clone();
            let label = shell.t("hitl", "review.openReviewDrawer");
            let mut cells = vec![
                rsx! {
                    div { class: "required-actions-state-cell",
                        StateBadge {
                            state: ti.state.as_deref().and_then(TaskState::from_api),
                            {hitl_state(|namespace, key| shell.t(namespace, key), &detail)}
                        }
                        if enable_review_drawer {
                            button {
                                r#type: "button",
                                class: "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button",
                                aria_label: label.clone(),
                                title: label,
                                onclick: move |_| selected_for_row.set(Some(open_detail.clone())),
                                {panel_right_open()}
                            }
                        }
                    }
                },
                rsx! { a { class: "required-actions-strong-link", href: airflow_ui_api::with_base(&task_href), TruncatedText { text: detail.subject.clone() } } },
                rsx! { a { href: airflow_ui_api::with_base(&dag_href), TruncatedText { text: ti.dag_display_name.clone() } } },
            ];
            if show_team_column {
                cells.push(rsx! {
                    crate::pages::teams::TeamName { team_name: ti.team_name.clone() }
                });
            }
            cells.extend([
                rsx! { a { href: airflow_ui_api::with_base(&run_href), TruncatedText { text: ti.dag_run_id.clone() } } },
                rsx! { Time { datetime: ti.run_after.clone(), timezone: timezone.clone() } },
                rsx! { a { class: "required-actions-strong-link", href: airflow_ui_api::with_base(&task_href), TruncatedText { text: ti.task_display_name.clone() } } },
                rsx! { TruncatedText { text: ti.rendered_map_index.clone().unwrap_or_default() } },
                rsx! { TruncatedText { text: ti.operator.clone().unwrap_or_default() } },
                rsx! { Time { datetime: detail.created_at.clone(), timezone: timezone.clone() } },
                rsx! { TruncatedText { text: detail.responded_by_user.as_ref().map(|user| user.name.clone()).unwrap_or_default() } },
                rsx! { Time { datetime: detail.responded_at.clone(), timezone: timezone.clone() } },
            ]);
            let order = required_action_column_order(show_team_column);
            DataTableRow::new(
                ti.id.clone(),
                visible_cells(cells, &hidden_columns, &order),
            )
        })
        .collect();
    let total = data.as_ref().map(|data| data.total_entries.max(0) as usize);
    let error = required_actions.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model = shell.t_args(
        "hitl",
        "requiredAction",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_no_count = shell.t("hitl", "requiredAction_other");
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "hitl",
                "requiredAction",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let preload = url().clone();
    let on_close = EventHandler::new(move |()| selected.set(None));

    rsx! {
        // Nested tabs inherit their parent page's title, like `useDocumentTitle` upstream.
        if dag_id.is_none() {
            Title { "{title}" }
        }
        style { dangerous_inner_html: REQUIRED_ACTIONS_CSS }
        div { class: "required-actions-page",
            DataTable {
                columns: columns(shell, &hidden_columns, show_team_column),
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(model_no_count),
                storage_model_name: Some("hitl:requiredAction".to_string()),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total,
                is_loading,
                error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
                filter_actions: rsx! {
                    BrowseFilterBar {
                        configs: filters.clone(),
                        initial_values: values(),
                        current: url(),
                        path: page.clone(),
                        advanced_search: advanced(),
                        on_advanced_search_change: move |(key, enabled)| change_advanced.call((key, enabled)),
                        on_filters_change: move |values| change_filters.call(values),
                        on_apply: move |params| apply_filter_preset.call(params),
                    }
                },
                labels: table_labels(&shell),
            }
        }
        if let Some(detail) = selected().filter(|_| enable_review_drawer) {
            {
                let preloaded = preloaded_options(&preload, &detail.options);
                rsx! {
                    Dialog {
                        open: true,
                        on_open_change: move |next: bool| {
                            if !next {
                                selected.set(None);
                            }
                        },
                        title: shell.t("hitl", "requiredAction_other"),
                        size: DialogSize::Xl,
                        "data-testid": "hitl-review-dialog",
                        RequiredActionReview {
                            detail,
                            preloaded,
                            on_close,
                        }
                    }
                }
            }
        }
    }
}

/// `HITLReviewDetail`: the summary table plus the response form.
#[component]
fn RequiredActionReview(
    detail: HitlDetail,
    preloaded: Vec<String>,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let ti = detail.task_instance.clone();
    let mapped = ti
        .rendered_map_index
        .clone()
        .or_else(|| (ti.map_index >= 0).then(|| ti.map_index.to_string()))
        .unwrap_or_else(|| "-".to_string());
    let task_href = task_instance_href(&ti);
    let timezone = shell.timezone();
    rsx! {
        div { class: "required-actions-review",
            table { class: "required-actions-summary",
                tbody {
                    SummaryRow { label: shell.t("common", "dagId"), value: rsx! { "{ti.dag_id}" } }
                    SummaryRow { label: shell.t("common", "dagRunId"), value: rsx! { "{ti.dag_run_id}" } }
                    SummaryRow { label: shell.t("common", "mapIndex"), value: rsx! { "{mapped}" } }
                    SummaryRow {
                        label: shell.t("common", "taskId"),
                        value: rsx! { a { href: airflow_ui_api::with_base(&task_href), "{ti.task_id}" } },
                    }
                    SummaryRow {
                        label: shell.t("common", "table.createdAt"),
                        value: rsx! { Time { datetime: detail.created_at.clone(), timezone: timezone.clone() } },
                    }
                    SummaryRow { label: shell.t("common", "tryNumber"), value: rsx! { "{ti.try_number}" } }
                }
            }
            RequiredActionResponseForm {
                detail: detail.clone(),
                preloaded,
                on_responded: move |_| on_close.call(()),
            }
        }
    }
}

#[component]
fn SummaryRow(label: String, value: Element) -> Element {
    rsx! {
        tr {
            td { class: "required-actions-summary-label", "{label}" }
            td { {value} }
        }
    }
}

/// The API's `~` sentinel: a Dag-scoped route has no run, so it reads every run of the Dag.
fn scoped_run_id<'a>(dag_id: Option<&'a str>, run_id: Option<&'a str>) -> Option<&'a str> {
    run_id.filter(|run| !run.is_empty()).or(dag_id.map(|_| "~"))
}

/// The column order both the header and the rows use.
const REQUIRED_ACTION_COLUMNS: [&str; 11] = [
    "task_instance_state",
    "subject",
    "task_instance_dag_id",
    "run_id",
    "run_after",
    "task_display_name",
    "rendered_map_index",
    "task_instance_operator",
    "created_at",
    "responded_by_user_name",
    "responded_at",
];

fn required_action_column_order(show_team: bool) -> Vec<&'static str> {
    let mut order = REQUIRED_ACTION_COLUMNS.to_vec();
    if show_team {
        order.insert(3, "team_name");
    }
    order
}

/// Drops the cells of hidden columns so the row stays aligned with `columns()`.
fn visible_cells(cells: Vec<Element>, hidden: &[String], order: &[&str]) -> Vec<Element> {
    cells
        .into_iter()
        .enumerate()
        .filter(|(index, _)| !hidden.iter().any(|id| id == order[*index]))
        .map(|(_, cell)| cell)
        .collect()
}

fn columns(shell: ShellContext, hidden: &[String], show_team: bool) -> Vec<DataTableColumn> {
    // Order from `taskInstanceColumns` (`HITLTaskInstances.tsx:104-238`); the team column only
    // appears on the global page in a multi-team deployment.
    let mut columns = vec![
        DataTableColumn::text("task_instance_state", shell.t("hitl", "requiredActionState")),
        DataTableColumn::text("subject", shell.t("hitl", "subject")),
        DataTableColumn::text("task_instance_dag_id", shell.t("common", "dagId")).not_sortable(),
    ];
    if show_team {
        columns.push(
            DataTableColumn::text("team_name", shell.t("common", "dagDetails.team"))
                .not_sortable(),
        );
    }
    columns.extend([
        DataTableColumn::text("run_id", shell.t("common", "dagRunId")),
        DataTableColumn::text("run_after", shell.t("common", "dagRun.runAfter")),
        DataTableColumn::text("task_display_name", shell.t("common", "taskId")),
        DataTableColumn::text("rendered_map_index", shell.t("common", "mapIndex")),
        DataTableColumn::text("task_instance_operator", shell.t("common", "task.operator")),
        DataTableColumn::text("created_at", shell.t("hitl", "response.created")),
        DataTableColumn::text(
            "responded_by_user_name",
            shell.t("hitl", "response.responded_by_user_name"),
        ),
        DataTableColumn::text("responded_at", shell.t("hitl", "response.received")),
    ]);
    columns
        .into_iter()
        .filter(|column| !hidden.contains(&column.id))
        .collect()
}

/// The page filters in `HITLFilters.tsx:31-54` order: the two Dag/Task searches (global page only)
/// then the fixed HITL filters.
fn filter_configs(translate: impl Fn(&str, &str) -> String) -> Vec<FilterConfig> {
    vec![
        FilterConfig::advanced_text(
            QueryKey::DagDisplayNamePattern,
            translate("common", "dagId"),
        )
        .without_hotkey(),
        FilterConfig::advanced_text(QueryKey::TaskIdPattern, translate("common", "taskId"))
            .without_hotkey(),
        FilterConfig::select(
            QueryKey::ResponseReceived,
            translate("hitl", "requiredActionState"),
            vec![
                FilterOption::new(
                    translate("hitl", "filters.response.pending"),
                    "false",
                ),
                FilterOption::new(
                    translate("hitl", "filters.response.received"),
                    "true",
                ),
            ],
        )
        .with_icon(FilterIcon::User),
        FilterConfig::text(
            QueryKey::RespondedByUserName,
            translate("hitl", "response.responded_by_user_name"),
        )
        .without_hotkey()
        .with_icon(FilterIcon::User),
        FilterConfig::number(QueryKey::MapIndex, translate("common", "mapIndex")).with_min(-1.0),
        FilterConfig::text(QueryKey::SubjectSearch, translate("hitl", "subject"))
            .with_icon(FilterIcon::Search),
        FilterConfig::text(QueryKey::BodySearch, translate("hitl", "filters.body"))
            .without_hotkey()
            .with_icon(FilterIcon::Search),
        FilterConfig::date_range(
            QueryKey::CreatedAtRange,
            translate("hitl", "filters.createdAt"),
            QueryKey::CreatedAtGte,
            QueryKey::CreatedAtLte,
        )
        .with_icon(FilterIcon::DateRange),
    ]
}

/// The `/api/v2/dags/~/dagRuns/~/hitlDetails` query and its cache key.
fn api_pairs(
    table: &TableState,
    values: &FilterValues,
    advanced: &[(QueryKey, bool)],
    task_id: Option<&str>,
) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
    ];
    // `orderBy: sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : []`; no term leaves the API default.
    if let Some(Sort { id, desc }) = table.sorting.first() {
        pairs.push(("order_by".to_string(), format!("{}{id}", if *desc { "-" } else { "" })));
    }
    // The hitl read scopes Dag/run by path; only the task id is an exact query filter.
    if let Some(task_id) = task_id.filter(|value| !value.is_empty()) {
        pairs.push(("task_id".to_string(), task_id.to_string()));
    }
    let advanced_for = |key: QueryKey| {
        advanced
            .iter()
            .find(|(candidate, _)| *candidate == key)
            .is_some_and(|(_, enabled)| *enabled)
    };
    // `effectiveResponseReceived`: "all" (an old spelling) means no filter.
    if let Some(FilterValue::Text(received)) = values.get(QueryKey::ResponseReceived) {
        match received.as_str() {
            "true" => pairs.push(("response_received".to_string(), "true".to_string())),
            "false" => {
                pairs.push(("response_received".to_string(), "false".to_string()));
                // A parked task is deferred (pre-3.3) or awaiting_input (3.3+); request both.
                pairs.push(("state".to_string(), "deferred".to_string()));
                pairs.push(("state".to_string(), "awaiting_input".to_string()));
            }
            _ => {}
        }
    }
    if let Some(FilterValue::Text(user)) = values.get(QueryKey::RespondedByUserName)
        && !user.is_empty()
    {
        pairs.push(("responded_by_user_name".to_string(), user.clone()));
    }
    if let Some(value) = values.get(QueryKey::MapIndex) {
        let index = match value {
            FilterValue::Number(number) => Some(*number as i64),
            FilterValue::Text(text) => text.parse::<i64>().ok(),
            _ => None,
        };
        if let Some(index) = index {
            pairs.push(("map_index".to_string(), index.to_string()));
        }
    }
    for (key, name) in [
        (QueryKey::SubjectSearch, "subject_search"),
        (QueryKey::BodySearch, "body_search"),
    ] {
        if let Some(FilterValue::Text(value)) = values.get(key)
            && !value.is_empty()
        {
            pairs.push((name.to_string(), value.clone()));
        }
    }
    if let Some(FilterValue::DateRange(range)) = values.get(QueryKey::CreatedAtRange) {
        if let Some(value) = range.start_date.as_ref().filter(|value| !value.is_empty()) {
            pairs.push(("created_at_gte".to_string(), value.clone()));
        }
        if let Some(value) = range.end_date.as_ref().filter(|value| !value.is_empty()) {
            pairs.push(("created_at_lte".to_string(), value.clone()));
        }
    }
    // `useAdvancedSearchArg`: `*_pattern` for match-anywhere, `*_prefix_pattern` otherwise.
    for (key, pattern, prefix) in [
        (
            QueryKey::DagDisplayNamePattern,
            "dag_id_pattern",
            "dag_id_prefix_pattern",
        ),
        (
            QueryKey::TaskIdPattern,
            "task_id_pattern",
            "task_id_prefix_pattern",
        ),
    ] {
        if let Some(FilterValue::Text(value)) = values.get(key)
            && !value.is_empty()
        {
            pairs.push((
                (if advanced_for(key) { pattern } else { prefix }).to_string(),
                value.clone(),
            ));
        }
    }
    pairs
}

/// The explicit `advanced_search` choices in the URL; absent keys default to off.
fn read_advanced(params: &QueryParams) -> Vec<(QueryKey, bool)> {
    const KEYS: [QueryKey; 2] = [QueryKey::DagDisplayNamePattern, QueryKey::TaskIdPattern];
    KEYS.iter()
        .map(|key| (*key, params.advanced_search(key.as_str()).unwrap_or(false)))
        .collect()
}

/// `isHITLPending` (`utils/hitl.ts:35-36`): the two parked states.
fn is_pending(state: Option<&str>) -> bool {
    matches!(state, Some("deferred" | "awaiting_input"))
}

/// `getHITLState` (`utils/hitl.ts:209-237`): the label inside the state badge.
fn hitl_state(translate: impl Fn(&str, &str) -> String, detail: &HitlDetail) -> String {
    let received = detail.response_received;
    if !received && !is_pending(detail.task_instance.state.as_deref()) {
        return translate("hitl", "state.noResponseReceived");
    }
    let is_approval = detail.options.len() == 2
        && detail.options.iter().any(|option| option == "Approve")
        && detail.options.iter().any(|option| option == "Reject");
    let (required, received_key) = if is_approval {
        let approved = detail
            .chosen_options
            .as_ref()
            .is_some_and(|options| options.iter().any(|option| option == "Approve"));
        (
            "state.approvalRequired",
            if approved {
                "state.approvalReceived"
            } else {
                "state.rejectionReceived"
            },
        )
    } else if detail.params.as_object().is_some_and(|params| params.is_empty()) {
        ("state.choiceRequired", "state.choiceReceived")
    } else {
        ("state.responseRequired", "state.responseReceived")
    };
    translate("hitl", if received { received_key } else { required })
}

/// `getTaskInstanceLink(ti, "required_actions")` (`utils/links.ts:29-63`).
fn task_instance_href(ti: &airflow_ui_api::dto::runs::TaskInstanceResponse) -> String {
    let path = format!(
        "/dags/{}/runs/{}/tasks/{}{}/required_actions",
        ti.dag_id,
        ti.dag_run_id,
        ti.task_id,
        if ti.map_index >= 0 {
            format!("/mapped/{}", ti.map_index)
        } else {
            String::new()
        }
    );
    match (&ti.region_id, ti.region_index) {
        (Some(region_id), Some(region_index)) => {
            format!("{path}?region_id={region_id}&region_index={region_index}")
        }
        _ => path,
    }
}

/// Chakra's `LuPanelRightOpen` (react-icons 5.7.0, `lu`), the drawer opener.
fn panel_right_open() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            rect { width: "18", height: "18", x: "3", y: "3", rx: "2" }
            path { d: "M15 3v18" }
            path { d: "m10 15-3-3 3-3" }
        }
    }
}

#[cfg(test)]
mod tests {
    use airflow_ui_api::dto::hitl::HitlUser;
    use airflow_ui_api::dto::runs::TaskInstanceResponse;
    use serde_json::json;

    use super::*;

    fn task_instance() -> TaskInstanceResponse {
        TaskInstanceResponse {
            id: "ti".into(),
            task_id: "task".into(),
            dag_id: "dag".into(),
            dag_run_id: "run".into(),
            map_index: -1,
            region_id: None,
            region_index: None,
            in_loop: false,
            loop_iteration: None,
            logical_date: None,
            run_after: Some("2026-01-15T11:00:00Z".into()),
            start_date: None,
            end_date: None,
            duration: None,
            state: Some("awaiting_input".into()),
            try_number: 1,
            max_tries: 0,
            task_display_name: "Task".into(),
            dag_display_name: "Dag".into(),
            hostname: None,
            unixname: None,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: None,
            priority_weight: None,
            operator: Some("HITLOperator".into()),
            operator_name: None,
            queued_when: None,
            scheduled_when: None,
            pid: None,
            executor: Some("CeleryExecutor".into()),
            executor_config: "{}".into(),
            note: None,
            rendered_map_index: None,
            rendered_fields: None,
            trigger: None,
            triggerer_job: None,
            dag_version: None,
            team_name: None,
            state_reason: None,
            retry_at: None,
        }
    }

    fn detail() -> HitlDetail {
        HitlDetail {
            options: vec!["Approve".into(), "Reject".into()],
            subject: "Approve?".into(),
            body: None,
            defaults: None,
            multiple: false,
            params: json!({}),
            assigned_users: vec![HitlUser {
                id: "1".into(),
                name: "airflow".into(),
            }],
            created_at: Some("2026-01-15T11:56:20Z".into()),
            responded_by_user: None,
            responded_at: None,
            chosen_options: None,
            params_input: json!({}),
            response_received: false,
            task_instance: task_instance(),
        }
    }

    fn state() -> TableState {
        TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: vec![Sort {
                id: "subject".into(),
                desc: true,
            }],
        }
    }

    #[test]
    fn the_api_query_carries_pagination_sorting_and_filters() {
        let values = FilterValues::from_entries([
            (QueryKey::ResponseReceived, FilterValue::text("false")),
            (
                QueryKey::RespondedByUserName,
                FilterValue::text("airflow"),
            ),
            (QueryKey::MapIndex, FilterValue::number(-1.0)),
            (QueryKey::SubjectSearch, FilterValue::text("approve")),
            (QueryKey::BodySearch, FilterValue::text("change")),
            (
                QueryKey::CreatedAtRange,
                FilterValue::DateRange(airflow_ui_kit::DateRangeValue::new(
                    Some("2026-01-01T00:00:00Z".into()),
                    Some("2026-01-02T00:00:00Z".into()),
                )),
            ),
            (QueryKey::DagDisplayNamePattern, FilterValue::text("canary")),
            (QueryKey::TaskIdPattern, FilterValue::text("consume")),
        ]);
        let advanced = vec![
            (QueryKey::DagDisplayNamePattern, true),
            (QueryKey::TaskIdPattern, false),
        ];
        let pairs = api_pairs(&state(), &values, &advanced, None);
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("offset".into(), "25".into())));
        assert!(pairs.contains(&("order_by".into(), "-subject".into())));
        assert!(pairs.contains(&("response_received".into(), "false".into())));
        assert!(pairs.contains(&("state".into(), "deferred".into())));
        assert!(pairs.contains(&("state".into(), "awaiting_input".into())));
        assert!(pairs.contains(&("responded_by_user_name".into(), "airflow".into())));
        assert!(pairs.contains(&("map_index".into(), "-1".into())));
        assert!(pairs.contains(&("subject_search".into(), "approve".into())));
        assert!(pairs.contains(&("body_search".into(), "change".into())));
        assert!(pairs.contains(&("created_at_gte".into(), "2026-01-01T00:00:00Z".into())));
        assert!(pairs.contains(&("created_at_lte".into(), "2026-01-02T00:00:00Z".into())));
        assert!(pairs.contains(&("dag_id_pattern".into(), "canary".into())));
        assert!(pairs.contains(&("task_id_prefix_pattern".into(), "consume".into())));
    }

    #[component]
    fn Fixture(children: Element) -> Element {
        let _ = crate::shell::provide_shell_with(
            crate::shell::preferences::Bootstrap::default(),
            crate::shell::model::ShellData::default(),
        );
        rsx! { {children} }
    }

    #[component]
    fn ColumnsProbe(hidden: Vec<String>, show_team: bool) -> Element {
        let shell = use_shell();
        let ids = columns(shell, &hidden, show_team)
            .iter()
            .map(|column| column.id.clone())
            .collect::<Vec<_>>()
            .join(",");
        rsx! { "{ids}" }
    }

    #[test]
    fn a_scoped_table_sends_the_route_ids_and_hides_their_columns() {
        assert_eq!(scoped_run_id(Some("dag"), None), Some("~"));
        assert_eq!(scoped_run_id(Some("dag"), Some("run")), Some("run"));
        assert_eq!(scoped_run_id(None, None), None);
        let pairs = api_pairs(&state(), &FilterValues::new(), &[], Some("task"));
        assert!(pairs.contains(&("task_id".into(), "task".into())));
        assert!(!pairs.iter().any(|(key, _)| key == "dag_id"));
        assert!(!pairs.iter().any(|(key, _)| key == "dag_run_id"));
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                ColumnsProbe {
                    hidden: vec![
                        "task_instance_dag_id".into(),
                        "run_id".into(),
                        "run_after".into(),
                        "task_display_name".into(),
                    ],
                    show_team: false,
                }
            }
        });
        assert_eq!(
            html,
            "task_instance_state,subject,rendered_map_index,task_instance_operator,\
             created_at,responded_by_user_name,responded_at"
        );
    }

    #[test]
    fn the_default_query_has_no_sort_term() {
        let mut table = state();
        table.sorting.clear();
        assert_eq!(api_pairs(&table, &FilterValues::new(), &[], None).len(), 2);
    }

    #[test]
    fn a_received_filter_is_a_single_boolean() {
        let values = FilterValues::from_entries([(
            QueryKey::ResponseReceived,
            FilterValue::text("true"),
        )]);
        let pairs = api_pairs(&state(), &values, &[], None);
        assert!(pairs.contains(&("response_received".into(), "true".into())));
        assert!(!pairs.iter().any(|(key, _)| key == "state"));
    }

    #[test]
    fn the_eight_filters_keep_the_reference_order() {
        let configs = filter_configs(|_, key| key.to_string());
        assert_eq!(
            configs.iter().map(|config| config.key).collect::<Vec<_>>(),
            [
                QueryKey::DagDisplayNamePattern,
                QueryKey::TaskIdPattern,
                QueryKey::ResponseReceived,
                QueryKey::RespondedByUserName,
                QueryKey::MapIndex,
                QueryKey::SubjectSearch,
                QueryKey::BodySearch,
                QueryKey::CreatedAtRange,
            ]
        );
        assert_eq!(configs[0].filter_type, airflow_ui_kit::FilterType::Text);
        assert!(configs[0].supports_advanced_search);
        assert_eq!(configs[2].filter_type, airflow_ui_kit::FilterType::Select);
        assert_eq!(configs[4].filter_type, airflow_ui_kit::FilterType::Number);
        assert_eq!(configs[4].min, Some(-1.0));
        assert_eq!(
            configs[7].filter_type,
            airflow_ui_kit::FilterType::DateRange
        );
    }

    #[test]
    fn the_advanced_entries_are_read_per_key() {
        let params = QueryParams::parse("advanced_search=dag_display_name_pattern");
        let advanced = read_advanced(&params);
        assert!(advanced.contains(&(QueryKey::DagDisplayNamePattern, true)));
        assert!(advanced.contains(&(QueryKey::TaskIdPattern, false)));
    }

    #[test]
    fn an_approval_task_reports_required_received_and_rejected() {
        let translate = |_: &str, key: &str| key.to_string();
        let mut approval = detail();
        assert_eq!(
            hitl_state(translate, &approval),
            "state.approvalRequired"
        );
        approval.response_received = true;
        approval.chosen_options = Some(vec!["Approve".into()]);
        assert_eq!(
            hitl_state(translate, &approval),
            "state.approvalReceived"
        );
        approval.chosen_options = Some(vec!["Reject".into()]);
        assert_eq!(
            hitl_state(translate, &approval),
            "state.rejectionReceived"
        );
    }

    #[test]
    fn a_choice_task_and_a_parameter_task_report_their_own_states() {
        let translate = |_: &str, key: &str| key.to_string();
        let mut choice = detail();
        choice.options = vec!["A".into(), "B".into()];
        assert_eq!(hitl_state(translate, &choice), "state.choiceRequired");
        choice.response_received = true;
        assert_eq!(hitl_state(translate, &choice), "state.choiceReceived");

        let mut parameterized = detail();
        parameterized.options = vec!["A".into(), "B".into()];
        parameterized.params = json!({"note": {"value": "x", "description": "", "schema": {}}});
        assert_eq!(
            hitl_state(translate, &parameterized),
            "state.responseRequired"
        );
    }

    #[test]
    fn a_task_that_stopped_waiting_reports_no_response() {
        let translate = |_: &str, key: &str| key.to_string();
        let mut stopped = detail();
        stopped.task_instance.state = Some("success".into());
        assert_eq!(
            hitl_state(translate, &stopped),
            "state.noResponseReceived"
        );
    }

    #[test]
    fn the_task_link_adds_the_required_actions_tab() {
        let ti = task_instance();
        assert_eq!(
            task_instance_href(&ti),
            "/dags/dag/runs/run/tasks/task/required_actions"
        );
        let mut mapped = task_instance();
        mapped.map_index = 2;
        assert_eq!(
            task_instance_href(&mapped),
            "/dags/dag/runs/run/tasks/task/mapped/2/required_actions"
        );
        let mut region = task_instance();
        region.region_id = Some("r1".into());
        region.region_index = Some(0);
        assert_eq!(
            task_instance_href(&region),
            "/dags/dag/runs/run/tasks/task/required_actions?region_id=r1&region_index=0"
        );
    }

    #[test]
    fn is_pending_covers_the_two_parked_states() {
        assert!(is_pending(Some("deferred")));
        assert!(is_pending(Some("awaiting_input")));
        assert!(!is_pending(Some("success")));
        assert!(!is_pending(None));
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_required_actions_page_with_its_data_shell() {
        let (status, content_type, body) = get("/required_actions").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Required Actions"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="required-actions-page""#), "{body}");
        assert!(body.contains(r#"class="airflow-data-table""#), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        assert!(
            body.contains("<title>Required Actions - Airflow</title>")
                || body.contains("Required Actions - Airflow"),
            "{body}"
        );
        // Without a token both server functions answer 401; the page still renders its shell.
        assert!(body.contains("401"), "{body}");
    }

    #[test]
    fn the_required_action_endpoints_are_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/required_actions"));
        assert!(is_server_fn(
            &Method::GET,
            "/ui/api/required_actions/dag/run"
        ));
        assert!(is_server_fn(
            &Method::POST,
            "/ui/api/required_actions/respond"
        ));
        assert!(!is_server_fn(
            &Method::GET,
            "/ui/api/required_actions/respond"
        ));
    }
}
