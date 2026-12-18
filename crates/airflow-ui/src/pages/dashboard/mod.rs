//! RT-01: `/` and `/home`, the Airflow 3.4.0 Dashboard.
//!
//! Ports `airflow-core/src/airflow/ui/src/pages/Dashboard/Dashboard.tsx` and its sections:
//! alerts, the welcome heading, Stats (including import errors and pending HITL), favorite Dags,
//! Health, the Pool Slots summary, the 24 h time-range selector, Deadlines, Historical metrics
//! with the Asset Events panel, and the `dashboard` plugin slot at the end of the page. `/` renders
//! the same page (upstream `LandingPage.tsx` redirects to `/dags` only when the browser setting
//! `default_landing_page` says so).
//!
//! Data comes from `/ui/api/dashboard/*` server functions (ADR-118), which call
//! `airflow-api-core` in process with the same filters the React hooks send. Sections keep the
//! upstream flex order and VStack gap (24 px), including the empty Deadlines wrapper: it is what
//! separates the time range from History when no deadline exists.
//!
//! The unit self-registers through [`page`] and owns the two exact root URLs.

mod alerts;
mod assets;
mod deadlines;
mod favorites;
mod health;
mod history;
mod icons;
mod pool_summary;
mod stats;

use std::time::Duration;

use chrono::Timelike;

use airflow_ui_api::dto::dags::UiDagCollection;
use airflow_ui_api::dto::dashboard::{
    AssetEventCollection, DashboardDagStats, HealthResponse, HistoricalMetricData, HitlPending,
    ImportErrorCollection, PluginImportErrorCollection,
};
use airflow_ui_kit::components::Time;
use airflow_ui_kit::{ApiError, ErrorAlert};
use airflow_ui_widgets::charts::CHARTS_CSS;
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::Route;
use crate::data::dashboard as dashboard_api;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::POOL_LIST;
use crate::data::refresh::RefetchInterval;
use crate::data::server_fns;
use crate::data::{QueryError, QueryKey};
use crate::plugins::{DASHBOARD, PluginSlot};
use crate::shell::context::use_shell;

use alerts::DashboardAlerts;
use deadlines::DashboardDeadlines;
use favorites::FavoriteDags;
use health::HealthSection;
use history::HistorySection;
use icons::fi_calendar;
use pool_summary::PoolSummary;
use stats::StatsSection;

pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &["/", "/home"];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Landing {} => Some(rsx! { DashboardPage { landing: true } }),
        Route::Dashboard {} => Some(rsx! { DashboardPage {} }),
        _ => None,
    }
}

const DASHBOARD_CSS: &str = include_str!("dashboard.css");

const DAG_STATS: &str = "DashboardServiceDagStats";
const HISTORICAL_METRICS: &str = "DashboardServiceHistoricalMetrics";
const HEALTH: &str = "MonitorServiceGetHealth";
const IMPORT_ERRORS: &str = "ImportErrorServiceGetImportErrors";
const PLUGIN_IMPORT_ERRORS: &str = "PluginServiceImportErrors";
const DEADLINES: &str = "DeadlinesServiceGetDeadlines";
const ASSET_EVENTS: &str = "AssetServiceGetAssetEvents";
const FAVORITE_DAGS: &str = "DagServiceGetDagsUi";
const HITL: &str = "TaskInstanceServiceGetHitlDetails";

/// The page.
#[component]
pub(crate) fn DashboardPage(#[props(default)] landing: bool) -> Element {
    let shell = use_shell();
    // `LandingPage.tsx:23-31`: the browser setting can make `/` land on the Dags list. The Rust UI
    // does not own `/dags` yet, so this must be a document navigation, not a Dioxus router push.
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_effect(move || {
        if !landing {
            return;
        }
        let dags = web_sys::window()
            .and_then(|window| window.local_storage().ok().flatten())
            .and_then(|storage| storage.get_item("default_landing_page").ok().flatten())
            .is_some_and(|value| value.trim_matches('"') == "dags");
        if dags && let Some(window) = web_sys::window() {
            let _ = window.location().replace(&airflow_ui_api::with_base("/dags"));
        }
    });
    let config = crate::data::config::use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let alerts = config
        .data
        .as_ref()
        .map(|config| config.dashboard_alert.clone())
        .unwrap_or_default();
    let auto_refresh = config
        .data
        .as_ref()
        .map(|config| config.auto_refresh())
        .unwrap_or_default();
    let title = format!("{} - {instance_name}", shell.t("common", "nav.home"));

    let now = shell.data.read().now();
    // One server-cached instant seeds every time-keyed query and the displayed range, so the
    // client's first render names the same query keys as the SSR bootstrap (and hydrates cleanly).
    let default_end = use_server_cached(|| now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
    let server_now = chrono::DateTime::parse_from_rfc3339(&default_end)
        .map(|value| value.with_timezone(&chrono::Utc))
        .unwrap_or(now);
    let (default_start, default_end, pending_now) = dashboard_window(server_now);
    let mut start_date = use_signal(|| default_start.clone());
    let mut end_date = use_signal(|| default_end.clone());
    let mut asset_order = use_signal(|| "-timestamp".to_string());
    let start = start_date();
    let end = end_date();
    let interval = auto_refresh.check_pending(true, false, true);

    let stats_query = use_query(
        QueryKey::new(DAG_STATS),
        || async {
            dashboard_api::dag_stats()
                .await
                .map_err(QueryError::from_server_fn)
        },
        live::<DashboardDagStats>(interval),
    )?;
    let health_query = use_query(
        QueryKey::new(HEALTH),
        || async {
            dashboard_api::health()
                .await
                .map_err(QueryError::from_server_fn)
        },
        live::<HealthResponse>(interval),
    )?;
    let pools_query = use_query(
        QueryKey::new(POOL_LIST),
        || async {
            server_fns::pools(None)
                .await
                .map_err(QueryError::from_server_fn)
        },
        live(interval),
    )?;
    let favorites_query = use_query(
        QueryKey::new(FAVORITE_DAGS).params(vec![
            ("is_favorite".to_string(), "true".to_string()),
            ("limit".to_string(), "10".to_string()),
        ]),
        || async {
            dashboard_api::favorite_dags()
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::<UiDagCollection>::default(),
    )?;
    let hitl_query = use_query(
        QueryKey::new(HITL).params(vec![
            ("response_received".to_string(), "false".to_string()),
            ("state".to_string(), "deferred".to_string()),
            ("state".to_string(), "awaiting_input".to_string()),
        ]),
        || async {
            dashboard_api::hitl_pending()
                .await
                .map_err(QueryError::from_server_fn)
        },
        live::<HitlPending>(interval),
    )?;
    let import_errors_query = use_query(
        QueryKey::new(IMPORT_ERRORS).params(vec![("limit".to_string(), "1".to_string())]),
        || async {
            dashboard_api::import_errors(Some("limit=1".to_string()))
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::<ImportErrorCollection>::default(),
    )?;
    let plugin_import_errors_query = use_query(
        QueryKey::new(PLUGIN_IMPORT_ERRORS),
        || async {
            dashboard_api::plugin_import_errors()
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::<PluginImportErrorCollection>::default(),
    )?;
    let pending_deadlines_query = use_query(
        QueryKey::new(DEADLINES).params(vec![
            ("limit".to_string(), "5".to_string()),
            ("order_by".to_string(), "deadline_time".to_string()),
            ("missed".to_string(), "false".to_string()),
            ("deadline_time_gt".to_string(), pending_now.clone()),
        ]),
        {
            let query = deadline_query(
                "limit=5&order_by=deadline_time&missed=false",
                "deadline_time_gt",
                &pending_now,
            );
            move || {
                let query = query.clone();
                async move {
                    dashboard_api::deadlines(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        live(interval),
    )?;
    let missed_deadlines_query = use_query(
        QueryKey::new(DEADLINES).params(vec![
            ("limit".to_string(), "5".to_string()),
            ("order_by".to_string(), "-deadline_time".to_string()),
            ("missed".to_string(), "true".to_string()),
            ("deadline_time_gte".to_string(), start.clone()),
            ("deadline_time_lt".to_string(), end.clone()),
        ]),
        {
            let query = deadline_query(
                "limit=5&order_by=-deadline_time&missed=true",
                "deadline_time_gte",
                &start,
            );
            let query = format!("{query}&{}={}", "deadline_time_lt", encode(&end));
            move || {
                let query = query.clone();
                async move {
                    dashboard_api::deadlines(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        live(interval),
    )?;
    let historical_query = use_query(
        QueryKey::new(HISTORICAL_METRICS).params(vec![("start_date".to_string(), start.clone())]),
        {
            let query = format!("start_date={}", encode(&start));
            move || {
                let query = query.clone();
                async move {
                    dashboard_api::historical_metrics(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        live::<HistoricalMetricData>(interval),
    )?;
    let asset_events_query = use_query(
        QueryKey::new(ASSET_EVENTS).params(vec![
            ("limit".to_string(), "6".to_string()),
            ("order_by".to_string(), asset_order()),
            ("timestamp_gte".to_string(), start.clone()),
            ("timestamp_lte".to_string(), end.clone()),
        ]),
        {
            let query = format!(
                "limit=6&order_by={}&timestamp_gte={}&timestamp_lte={}",
                encode(&asset_order()),
                encode(&start),
                encode(&end)
            );
            move || {
                let query = query.clone();
                async move {
                    dashboard_api::asset_events(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::<AssetEventCollection>::default(),
    )?;

    let pool_error = pools_query
        .error
        .as_ref()
        .filter(|error| error.status == Some(403))
        .is_some();
    let show_welcome = instance_name.is_empty() || instance_name == "Airflow";
    let health_error = health_query.error.as_ref().map(api_error);
    let historical_error = historical_query.error.as_ref().map(api_error);

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: DASHBOARD_CSS }
        style { dangerous_inner_html: CHARTS_CSS }
        div { class: "dashboard-page",
            div { class: "dashboard-stack",
                if !alerts.is_empty() {
                    div { class: "dashboard-alert-slot",
                        DashboardAlerts { alerts }
                    }
                }
                h2 { class: "dashboard-welcome",
                    if show_welcome {
                        "{shell.t(\"dashboard\", \"welcome\")}"
                    } else {
                        "{instance_name}"
                    }
                }
                div { class: "dashboard-stats-slot",
                    StatsSection {
                        stats: stats_query.data.clone(),
                        stats_loading: stats_query.is_loading(),
                        hitl_count: hitl_query.data.as_ref().map(|hitl| hitl.total_entries),
                        hitl_loading: hitl_query.is_loading(),
                        import_errors: import_errors_query
                            .data
                            .as_ref()
                            .map(|errors| errors.total_entries),
                        import_errors_loading: import_errors_query.is_loading(),
                        plugin_import_errors: plugin_import_errors_query
                            .data
                            .as_ref()
                            .map(|errors| errors.total_entries),
                        plugin_import_errors_loading: plugin_import_errors_query.is_loading(),
                    }
                }
                div { class: "dashboard-favorites-slot",
                    FavoriteDags { favorites: favorites_query.data.clone() }
                }
                div { class: "dashboard-health-pool",
                    if let Some(error) = health_error {
                        ErrorAlert { error: Some(error) }
                    }
                    HealthSection {
                        data: health_query.data.clone(),
                        loading: health_query.is_loading(),
                    }
                    if !pool_error {
                        PoolSummary {
                            pools: pools_query.data.as_ref().map(|pools| pools.pools.clone()),
                            loading: pools_query.is_loading(),
                        }
                    }
                }
                div { class: "dashboard-time-range-slot",
                    TimeRangeSelector {
                        start_date: start.clone(),
                        end_date: end.clone(),
                        on_change: move |(next_start, next_end): (String, String)| {
                            start_date.set(next_start);
                            end_date.set(next_end);
                        },
                    }
                }
                div { class: "dashboard-deadlines-slot",
                    DashboardDeadlines {
                        pending: pending_deadlines_query.data.clone(),
                        pending_loading: pending_deadlines_query.is_loading(),
                        pending_error: pending_deadlines_query.error.is_some(),
                        missed: missed_deadlines_query.data.clone(),
                        missed_loading: missed_deadlines_query.is_loading(),
                        missed_error: missed_deadlines_query.error.is_some(),
                        start_date: start.clone(),
                        end_date: end.clone(),
                    }
                }
                div { class: "dashboard-history-slot",
                    if let Some(error) = historical_error {
                        ErrorAlert { error: Some(error) }
                    }
                    HistorySection {
                        data: historical_query.data.clone(),
                        loading: historical_query.is_loading(),
                        asset_events: asset_events_query.data.clone(),
                        assets_loading: asset_events_query.is_loading(),
                        asset_order: asset_order(),
                        on_asset_order: move |order: String| asset_order.set(order),
                        start_date: start.clone(),
                    }
                }
                PluginSlot { destination: DASHBOARD.to_string() }
            }
        }
    }
}

/// The initial Dashboard window from one instant: the 24 h start, the end, and the minute-truncated
/// pending-deadline cutoff (`useDashboardDeadlines.ts:17`).
fn dashboard_window(
    now: chrono::DateTime<chrono::Utc>,
) -> (String, String, String) {
    let format = |value: chrono::DateTime<chrono::Utc>| {
        value.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };
    let pending = now
        .with_second(0)
        .and_then(|value| value.with_nanosecond(0))
        .unwrap_or(now);
    (
        format(now - chrono::Duration::hours(24)),
        format(now),
        format(pending),
    )
}

/// Options with a fixed polling interval, or no polling when the config is unset.
fn live<T>(interval: Option<Duration>) -> QueryOptions<T> {
    QueryOptions {
        refetch_interval: interval.map(RefetchInterval::Fixed),
        ..QueryOptions::default()
    }
}

fn api_error(error: &QueryError) -> ApiError {
    ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    }
}

fn deadline_query(base: &str, key: &str, value: &str) -> String {
    format!("{base}&{key}={}", encode(value))
}

fn encode(value: &str) -> String {
    form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

/// `TimeRangeSelector.tsx`: the four default durations, Last 24 Hours selected.
#[component]
fn TimeRangeSelector(
    start_date: String,
    end_date: String,
    on_change: EventHandler<(String, String)>,
) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let mut selected_hours = use_signal(|| "24".to_string());
    let options = [
        ("1", shell.t("common", "timeRange.lastHour")),
        ("12", shell.t("common", "timeRange.last12Hours")),
        ("24", shell.t("common", "timeRange.last24Hours")),
        ("168", shell.t("common", "timeRange.pastWeek")),
    ];
    let selected = options
        .iter()
        .find(|(value, _)| *value == selected_hours())
        .map(|(_, label)| label.clone())
        .unwrap_or_else(|| options[2].1.clone());
    rsx! {
        div { class: "dashboard-time-range",
            {fi_calendar("1em")}
            div { class: "dashboard-time-select", "data-testid": "filter-duration",
                div { class: "dashboard-select-anchor",
                    button {
                        r#type: "button",
                        class: "dashboard-select-trigger dashboard-time-trigger",
                        aria_haspopup: "listbox",
                        aria_expanded: open(),
                        onclick: move |_| open.toggle(),
                        span { class: "dashboard-select-value", "{selected}" }
                        span { class: "dashboard-select-indicator", aria_hidden: "true",
                            ChevronDown {}
                        }
                    }
                    if open() {
                        div { class: "dashboard-select-popup", role: "listbox",
                            for (value, label) in options {
                                button {
                                    r#type: "button",
                                    role: "option",
                                    class: "dashboard-select-option",
                                    aria_selected: value == selected_hours(),
                                    onclick: move |_| {
                                        selected_hours.set(value.to_string());
                                        let now = shell.data.read().now();
                                        let start = (now - chrono::Duration::hours(
                                            value.parse::<i64>().unwrap_or(24),
                                        ))
                                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                                        let end = now.to_rfc3339_opts(
                                            chrono::SecondsFormat::Millis,
                                            true,
                                        );
                                        on_change.call((start, end));
                                        open.set(false);
                                    },
                                    "{label}"
                                }
                            }
                        }
                    }
                }
            }
            p { class: "dashboard-time-range-values",
                Time { datetime: Some(start_date.clone()), timezone: shell.timezone() }
                " - "
                Time { datetime: Some(end_date.clone()), timezone: shell.timezone() }
            }
        }
    }
}

#[component]
fn ChevronDown() -> Element {
    rsx! {
        svg {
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
            path { d: "m6 9 6 6 6-6" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::QueryClient;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;
    use airflow_ui_api::dto::dashboard::{MetaDatabaseHealth, SchedulerHealth, TriggererHealth};

    #[component]
    fn Fixture(children: Element) -> Element {
        use_context_provider(QueryClient::new);
        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    fn stats() -> DashboardDagStats {
        DashboardDagStats {
            active_dag_count: 6,
            failed_dag_count: 2,
            running_dag_count: 1,
            queued_dag_count: 3,
        }
    }

    #[test]
    fn ssr_renders_the_stats_cards_with_their_filters() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                StatsSection {
                    stats: Some(stats()),
                    stats_loading: false,
                    hitl_count: Some(1),
                    hitl_loading: false,
                    import_errors: Some(2),
                    import_errors_loading: false,
                    plugin_import_errors: Some(1),
                    plugin_import_errors_loading: false,
                }
            }
        });
        assert!(html.contains(">Stats<"), "{html}");
        assert!(html.contains(">Failed Dags<"), "{html}");
        assert!(html.contains(">Queued Dags<"), "{html}");
        assert!(html.contains(">Running Dags<"), "{html}");
        assert!(html.contains(">Active Dags<"), "{html}");
        assert!(html.contains("Dag Import Errors"), "{html}");
        assert!(html.contains("Plugin Import Error"), "{html}");
        assert!(
            html.contains("href=\"/dags?last_dag_run_state=failed\""),
            "{html}"
        );
        assert!(
            html.contains("href=\"/dags?has_import_errors=true\""),
            "{html}"
        );
        assert!(html.contains("data-testid=\"stats-card\""), "{html}");
    }

    #[test]
    fn ssr_renders_the_health_badges_from_detailed_status() {
        let health = HealthResponse {
            metadatabase: MetaDatabaseHealth {
                status: "healthy".into(),
            },
            scheduler: SchedulerHealth {
                status: "healthy".into(),
                latest_scheduler_heartbeat: None,
                detailed_status: Some("degraded".into()),
                instances: None,
            },
            triggerer: TriggererHealth {
                status: "unhealthy".into(),
                latest_triggerer_heartbeat: None,
                detailed_status: None,
                instances: None,
            },
            dag_processor: airflow_ui_api::dto::dashboard::DagProcessorHealth {
                status: "healthy".into(),
                latest_dag_processor_heartbeat: None,
                detailed_status: None,
                instances: None,
            },
        };
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { HealthSection { data: Some(health), loading: false } }
        });
        assert!(html.contains(">Health<"), "{html}");
        assert!(html.contains(">MetaDatabase<"), "{html}");
        assert!(html.contains(">Scheduler<"), "{html}");
        assert!(html.contains(">Triggerer<"), "{html}");
        assert!(html.contains(">Dag Processor<"), "{html}");
    }

    #[test]
    fn the_unit_owns_only_the_root_family() {
        assert!(OWNED_PREFIXES.is_empty());
        assert_eq!(OWNED_ROUTES, &["/", "/home"]);
        assert!(crate::route_ownership::owned("/"));
        assert!(crate::route_ownership::owned("/home"));
        assert!(!crate::route_ownership::owned("/home/canary"));
        assert!(!crate::route_ownership::owned("/homepage"));
    }

    #[test]
    fn dashboard_window_derives_the_range_and_minute_cutoff_from_one_instant() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-04T15:01:47.123Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let (start, end, pending) = dashboard_window(now);
        assert_eq!(start, "2026-12-03T15:01:47.123Z");
        assert_eq!(end, "2026-12-04T15:01:47.123Z");
        assert_eq!(pending, "2026-12-04T15:01:00.000Z");
    }
}
