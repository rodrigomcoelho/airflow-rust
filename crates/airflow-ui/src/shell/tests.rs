//! SSR tests for the shell.

#[cfg(feature = "server")]
use std::rc::Rc;

use chrono::{TimeZone, Utc};
use dioxus::prelude::*;

use airflow_ui_kit::ToastKind;

use crate::shell::context::{provide_shell_with, use_shell};
use crate::shell::error_page::{ErrorPage, RouteError};
use crate::shell::layout::{DagsLayoutView, DagsNav};
use crate::shell::modals::{LanguageSelector, TimezoneSelector};
use crate::shell::model::{CurrentUser, ExtraMenuItem, NavItem, ShellData};
use crate::shell::nav::Nav;
use crate::shell::preferences::Bootstrap;
use crate::shell::{ShellToasterViewport, use_toaster};

fn data() -> ShellData {
    ShellData {
        version: Some("3.4.1".to_string()),
        extra_menu_items: vec![ExtraMenuItem {
            text: "Users".to_string(),
            href: "/security/users".to_string(),
        }],
        current_user: Some(CurrentUser {
            id: "1".into(),
            username: "airflow".to_string(),
            display_name: "airflow".to_string(),
            teams: Some(vec!["team-a".to_string(), "team-b".to_string()]),
        }),
        nav_items: vec![
            NavItem {
                name: "Review".to_string(),
                url_route: Some("review".to_string()),
                ..Default::default()
            },
            NavItem {
                name: "Metrics".to_string(),
                url_route: Some("metrics".to_string()),
                category: Some("Insights".to_string()),
                ..Default::default()
            },
        ],
        enable_swagger_ui: true,
        clock: Some(
            Utc.with_ymd_and_hms(2026, 12, 4, 15, 1, 47)
                .single()
                .expect("valid fixture time"),
        ),
        ..Default::default()
    }
}

#[component]
fn Fixture(language: String, timezone: String, data: ShellData, children: Element) -> Element {
    let bootstrap = Bootstrap {
        language,
        timezone,
        ..Default::default()
    };
    use_context_provider(crate::data::QueryClient::new);
    let _ = provide_shell_with(bootstrap, data);
    rsx! { {children} }
}

fn render_fixture(language: &str, timezone: &str, data: ShellData, element: Element) -> String {
    dioxus_ssr::render_element(rsx! {
        Fixture {
            language: language.to_string(),
            timezone: timezone.to_string(),
            data,
            {element}
        }
    })
}

fn render_nav(path: &str) -> String {
    render_fixture(
        "en",
        "UTC",
        data(),
        rsx! { Nav { current_path: path.to_string() } },
    )
}

#[component]
fn SearchFixture(search: String, children: Element) -> Element {
    let _ = crate::shell::dags_search::provide_dags_list_search(search);
    rsx! { {children} }
}

#[test]
fn nav_renders_every_standard_item_with_the_upstream_test_ids() {
    let html = render_nav("/home");

    assert!(html.contains(r#"data-testid="nav-sidebar""#), "{html}");
    assert!(html.contains(r#"data-testid="nav-dashboard-link""#));
    assert!(html.contains(r#"data-testid="nav-dags-link""#));
    assert!(html.contains(r#"data-testid="nav-assets-link""#));
    assert!(html.contains(r#"href="/home""#));
    assert!(html.contains(r#"href="/dags""#));
    assert!(html.contains(r#"href="/assets""#));

    for label in [
        "Dashboard",
        "Dags",
        "Assets",
        "Browse",
        "Admin",
        "Security",
        "Plugins",
        "Docs",
        "User",
    ] {
        assert!(html.contains(label), "missing nav label {label:?}: {html}");
    }
}

#[test]
fn nav_has_the_single_active_route() {
    let html = render_nav("/dags/canary");
    // The Dags button carries aria-current; the dashboard link must not.
    let dags = html
        .find(r#"data-testid="nav-dags-link""#)
        .expect("dags link");
    let dashboard = html
        .find(r#"data-testid="nav-dashboard-link""#)
        .expect("dashboard link");
    assert!(
        html[dags..dags + 200].contains(r#"aria-current="page""#),
        "{}",
        &html[dags..(dags + 300).min(html.len())]
    );
    assert!(
        !html[dashboard..dashboard + 200].contains(r#"aria-current="page""#),
        "dashboard must not be active on /dags"
    );

    let root = render_nav("/");
    assert!(
        !root.contains(r#"aria-current="page""#),
        "landing has no active nav item"
    );
}

#[test]
fn nav_disables_items_without_the_menu_grant() {
    let mut data = data();
    data.authorized_menu_items = vec!["Docs".to_string()];
    let html = render_fixture(
        "en",
        "UTC",
        data,
        rsx! { Nav { current_path: "/home".to_string() } },
    );

    assert!(
        html.contains(r#"aria-label="Dags" disabled=true data-testid="nav-dags-link""#),
        "Dags must be a disabled button without the grant"
    );
    let assets = html
        .find(r#"data-testid="nav-assets-link""#)
        .expect("assets");
    assert!(
        html[assets..assets + 120].contains(r#"aria-disabled="true""#),
        "Assets must look disabled without the grant"
    );
}

#[test]
fn remembered_dags_filters_reach_the_sidebar_and_sub_nav_links() {
    let html = render_fixture(
        "en",
        "UTC",
        data(),
        rsx! {
            SearchFixture { search: "tags=a&paused=false".to_string(),
                Nav { current_path: "/home".to_string() }
                DagsNav { current_path: "/dag_runs".to_string() }
            }
        },
    );
    assert!(
        html.contains(r#"href="/dags?tags=a&#38;paused=false""#),
        "{html}"
    );
    assert_eq!(
        html.matches(r#"href="/dags?tags=a&#38;paused=false""#)
            .count(),
        2,
        "the sidebar Dags button and sub-nav Dags tab both reopen the remembered list"
    );
    assert!(html.contains(r#"href="/dag_runs""#));
    assert!(html.contains(r#"href="/task_instances""#));
}

#[test]
fn dags_sub_nav_has_the_three_upstream_tabs_and_exact_active_state() {
    let html = render_fixture(
        "en",
        "UTC",
        data(),
        rsx! { DagsNav { current_path: "/dag_runs".to_string() } },
    );
    assert!(html.contains("airflow-nav-tabs"));
    assert!(html.contains(r#"href="/dags""#));
    assert!(html.contains(r#"href="/dag_runs""#));
    assert!(html.contains(r#"href="/task_instances""#));
    assert!(html.contains("Dag Runs"));
    assert!(html.contains("Task Instances"));

    let active = html.find(r#"href="/dag_runs""#).expect("dag runs tab");
    assert!(
        html[active..active + 160].contains(r#"aria-current="page""#),
        "{}",
        &html[active..(active + 200).min(html.len())]
    );
    let dags = html.find(r#"href="/dags""#).expect("dags tab");
    let dag_runs = html.find(r#"href="/dag_runs""#).expect("dag runs tab");
    assert!(
        !html[dags..dag_runs].contains(r#"aria-current="page""#),
        "the Dags tab is exact and stays inactive on /dag_runs"
    );

    let dags_layout = render_fixture(
        "en",
        "UTC",
        data(),
        rsx! { DagsLayoutView { current_path: "/dags".to_string(), p { "page" } } },
    );
    assert!(dags_layout.contains("page"));
}

#[test]
fn language_selector_lists_all_locales_and_marks_rtl() {
    let html = render_fixture("he", "UTC", data(), rsx! { LanguageSelector {} });
    assert_eq!(
        html.matches("<option").count(),
        21,
        "every supported locale is offered"
    );
    assert!(html.contains("עברית (he)"), "{html}");
    assert!(html.contains("RTL"));
    assert!(html.contains(r#"value="he""#));
    assert!(html.contains(r#"selected"#));
}

#[test]
fn language_selector_lists_plugin_languages_with_the_code_as_the_name() {
    let mut data = data();
    data.extra_languages = vec!["xx".to_string(), "de".to_string()];
    let html = render_fixture("en", "UTC", data, rsx! { LanguageSelector {} });

    assert_eq!(
        html.matches("<option").count(),
        22,
        "the plugin code is added and the bundled de is not duplicated"
    );
    assert!(html.contains(r#"value="xx""#), "{html}");
    assert!(
        html.contains(">xx<"),
        "the code is the fallback label: {html}"
    );
}

#[component]
fn LanguageSwitchProbe(language: String) -> Element {
    let shell = use_shell();
    use_hook(move || shell.set_language(&language));
    let current = shell.language();
    let direction = shell.direction().as_str().to_uppercase();
    rsx! {
        span { "{current}" }
        span { "{direction}" }
    }
}

#[test]
fn set_language_accepts_plugin_codes_and_rejects_unknown_ones() {
    let mut data = data();
    data.extra_languages = vec!["xx".to_string()];

    let html = render_fixture(
        "en",
        "UTC",
        data.clone(),
        rsx! { LanguageSwitchProbe { language: "xx".to_string() } },
    );
    assert!(
        html.contains("xx"),
        "the plugin code becomes the locale: {html}"
    );

    let html = render_fixture(
        "en",
        "UTC",
        data,
        rsx! { LanguageSwitchProbe { language: "yy".to_string() } },
    );
    assert!(
        html.contains("en") && !html.contains("yy"),
        "an unknown code keeps the current locale: {html}"
    );
}

#[test]
fn timezone_selector_puts_utc_first_and_renders_the_current_clock() {
    let html = render_fixture("en", "Europe/Lisbon", data(), rsx! { TimezoneSelector {} });
    assert!(html.contains(r#"value="Europe/Lisbon""#));
    assert!(html.contains("UTC (Coordinated Universal Time)"));
    assert!(html.contains("Current time in Europe/Lisbon:"));
    assert!(html.contains("2026-12-04 15:01:47"));
    let utc = html.find(r#"<option value="UTC""#).expect("utc option");
    let lisbon = html
        .find(r#"<option value="Europe/Lisbon""#)
        .expect("lisbon option");
    assert!(utc < lisbon);
}

#[test]
fn error_page_defaults_to_the_404_copy() {
    let html = render_fixture("en", "UTC", data(), rsx! { ErrorPage {} });
    assert!(html.contains("404"));
    assert!(html.contains("Page Not Found. Please check the URL and try again."));
    assert!(html.contains("Back"));
    assert!(html.contains("Home"));
    assert!(html.contains("airflow-error-page"));
}

#[test]
fn error_page_renders_a_status_and_message() {
    let html = render_fixture(
        "en",
        "UTC",
        data(),
        rsx! {
            ErrorPage {
                error: RouteError::Status {
                    code: 503,
                    message: Some("Scheduler unavailable".to_string()),
                },
            }
        },
    );
    assert!(html.contains("503"));
    assert!(html.contains("Scheduler unavailable"));

    let message = render_fixture(
        "en",
        "UTC",
        data(),
        rsx! { ErrorPage { error: RouteError::Message("boom".to_string()) } },
    );
    assert!(message.contains("Error"));
    assert!(message.contains("boom"));
}

#[component]
fn GlobalToasterProbe() -> Element {
    let toaster = use_toaster();
    use_hook(move || {
        toaster.push(
            ToastKind::Error,
            "Token Generation Failed",
            "The token request was rejected",
        );
    });
    rsx! { ShellToasterViewport {} }
}

#[test]
fn global_toaster_renders_a_pushed_error_toast() {
    let html = dioxus_ssr::render_element(rsx! { GlobalToasterProbe {} });
    assert!(html.contains("airflow-toaster"), "{html}");
    assert!(html.contains(r#"data-testid="toast""#), "{html}");
    assert!(html.contains(r#"data-type="error""#), "{html}");
    assert!(html.contains(r#"role="alert""#), "{html}");
    assert!(html.contains("Token Generation Failed"), "{html}");
    assert!(html.contains("The token request was rejected"), "{html}");
    assert!(html.contains("airflow-toast-close"), "{html}");
}

#[component]
fn TitleOnlyToastProbe() -> Element {
    let toaster = use_toaster();
    use_hook(move || {
        toaster.push(ToastKind::Success, "Saved", "");
    });
    rsx! { ShellToasterViewport {} }
}

#[test]
fn an_empty_description_renders_no_description_line() {
    let html = dioxus_ssr::render_element(rsx! { TitleOnlyToastProbe {} });
    assert!(html.contains("Saved"), "{html}");
    assert!(html.contains(r#"data-type="success""#), "{html}");
    assert!(!html.contains("airflow-toast-description"), "{html}");
}

#[component]
fn ForbiddenNoticeProbe() -> Element {
    let client = crate::data::use_query_client();
    if client.forbidden_notice().is_none() {
        client.observe_mutation_failure(&crate::data::error::QueryError::from_status(
            403,
            "Forbidden",
        ));
    }
    rsx! { ShellToasterViewport {} }
}

#[test]
fn a_mutation_403_renders_the_single_forbidden_error_toast() {
    let html = render_fixture("en", "UTC", data(), rsx! { ForbiddenNoticeProbe {} });
    assert!(html.contains("Access Denied"), "{html}");
    assert!(
        html.contains("You do not have permission to perform this action."),
        "{html}"
    );
    assert!(html.contains(r#"data-type="error""#), "{html}");
    assert_eq!(html.matches(r#"data-testid="toast""#).count(), 1, "{html}");
}

// `App` awaits its shell server function during SSR; only the `server` build runs it in process.
#[cfg(feature = "server")]
#[component]
fn RoutedApp(path: String) -> Element {
    dioxus::history::provide_history_context(Rc::new(
        dioxus::history::MemoryHistory::with_initial_path(path),
    ));
    rsx! { crate::App {} }
}

#[cfg(feature = "server")]
#[test]
fn the_router_layout_wraps_every_page_in_the_shell() {
    let mut dom = VirtualDom::new_with_props(
        RoutedApp,
        RoutedAppProps {
            path: "/variables".to_string(),
        },
    );
    dom.rebuild_in_place();
    let html = dioxus_ssr::render(&dom);

    assert!(html.contains("airflow-nav"), "{html}");
    assert!(html.contains(r#"data-testid="nav-sidebar""#));
    assert!(html.contains(r#"data-testid="main-content""#));
    assert!(
        html.contains(r#"class="airflow-toaster""#),
        "the app root mounts the global toaster"
    );
    assert!(
        html.contains("Variables"),
        "the placeholder page renders inside the outlet"
    );
}
