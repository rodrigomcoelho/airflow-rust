//! `/settings`: the browser-local preference page.
//!
//! Ports `pages/Settings/Settings.tsx` of Apache Airflow 3.4.0. Every control writes one of the
//! 11 global `localStorage` keys through [`super::storage`]; nothing is sent to the server (the
//! reference page has no query). The layout follows the reference markup: a 720 px column, seven
//! uppercase section headings and rows whose dividers come from `Stack divideY`.
//!
//! The controls are the Chakra recipes Airflow pins: `Select` is `sm` (36 px trigger) and
//! `Switch` is `sm` (32×16 px track). The segmented control is
//! `system-components/SegmentedControl.tsx`: ghost `md` buttons in a muted group.

use airflow_ui_api::{StorageKey, UserSettings};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::shell::use_shell;

use super::storage;

const SETTINGS_CSS: &str = concat!(
    include_str!("preflight.css"),
    include_str!("settings.css")
);

/// Applies one preference, stores it and re-renders.
fn update<T: serde::Serialize>(
    mut current: Signal<UserSettings>,
    key: StorageKey,
    value: T,
    set: impl FnOnce(&mut UserSettings, &T),
) {
    let mut next = current();
    set(&mut next, &value);
    current.set(next);
    storage::persist(key, &value);
}

#[component]
pub(crate) fn SettingsPage() -> Element {
    let shell = use_shell();
    let config = crate::data::config::use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "settings.title"));

    let current = use_signal(storage::defaults);

    // `useLocalStorage` reads after mount: SSR renders the defaults, the browser's saved values
    // arrive on the first client effect so hydration sees the same tree.
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_effect(move || {
        let mut current = current;
        if let Some(settings) = storage::load() {
            current.set(settings);
        }
    });

    let settings = current();
    let landing_options = vec![
        (
            "dashboard".to_string(),
            shell.t("common", "settings.general.landingPage.options.dashboard"),
        ),
        (
            "dags".to_string(),
            shell.t("common", "settings.general.landingPage.options.dags"),
        ),
    ];
    let direction_options = vec![
        (
            "RIGHT".to_string(),
            shell.t("components", "graph.directionRight"),
        ),
        (
            "LEFT".to_string(),
            shell.t("components", "graph.directionLeft"),
        ),
        ("UP".to_string(), shell.t("components", "graph.directionUp")),
        (
            "DOWN".to_string(),
            shell.t("components", "graph.directionDown"),
        ),
    ];
    let tab_options = vec![
        ("logs".to_string(), shell.t("dag", "tabs.logs")),
        ("details".to_string(), shell.t("dag", "tabs.details")),
        (
            "rendered_templates".to_string(),
            shell.t("dag", "tabs.renderedTemplates"),
        ),
        ("code".to_string(), shell.t("dag", "tabs.code")),
        ("events".to_string(), shell.t("dag", "tabs.auditLog")),
        (
            "asset_events".to_string(),
            shell.t("dag", "tabs.assetEvents"),
        ),
        ("xcom".to_string(), shell.t("dag", "tabs.xcom")),
    ];
    let clear_run_options = vec![
        (
            "existingTasks".to_string(),
            shell.t("dags", "runAndTaskActions.options.existingTasks"),
        ),
        (
            "onlyFailed".to_string(),
            shell.t("dags", "runAndTaskActions.options.onlyFailed"),
        ),
        (
            "newTasks".to_string(),
            shell.t("dags", "runAndTaskActions.options.queueNew"),
        ),
    ];
    let directional_options = vec![
        (
            "past".to_string(),
            shell.t("dags", "runAndTaskActions.options.past"),
        ),
        (
            "future".to_string(),
            shell.t("dags", "runAndTaskActions.options.future"),
        ),
        (
            "upstream".to_string(),
            shell.t("dags", "runAndTaskActions.options.upstream"),
        ),
        (
            "downstream".to_string(),
            shell.t("dags", "runAndTaskActions.options.downstream"),
        ),
    ];
    let mut clear_task_options = directional_options.clone();
    clear_task_options.push((
        "onlyFailed".to_string(),
        shell.t("dags", "runAndTaskActions.options.onlyFailed"),
    ));

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: SETTINGS_CSS }
        div { class: "settings-page",
            h2 { class: "settings-title", {shell.t("common", "settings.title")} }
            p { class: "settings-description", {shell.t("common", "settings.description")} }
            div { class: "settings-sections",
                SettingsSection { title: shell.t("common", "settings.general.title"),
                    SelectSetting {
                        label: shell.t("common", "settings.general.landingPage.label"),
                        helper: shell.t("common", "settings.general.landingPage.helper"),
                        testid: "default-landing-page".to_string(),
                        value: settings.default_landing_page.clone(),
                        options: landing_options,
                        on_change: move |value: String| {
                            update(current, StorageKey::DefaultLandingPage, value, |settings, value| {
                                settings.default_landing_page = value.clone();
                            });
                        },
                    }
                }
                SettingsSection { title: shell.t("common", "settings.search.title"),
                    SettingRow {
                        label: shell.t("common", "settings.search.matchAnywhere.label"),
                        helper: shell.t("common", "settings.search.matchAnywhere.helper"),
                        SwitchSetting {
                            checked: settings.default_match_anywhere,
                            testid: "default-match-anywhere".to_string(),
                            aria_label: shell.t("common", "settings.search.matchAnywhere.label"),
                            on_change: move |checked: bool| {
                                update(current, StorageKey::DefaultMatchAnywhere, checked, |settings, checked| {
                                    settings.default_match_anywhere = *checked;
                                });
                            },
                        }
                    }
                }
                SettingsSection { title: shell.t("common", "settings.dagsList.title"),
                    SettingRow {
                        label: shell.t("common", "settings.dagsList.recentTasks.label"),
                        helper: shell.t("common", "settings.dagsList.recentTasks.helper"),
                        SwitchSetting {
                            checked: settings.dags_list_show_recent_tasks,
                            testid: "dags-list-show-recent-tasks".to_string(),
                            aria_label: shell.t("common", "settings.dagsList.recentTasks.label"),
                            on_change: move |checked: bool| {
                                update(current, StorageKey::DagsListShowRecentTasks, checked, |settings, checked| {
                                    settings.dags_list_show_recent_tasks = *checked;
                                });
                            },
                        }
                    }
                }
                SettingsSection { title: shell.t("common", "settings.graph.title"),
                    SettingRow {
                        label: shell.t("common", "settings.graph.taskGroupsExpanded.label"),
                        helper: shell.t("common", "settings.graph.taskGroupsExpanded.helper"),
                        SwitchSetting {
                            checked: settings.default_task_groups_expanded,
                            testid: "default-task-groups-expanded".to_string(),
                            aria_label: shell.t("common", "settings.graph.taskGroupsExpanded.label"),
                            on_change: move |checked: bool| {
                                update(current, StorageKey::DefaultTaskGroupsExpanded, checked, |settings, checked| {
                                    settings.default_task_groups_expanded = *checked;
                                });
                            },
                        }
                    }
                    SelectSetting {
                        label: shell.t("common", "settings.graph.defaultDirection.label"),
                        helper: shell.t("common", "settings.graph.defaultDirection.helper"),
                        testid: "default-graph-direction".to_string(),
                        value: settings.default_graph_direction.clone(),
                        options: direction_options,
                        on_change: move |value: String| {
                            update(current, StorageKey::DefaultGraphDirection, value, |settings, value| {
                                settings.default_graph_direction = value.clone();
                            });
                        },
                    }
                }
                SettingsSection { title: shell.t("common", "settings.clearing.title"),
                    SegmentedSetting {
                        label: shell.t("common", "settings.clearing.runSelection.label"),
                        helper: shell.t("common", "settings.clearing.runSelection.helper"),
                        options: clear_run_options,
                        selected: settings.clear_run_default_options.clone(),
                        multiple: false,
                        on_change: move |values: Vec<String>| {
                            update(current, StorageKey::ClearRunDefaultOptions, values, |settings, values| {
                                settings.clear_run_default_options = values.clone();
                            });
                        },
                    }
                    SegmentedSetting {
                        label: shell.t("common", "settings.clearing.taskSelection.label"),
                        helper: shell.t("common", "settings.clearing.taskSelection.helper"),
                        options: clear_task_options,
                        selected: settings.clear_task_instance_default_options.clone(),
                        multiple: true,
                        on_change: move |values: Vec<String>| {
                            update(current, StorageKey::ClearTaskInstanceDefaultOptions, values, |settings, values| {
                                settings.clear_task_instance_default_options = values.clone();
                            });
                        },
                    }
                    SettingRow {
                        label: shell.t("common", "settings.clearing.preventRunningTask.label"),
                        helper: shell.t("common", "settings.clearing.preventRunningTask.helper"),
                        SwitchSetting {
                            checked: settings.clear_prevent_running_task,
                            testid: "clear-prevent-running-task".to_string(),
                            aria_label: shell.t("common", "settings.clearing.preventRunningTask.label"),
                            on_change: move |checked: bool| {
                                update(current, StorageKey::ClearPreventRunningTask, checked, |settings, checked| {
                                    settings.clear_prevent_running_task = *checked;
                                });
                            },
                        }
                    }
                    SettingRow {
                        label: shell.t("common", "settings.clearing.keepTaskState.label"),
                        helper: shell.t("common", "settings.clearing.keepTaskState.helper"),
                        SwitchSetting {
                            checked: settings.clear_keep_task_state,
                            testid: "clear-keep-task-state".to_string(),
                            aria_label: shell.t("common", "settings.clearing.keepTaskState.label"),
                            on_change: move |checked: bool| {
                                update(current, StorageKey::ClearKeepTaskState, checked, |settings, checked| {
                                    settings.clear_keep_task_state = *checked;
                                });
                            },
                        }
                    }
                }
                SettingsSection { title: shell.t("common", "settings.marking.title"),
                    SegmentedSetting {
                        label: shell.t("common", "settings.marking.taskSelection.label"),
                        helper: shell.t("common", "settings.marking.taskSelection.helper"),
                        options: directional_options,
                        selected: settings.mark_task_instance_default_options.clone(),
                        multiple: true,
                        on_change: move |values: Vec<String>| {
                            update(current, StorageKey::MarkTaskInstanceDefaultOptions, values, |settings, values| {
                                settings.mark_task_instance_default_options = values.clone();
                            });
                        },
                    }
                }
                SettingsSection { title: shell.t("common", "settings.taskInstance.title"),
                    SelectSetting {
                        label: shell.t("common", "settings.taskInstance.defaultTab.label"),
                        helper: shell.t("common", "settings.taskInstance.defaultTab.helper"),
                        testid: "default-task-instance-tab".to_string(),
                        value: settings.default_task_instance_tab.clone(),
                        options: tab_options,
                        on_change: move |value: String| {
                            update(current, StorageKey::DefaultTaskInstanceTab, value, |settings, value| {
                                settings.default_task_instance_tab = value.clone();
                            });
                        },
                    }
                }
            }
        }
    }
}

/// One section: the uppercase heading and the rows, divided by `Stack divideY`.
#[component]
fn SettingsSection(title: String, children: Element) -> Element {
    rsx! {
        div { class: "settings-section",
            h2 { class: "settings-section-title", "{title}" }
            div { class: "settings-section-rows", {children} }
        }
    }
}

/// `SettingRow`: the label/helper column and the control, space-between.
#[component]
fn SettingRow(label: String, #[props(default)] helper: Option<String>, children: Element) -> Element {
    rsx! {
        div { class: "settings-row",
            div { class: "settings-row-copy",
                p { class: "settings-row-label", "{label}" }
                if let Some(helper) = helper {
                    p { class: "settings-row-helper", "{helper}" }
                }
            }
            {children}
        }
    }
}

/// The reference `SelectSetting`: a Chakra `Select` trigger with the label of the current value.
#[component]
fn SelectSetting(
    label: String,
    #[props(default)] helper: Option<String>,
    testid: String,
    value: String,
    options: Vec<(String, String)>,
    on_change: EventHandler<String>,
) -> Element {
    let mut open = use_signal(|| false);
    let selected_label = options
        .iter()
        .find(|(option, _)| *option == value)
        .map(|(_, label)| label.clone())
        .unwrap_or_default();
    rsx! {
        div { class: "settings-row",
            div { class: "settings-row-copy",
                p { class: "settings-row-label", "{label}" }
                if let Some(helper) = helper {
                    p { class: "settings-row-helper", "{helper}" }
                }
            }
            div { class: "settings-select",
                div { class: "settings-select-control",
                    button {
                        r#type: "button",
                        class: "settings-select-trigger",
                        "data-testid": testid,
                        role: "combobox",
                        "aria-haspopup": "listbox",
                        "aria-expanded": if open() { "true" } else { "false" },
                        onclick: move |_| open.toggle(),
                        span { class: "settings-select-value", "{selected_label}" }
                    }
                    div { class: "settings-select-indicator-group", aria_hidden: "true",
                        span { class: "settings-select-indicator", {chevron_down()} }
                    }
                }
                if open() {
                    div { class: "settings-select-content", role: "listbox",
                        for (option_value, option_label) in options.iter().cloned() {
                            button {
                                r#type: "button",
                                role: "option",
                                class: "settings-select-item",
                                "aria-selected": if option_value == value { "true" } else { "false" },
                                onclick: {
                                    let option_value = option_value.clone();
                                    move |_| {
                                        on_change.call(option_value.clone());
                                        open.set(false);
                                    }
                                },
                                "{option_label}"
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The reference `Switch`: a Chakra `sm` solid switch (32×16 px track).
#[component]
fn SwitchSetting(
    checked: bool,
    testid: String,
    aria_label: String,
    on_change: EventHandler<bool>,
) -> Element {
    rsx! {
        label {
            class: "settings-switch",
            "data-testid": testid,
            "data-state": if checked { "checked" } else { "unchecked" },
            input {
                r#type: "checkbox",
                class: "settings-switch-input",
                role: "switch",
                checked,
                "aria-label": aria_label,
                onchange: move |event| on_change.call(event.checked()),
            }
            span { class: "settings-switch-control", aria_hidden: "true",
                span { class: "settings-switch-thumb" }
            }
        }
    }
}

/// The reference `ToggleSetting` + `SegmentedControl`: ghost `md` buttons in a muted group.
#[component]
fn SegmentedSetting(
    label: String,
    #[props(default)] helper: Option<String>,
    options: Vec<(String, String)>,
    selected: Vec<String>,
    multiple: bool,
    on_change: EventHandler<Vec<String>>,
) -> Element {
    let click = {
        let selected = selected.clone();
        move |value: String| {
            let mut next = selected.clone();
            if multiple {
                if let Some(index) = next.iter().position(|entry| *entry == value) {
                    next.remove(index);
                } else {
                    next.push(value);
                }
            } else if !next.contains(&value) {
                next = vec![value];
            }
            on_change.call(next);
        }
    };
    rsx! {
        div { class: "settings-toggle",
            p { class: "settings-row-label", "{label}" }
            if let Some(helper) = helper {
                p { class: "settings-row-helper settings-toggle-helper", "{helper}" }
            }
            div { class: "settings-segments",
                for (value, option_label) in options {
                    button {
                        r#type: "button",
                        class: "settings-segment",
                        "aria-pressed": if selected.contains(&value) { "true" } else { "false" },
                        "data-selected": if selected.contains(&value) { "true" } else { "false" },
                        onclick: {
                            let click = click.clone();
                            move |_| click(value.clone())
                        },
                        "{option_label}"
                    }
                }
            }
        }
    }
}

/// Chakra's `ChevronDownIcon`, the select indicator.
fn chevron_down() -> Element {
    rsx! {
        svg {
            class: "settings-select-chevron",
            "aria-hidden": "true",
            "focusable": "false",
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
