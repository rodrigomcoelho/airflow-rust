//! The trigger-run dialog (`components/TriggerDag/*`, Airflow 3.4.0).
//!
//! Faithful pieces: the manual-run permission from `allowed_run_types`, the logical date defaulted
//! to now in the selected timezone, the two data-interval modes, the paused-Dag choice
//! (unpause / drain / keep paused), the advanced fields (run id, partition key, note) and the JSON
//! configuration with the Dag's declared Params as its defaults. A run page whose selected run has
//! a non-empty config also offers "trigger again with this config" and "edit config and trigger".
//!
//! Not ported here: the single/backfill mode switch and the recent-configurations list belong to
//! the Backfills route (RT-09) and the flexible Params form (FND-17); the configuration stays a
//! JSON textarea, which is the same value the reference sends.

use chrono::{LocalResult, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use dioxus::prelude::*;
use serde_json::{Map, Value, json};

use airflow_ui_kit::{Button, ButtonVariant, Dialog, DialogSize};

use crate::data::QueryClient;
use crate::data::detail as detail_api;
use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::shell::use_shell;

/// Every string the trigger UI shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggerLabels {
    pub title: String,
    pub button: String,
    pub logical_date: String,
    pub run_id: String,
    pub run_id_help: String,
    pub note: String,
    pub note_placeholder: String,
    pub conf: String,
    pub data_interval: String,
    pub data_interval_auto: String,
    pub data_interval_manual: String,
    pub interval_start: String,
    pub interval_end: String,
    pub partition_key: String,
    pub partition_key_help: String,
    pub dag_start_end_both: String,
    pub dag_start_end_start: String,
    pub dag_start_end_end: String,
    pub no_task_will_run: String,
    pub paused_title: String,
    pub unpause: String,
    pub unpause_description: String,
    pub drain: String,
    pub drain_description: String,
    pub keep_paused: String,
    pub keep_paused_description: String,
    pub unfinished_runs: String,
    pub trigger_options: String,
    pub trigger_again: String,
    pub edit_config: String,
    pub manual_run_denied: String,
    pub cancel: String,
    pub close: String,
    pub invalid_conf: String,
    pub invalid_date: String,
    pub invalid_interval: String,
}

impl TriggerLabels {
    /// Fills the two interpolations upstream puts in the Dag start/end helper.
    pub fn dag_start_end(&self, start: Option<&str>, end: Option<&str>) -> Option<String> {
        match (start, end) {
            (Some(start), Some(end)) => Some(
                self.dag_start_end_both
                    .replace("{{startDate}}", start)
                    .replace("{{endDate}}", end),
            ),
            (Some(start), None) => Some(self.dag_start_end_start.replace("{{startDate}}", start)),
            (None, Some(end)) => Some(self.dag_start_end_end.replace("{{endDate}}", end)),
            (None, None) => None,
        }
    }
}

/// The payload the dialog hands to the mutation.
#[derive(Clone, Debug, PartialEq)]
struct Submit {
    request: detail_api::TriggerRequest,
    unpause_first: bool,
}

impl Submit {
    fn body(&self) -> Value {
        let request = &self.request;
        json!({
            "dag_run_id": request.dag_run_id,
            "logical_date": request.logical_date,
            "data_interval_start": request.data_interval_start,
            "data_interval_end": request.data_interval_end,
            "conf": request.conf,
            "note": request.note,
            "partition_key": request.partition_key,
            "drain_dag": request.drain_dag,
        })
    }
}

/// The trigger button, its optional config menu and the dialog.
#[component]
pub fn TriggerDagButton(
    dag_id: String,
    dag_display_name: String,
    #[props(default)] allowed_run_types: Option<Vec<String>>,
    #[props(default)] is_paused: bool,
    #[props(default)] has_schedule: bool,
    #[props(default)] is_partitioned: bool,
    #[props(default)] is_backfillable: bool,
    #[props(default)] max_active_runs: Option<i32>,
    #[props(default)] start_date: Option<String>,
    #[props(default)] end_date: Option<String>,
    #[props(default)] default_conf: Map<String, Value>,
    /// The selected run's config on a run route; `None` elsewhere or when it is empty.
    #[props(default)]
    selected_run_conf: Option<Value>,
    timezone: String,
    labels: TriggerLabels,
    on_triggered: EventHandler<String>,
    #[props(default)] disabled_title: Option<String>,
) -> Element {
    let manual_denied = allowed_run_types
        .as_ref()
        .is_some_and(|types| !types.iter().any(|kind| kind == "manual"));
    let [mut dialog_open, mut menu_open] = [use_signal(|| false), use_signal(|| false)];
    let mut prefill = use_signal(|| None::<Value>);
    let client = try_consume_context::<QueryClient>();
    let on_quick_trigger = on_triggered;
    let quick_dag_id = dag_id.clone();

    let button_label = labels.button.clone();
    let denied = disabled_title.clone();
    let tooltip = denied.clone().unwrap_or_else(|| button_label.clone());
    rsx! {
        div { class: "detail-trigger", title: tooltip,
            Button {
                variant: ButtonVariant::Outline,
                disabled: manual_denied,
                "data-testid": "trigger-dag-button",
                "aria-label": labels.title.clone(),
                class: if selected_run_conf.is_some() { "detail-trigger__main detail-trigger__main--attached" } else { "detail-trigger__main" },
                onclick: move |_| {
                    if !manual_denied {
                        prefill.set(None);
                        dialog_open.set(true);
                    }
                },
                {play_icon()}
                "{button_label}"
            }
            if let Some(conf) = selected_run_conf.clone() {
                button {
                    r#type: "button",
                    class: "detail-trigger__caret",
                    "data-testid": "trigger-dag-options-button",
                    "aria-label": labels.trigger_options.clone(),
                    "aria-haspopup": "menu",
                    "aria-expanded": menu_open(),
                    disabled: manual_denied,
                    onclick: move |_| menu_open.toggle(),
                    {chevron_down()}
                }
                if menu_open() {
                    div { class: "detail-menu", role: "menu",
                        button {
                            r#type: "button",
                            role: "menuitem",
                            class: "detail-menu__item",
                            onclick: {
                                let conf = conf.clone();
                                let dag_id = quick_dag_id.clone();
                                let client = client.clone();
                                move |_| {
                                    menu_open.set(false);
                                    // Same as `handleTriggerAgainWithConfig`: only the config
                                    // carries over; the server creates the id and logical date.
                                    let body = json!({
                                        "conf": conf,
                                        "logical_date": Value::Null,
                                        "dag_run_id": Value::Null,
                                    });
                                    let dag_id = dag_id.clone();
                                    let client = client.clone();
                                    spawn(async move {
                                        if let Ok(run) = detail_api::trigger_dag(dag_id, body).await {
                                            if let Some(client) = client {
                                                for endpoint in [
                                                    detail_api::DAG_DETAILS,
                                                    detail_api::DAG_LIST,
                                                    detail_api::DAG_RUN_LIST,
                                                    detail_api::GRID_RUNS,
                                                    detail_api::GRID_STRUCTURE,
                                                ] {
                                                    client.invalidate(endpoint);
                                                }
                                            }
                                            on_quick_trigger.call(run.dag_run_id);
                                        }
                                    });
                                }
                            },
                            "{labels.trigger_again}"
                        }
                        button {
                            r#type: "button",
                            role: "menuitem",
                            class: "detail-menu__item",
                            onclick: {
                                let conf = conf.clone();
                                move |_| {
                                    menu_open.set(false);
                                    prefill.set(Some(conf.clone()));
                                    dialog_open.set(true);
                                }
                            },
                            "{labels.edit_config}"
                        }
                    }
                }
            }
        }
        if dialog_open() {
            TriggerDialog {
                dag_id: dag_id.clone(),
                dag_display_name: dag_display_name.clone(),
                is_paused,
                has_schedule,
                is_partitioned,
                is_backfillable,
                max_active_runs,
                start_date: start_date.clone(),
                end_date: end_date.clone(),
                default_conf: default_conf.clone(),
                prefill: prefill(),
                timezone: timezone.clone(),
                labels: labels.clone(),
                on_close: move |_| dialog_open.set(false),
                on_triggered: move |run_id| {
                    dialog_open.set(false);
                    on_triggered.call(run_id);
                },
            }
        }
    }
}

/// The dialog itself. It mounts only while open, so every open starts from the defaults.
#[component]
fn TriggerDialog(
    dag_id: String,
    dag_display_name: String,
    #[props(default)] is_paused: bool,
    #[props(default)] has_schedule: bool,
    #[props(default)] is_partitioned: bool,
    #[props(default)] is_backfillable: bool,
    #[props(default)] max_active_runs: Option<i32>,
    #[props(default)] start_date: Option<String>,
    #[props(default)] end_date: Option<String>,
    default_conf: Map<String, Value>,
    #[props(default)] prefill: Option<Value>,
    timezone: String,
    labels: TriggerLabels,
    on_close: EventHandler<()>,
    on_triggered: EventHandler<String>,
) -> Element {
    let initial_conf = match prefill {
        Some(Value::Object(map)) if !map.is_empty() => Value::Object(map),
        _ => Value::Object(default_conf.clone()),
    };
    let initial_conf =
        serde_json::to_string_pretty(&initial_conf).unwrap_or_else(|_| "{}".to_string());
    let now = now_local(&timezone);
    let initial_logical_date = if is_partitioned {
        String::new()
    } else {
        now.clone()
    };
    let mut logical_date = use_signal(|| initial_logical_date);
    let mut run_id = use_signal(String::new);
    let mut note = use_signal(String::new);
    let mut partition_key = use_signal(String::new);
    let mut conf = use_signal(|| initial_conf);
    let mut interval_mode = use_signal(|| "auto".to_string());
    let mut interval_start = use_signal(String::new);
    let mut interval_end = use_signal(String::new);
    let mut paused_action = use_signal(|| "unpause".to_string());
    let mut conf_error = use_signal(|| None::<String>);
    let mut date_error = use_signal(|| None::<String>);
    let mut interval_error = use_signal(|| None::<String>);
    let mut submit_error = use_signal(|| None::<String>);
    let shell = use_shell();
    let mut run_mode = use_signal(|| "single".to_string());
    let single_mode = run_mode() == "single";

    let dag_id_for_call = dag_id.clone();
    let trigger = use_mutation(
        move |submit: Submit| {
            let dag_id = dag_id_for_call.clone();
            async move {
                if submit.unpause_first {
                    detail_api::patch_dag(dag_id.clone(), json!({ "is_paused": false }))
                        .await
                        .map_err(QueryError::from_server_fn)?;
                }
                detail_api::trigger_dag(dag_id, submit.body())
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![
                detail_api::DAG_DETAILS,
                detail_api::DAG_LIST,
                detail_api::DAG_RUN_LIST,
                detail_api::GRID_RUNS,
                detail_api::GRID_STRUCTURE,
                "GridServiceGetGridTISummaries",
                crate::data::operations::DAG_RUN_STATE_COUNTS,
                crate::data::operations::DAG_RECENT_TASK_STATE_COUNTS,
            ],
            on_success: Some(EventHandler::new(move |run: detail_api::DagRunSummary| {
                on_triggered.call(run.dag_run_id);
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                submit_error.set(Some(error.message));
            })),
        },
    );
    let pending = trigger.is_pending();

    let date_helper = labels.dag_start_end(start_date.as_deref(), end_date.as_deref());
    let outside_range = outside_dag_range(
        &logical_date(),
        &timezone,
        start_date.as_deref(),
        end_date.as_deref(),
    );
    let captured = (
        logical_date(),
        run_id(),
        note(),
        partition_key(),
        conf(),
        interval_mode(),
        interval_start(),
        interval_end(),
        paused_action(),
    );
    let submit_label = labels.button.clone();
    let single_title = format!("{} - {dag_display_name}", labels.title);
    let backfill_title = format!(
        "{} - {dag_display_name}",
        shell.t("components", "backfill.title")
    );
    let title = if single_mode {
        single_title
    } else {
        backfill_title
    };
    rsx! {
        Dialog {
            open: true,
            on_open_change: move |open: bool| {
                if !open {
                    on_close.call(());
                }
            },
            title: title.clone(),
            size: DialogSize::Xl,
            close_label: labels.close.clone(),
            footer: single_mode.then({
                let timezone = timezone.clone();
                move || rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| on_close.call(()),
                    "{labels.cancel}"
                }
                Button {
                    "data-testid": "trigger-dag-submit",
                    disabled: pending,
                    onclick: move |_| {
                        let (logical, run_id, note, partition_key, conf, mode, start, end, paused) = captured.clone();
                        conf_error.set(None);
                        date_error.set(None);
                        interval_error.set(None);
                        submit_error.set(None);
                        let parsed_conf = match parse_conf(&conf) {
                            Ok(value) => value,
                            Err(message) => {
                                conf_error.set(Some(
                                    labels
                                        .invalid_conf
                                        .replace("{{errorMessage}}", &message),
                                ));
                                return;
                            }
                        };
                        let logical = match parse_local(&logical, &timezone) {
                            Ok(value) => value,
                            Err(_) => {
                                date_error.set(Some(labels.invalid_date.clone()));
                                return;
                            }
                        };
                        let (data_start, data_end) = if mode == "manual" {
                            match (
                                parse_local(&start, &timezone),
                                parse_local(&end, &timezone),
                            ) {
                                (Ok(Some(start)), Ok(Some(end))) if start <= end => {
                                    (Some(start), Some(end))
                                }
                                (Ok(Some(_)), Ok(Some(_))) => {
                                    interval_error.set(Some(labels.invalid_interval.clone()));
                                    return;
                                }
                                _ => {
                                    interval_error.set(Some(labels.invalid_interval.clone()));
                                    return;
                                }
                            }
                        } else {
                            (None, None)
                        };
                        let request = detail_api::TriggerRequest {
                            dag_run_id: non_empty(run_id),
                            logical_date: logical,
                            data_interval_start: data_start,
                            data_interval_end: data_end,
                            conf: parsed_conf,
                            note: non_empty(note),
                            partition_key: non_empty(partition_key),
                            drain_dag: is_paused && paused == "drain",
                        };
                        trigger.mutate().call(Submit {
                            request,
                            unpause_first: is_paused && paused == "unpause",
                        });
                    },
                    {play_icon()}
                    "{submit_label}"
                }
                }
            }),
            div { class: "detail-trigger-form",
                if is_backfillable {
                    fieldset { class: "detail-field", "data-testid": "trigger-run-mode",
                        legend { class: "detail-field__label",
                            {shell.t("components", "triggerDag.triggerOptions")}
                        }
                        div { class: "detail-radio-row",
                            label { class: "detail-radio detail-radio--card",
                                input {
                                    r#type: "radio",
                                    name: "trigger-run-mode",
                                    value: "single",
                                    checked: single_mode,
                                    onchange: move |_| run_mode.set("single".into()),
                                }
                                span { class: "detail-radio__title",
                                    {shell.t("components", "triggerDag.selectLabel")}
                                }
                                span { class: "detail-radio__description",
                                    {shell.t("components", "triggerDag.selectDescription")}
                                }
                            }
                            label { class: "detail-radio detail-radio--card",
                                input {
                                    r#type: "radio",
                                    name: "trigger-run-mode",
                                    value: "backfill",
                                    checked: !single_mode,
                                    onchange: move |_| run_mode.set("backfill".into()),
                                }
                                span { class: "detail-radio__title",
                                    {shell.t("components", "backfill.selectLabel")}
                                }
                                span { class: "detail-radio__description",
                                    {shell.t("components", "backfill.selectDescription")}
                                }
                            }
                        }
                    }
                }
                if single_mode {
                    label { class: "detail-field",
                    span { class: "detail-field__label", "{labels.logical_date}" }
                    input {
                        r#type: "datetime-local",
                        class: "detail-input",
                        value: "{logical_date}",
                        oninput: move |event| logical_date.set(event.value()),
                    }
                    if let Some(helper) = date_helper {
                        span { class: "detail-field__helper", "{helper}" }
                    }
                    if outside_range {
                        span { class: "detail-field__warning", "{labels.no_task_will_run}" }
                    }
                    if let Some(error) = date_error() {
                        span { class: "detail-field__error", role: "alert", "{error}" }
                    }
                }
                if has_schedule {
                    fieldset { class: "detail-field",
                        legend { class: "detail-field__label", "{labels.data_interval}" }
                        div { class: "detail-radio-row",
                            label { class: "detail-radio",
                                input {
                                    r#type: "radio",
                                    name: "data-interval-mode",
                                    value: "auto",
                                    checked: interval_mode() == "auto",
                                    onchange: move |_| interval_mode.set("auto".into()),
                                }
                                span { "{labels.data_interval_auto}" }
                            }
                            label { class: "detail-radio",
                                input {
                                    r#type: "radio",
                                    name: "data-interval-mode",
                                    value: "manual",
                                    checked: interval_mode() == "manual",
                                    onchange: move |_| interval_mode.set("manual".into()),
                                }
                                span { "{labels.data_interval_manual}" }
                            }
                        }
                    }
                    if interval_mode() == "manual" {
                        div { class: "detail-field-row",
                            label { class: "detail-field",
                                span { class: "detail-field__label", "{labels.interval_start}" }
                                input {
                                    r#type: "datetime-local",
                                    class: "detail-input",
                                    value: "{interval_start}",
                                    oninput: move |event| interval_start.set(event.value()),
                                }
                            }
                            label { class: "detail-field",
                                span { class: "detail-field__label", "{labels.interval_end}" }
                                input {
                                    r#type: "datetime-local",
                                    class: "detail-input",
                                    value: "{interval_end}",
                                    oninput: move |event| interval_end.set(event.value()),
                                }
                            }
                        }
                        if let Some(error) = interval_error() {
                            p { class: "detail-field__error", role: "alert", "{error}" }
                        }
                    }
                }
                if is_paused {
                    fieldset { class: "detail-field", "data-testid": "paused-dag-options",
                        legend { class: "detail-field__label", "{labels.paused_title}" }
                        div { class: "detail-radio-row",
                            for (value, label, description) in [
                                ("unpause", labels.unpause.clone(), labels.unpause_description.clone()),
                                ("drain", labels.drain.clone(), labels.drain_description.clone()),
                                ("keepPaused", labels.keep_paused.clone(), labels.keep_paused_description.clone()),
                            ] {
                                label { class: "detail-radio detail-radio--card",
                                    input {
                                        r#type: "radio",
                                        name: "paused-action",
                                        value: "{value}",
                                        checked: paused_action() == value,
                                        onchange: move |_| paused_action.set(value.to_string()),
                                    }
                                    span { class: "detail-radio__title", "{label}" }
                                    span { class: "detail-radio__description", "{description}" }
                                }
                            }
                        }
                    }
                }
                div { class: "detail-field-row",
                    label { class: "detail-field",
                        span { class: "detail-field__label", "{labels.run_id}" }
                        input {
                            r#type: "text",
                            class: "detail-input",
                            value: "{run_id}",
                            oninput: move |event| run_id.set(event.value()),
                        }
                        span { class: "detail-field__helper", "{labels.run_id_help}" }
                    }
                    if is_partitioned {
                        label { class: "detail-field",
                            span { class: "detail-field__label", "{labels.partition_key}" }
                            input {
                                r#type: "text",
                                class: "detail-input",
                                value: "{partition_key}",
                                oninput: move |event| partition_key.set(event.value()),
                            }
                            span { class: "detail-field__helper", "{labels.partition_key_help}" }
                        }
                    }
                }
                label { class: "detail-field",
                    span { class: "detail-field__label", "{labels.note}" }
                    textarea {
                        class: "detail-input detail-input--area",
                        rows: "2",
                        placeholder: labels.note_placeholder.clone(),
                        value: "{note}",
                        oninput: move |event| note.set(event.value()),
                    }
                }
                label { class: "detail-field",
                    span { class: "detail-field__label", "{labels.conf}" }
                    textarea {
                        class: "detail-input detail-input--code",
                        rows: "8",
                        spellcheck: "false",
                        value: "{conf}",
                        oninput: move |event| conf.set(event.value()),
                    }
                    if let Some(error) = conf_error() {
                        span { class: "detail-field__error", role: "alert", "{error}" }
                    }
                }
                if let Some(error) = submit_error() {
                    p { class: "detail-field__error", role: "alert", "{error}" }
                }
                if let Some(error) = trigger.error() {
                    p { class: "detail-field__error", role: "alert", "{error.message}" }
                }
                } else {
                    crate::pages::dag::RunBackfillForm {
                        dag_id: dag_id.clone(),
                        dag_display_name: dag_display_name.clone(),
                        is_paused,
                        is_partitioned,
                        max_active_runs,
                        default_conf: default_conf.clone(),
                        timezone: timezone.clone(),
                        on_close,
                    }
                }
            }
        }
    }
}

/// Parses the JSON configuration; an empty textarea is `{}` like the reference's empty Param form.
pub fn parse_conf(text: &str) -> Result<Value, String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(json!({}));
    }
    let value: Value = serde_json::from_str(trimmed).map_err(|error| error.to_string())?;
    if value.is_object() {
        Ok(value)
    } else {
        Err("The configuration must be a JSON object".to_string())
    }
}

/// The local time is readable but does not exist in the zone (a spring-forward gap).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidLocalDate;

/// Converts a `datetime-local` value in the selected timezone to the API's UTC ISO-8601 string.
///
/// An empty value means "not provided". A malformed value, or a local time that does not exist in
/// the zone, is an error the form shows before calling the API.
pub fn parse_local(value: &str, timezone: &str) -> Result<Option<String>, InvalidLocalDate> {
    if value.trim().is_empty() {
        return Ok(None);
    }
    let naive = NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M")
        .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S"))
        .map_err(|_| InvalidLocalDate)?;
    let tz: Tz = timezone.parse().unwrap_or(chrono_tz::UTC);
    let local = match tz.from_local_datetime(&naive) {
        LocalResult::Single(local) => local,
        LocalResult::Ambiguous(first, _) => first,
        LocalResult::None => return Err(InvalidLocalDate),
    };
    Ok(Some(
        local
            .with_timezone(&Utc)
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    ))
}

/// `dayjs().format(DEFAULT_DATETIME_FORMAT)` in the selected timezone.
pub fn now_local(timezone: &str) -> String {
    let tz: Tz = timezone.parse().unwrap_or(chrono_tz::UTC);
    Utc::now()
        .with_timezone(&tz)
        .format("%Y-%m-%dT%H:%M")
        .to_string()
}

/// Whether a logical date falls outside the Dag's start/end window.
pub fn outside_dag_range(
    value: &str,
    timezone: &str,
    start: Option<&str>,
    end: Option<&str>,
) -> bool {
    let Ok(Some(value)) = parse_local(value, timezone) else {
        return false;
    };
    let Ok(local) = chrono::DateTime::parse_from_rfc3339(&value) else {
        return false;
    };
    let local = local.with_timezone(&Utc);
    let bounds = |bound: Option<&str>| {
        bound
            .and_then(|bound| chrono::DateTime::parse_from_rfc3339(bound).ok())
            .map(|bound| bound.with_timezone(&Utc))
    };
    bounds(start).is_some_and(|start| local < start) || bounds(end).is_some_and(|end| local > end)
}

fn non_empty(value: String) -> Option<String> {
    (!value.trim().is_empty()).then(|| value.trim().to_string())
}

fn play_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            polygon { points: "5 3 19 12 5 21 5 3" }
        }
    }
}

fn chevron_down() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "12",
            height: "12",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            path { d: "m6 9 6 6 6-6" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_local_date_is_sent_as_utc() {
        assert_eq!(
            parse_local("2026-01-15T12:00", "UTC").unwrap().as_deref(),
            Some("2026-01-15T12:00:00.000Z")
        );
        assert_eq!(
            parse_local("2026-01-15T12:00", "America/Sao_Paulo")
                .unwrap()
                .as_deref(),
            Some("2026-01-15T15:00:00.000Z")
        );
        assert_eq!(parse_local("", "UTC").unwrap(), None);
        assert!(parse_local("not-a-date", "UTC").is_err());
    }

    #[test]
    fn the_configuration_must_be_an_object() {
        assert_eq!(parse_conf("").unwrap(), json!({}));
        assert_eq!(parse_conf(r#"{"limit": 3}"#).unwrap(), json!({"limit": 3}));
        assert!(parse_conf("[1, 2]").is_err());
        assert!(parse_conf("{").is_err());
    }

    #[test]
    fn the_dag_window_is_checked_against_the_logical_date() {
        let start = Some("2026-01-01T00:00:00Z");
        let end = Some("2026-02-01T00:00:00Z");
        assert!(!outside_dag_range("2026-01-15T12:00", "UTC", start, end));
        assert!(outside_dag_range("2025-12-31T12:00", "UTC", start, end));
        assert!(outside_dag_range("2026-02-02T12:00", "UTC", start, end));
        assert!(!outside_dag_range("2026-02-02T12:00", "UTC", None, None));
    }

    #[test]
    fn the_start_end_helper_uses_the_translated_templates() {
        let labels = TriggerLabels {
            title: "Trigger Dag".into(),
            button: "Trigger".into(),
            logical_date: "Logical Date".into(),
            run_id: "Run ID".into(),
            run_id_help: String::new(),
            note: "Dag Run Note".into(),
            note_placeholder: String::new(),
            conf: "Conf".into(),
            data_interval: "Data Interval".into(),
            data_interval_auto: String::new(),
            data_interval_manual: String::new(),
            interval_start: String::new(),
            interval_end: String::new(),
            partition_key: String::new(),
            partition_key_help: String::new(),
            dag_start_end_both: "start {{startDate}}, end {{endDate}}".into(),
            dag_start_end_start: "start {{startDate}}".into(),
            dag_start_end_end: "end {{endDate}}".into(),
            no_task_will_run: String::new(),
            paused_title: String::new(),
            unpause: String::new(),
            unpause_description: String::new(),
            drain: String::new(),
            drain_description: String::new(),
            keep_paused: String::new(),
            keep_paused_description: String::new(),
            unfinished_runs: "{{count}} unfinished".into(),
            trigger_options: String::new(),
            trigger_again: String::new(),
            edit_config: String::new(),
            manual_run_denied: String::new(),
            cancel: String::new(),
            close: String::new(),
            invalid_conf: String::new(),
            invalid_date: String::new(),
            invalid_interval: String::new(),
        };
        assert_eq!(
            labels.dag_start_end(Some("a"), Some("b")).as_deref(),
            Some("start a, end b")
        );
        assert_eq!(
            labels.dag_start_end(Some("a"), None).as_deref(),
            Some("start a")
        );
        assert_eq!(labels.dag_start_end(None, None), None);
        assert_eq!(
            labels.unfinished_runs.replace("{{count}}", "2"),
            "2 unfinished"
        );
    }
}
