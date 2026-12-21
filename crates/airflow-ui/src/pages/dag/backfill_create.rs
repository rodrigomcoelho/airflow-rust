//! The "Run Backfill" form of the trigger modal (`components/DagActions/RunBackfillForm.tsx`).
//!
//! RT-09 owns the backfill mode of the trigger dialog: the single/backfill switch lives in
//! `detail::trigger`, and this module renders the form it swaps in. The fields mirror 3.4.0: the
//! date (or partition) range, the reprocess behavior, max active runs, run backwards, run on the
//! latest version, the paused-Dag choice, the configuration override and the dry-run summary.
//!
//! Writes go through `/ui/api/backfills*` (`airflow-api-core` in process). The native create
//! answers the common body; a request outside it reports the BFF's 501 instead of silently
//! falling back to Python, which the BFF never does (ADR-118).

use dioxus::prelude::*;
use serde_json::{Map, Value};

use airflow_ui_api::dto::backfills::{BackfillPostBody, DryRunBackfillCollection};
use airflow_ui_kit::{Button, ButtonVariant, ErrorAlert};

use crate::data::QueryKey as CacheKey;
use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, QueryOptions, use_mutation, use_query};
use crate::data::server_fns as server;
use crate::detail::trigger::parse_local;
use crate::shell::use_shell;

use super::backfills::BACKFILL_LIST;

const BACKFILL_FORM_CSS: &str = include_str!("backfill_form.css");

/// The form the trigger dialog shows in backfill mode.
#[component]
pub(crate) fn RunBackfillForm(
    dag_id: String,
    dag_display_name: String,
    #[props(default)] is_paused: bool,
    #[props(default)] is_partitioned: bool,
    #[props(default)] max_active_runs: Option<i32>,
    default_conf: Map<String, Value>,
    timezone: String,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let mut from_date = use_signal(String::new);
    let mut to_date = use_signal(String::new);
    let mut behavior = use_signal(|| "none".to_string());
    let mut max_runs = use_signal(|| "1".to_string());
    let mut backwards = use_signal(|| false);
    let mut latest_version = use_signal(|| true);
    let mut paused_action = use_signal(|| "unpause".to_string());
    let mut override_params = use_signal(|| false);
    let mut conf = use_signal(|| {
        serde_json::to_string_pretty(&Value::Object(default_conf.clone()))
            .unwrap_or_else(|_| "{}".to_string())
    });
    let mut date_error = use_signal(|| None::<String>);
    let mut conf_error = use_signal(|| None::<String>);
    let mut submit_error = use_signal(|| None::<String>);

    let start = parse_local(&from_date(), &timezone).ok().flatten();
    let end = parse_local(&to_date(), &timezone).ok().flatten();
    let order_ok = match (&start, &end) {
        (Some(start), Some(end)) => start <= end,
        _ => true,
    };
    let max = max_runs().trim().parse::<i32>().unwrap_or(0);
    let valid = start.is_some() && end.is_some() && order_ok && max >= 1;

    let body = BackfillPostBody {
        dag_id: dag_id.clone(),
        from_date: start.clone().unwrap_or_default(),
        to_date: end.clone().unwrap_or_default(),
        run_backwards: backwards(),
        dag_run_conf: None,
        reprocess_behavior: behavior(),
        max_active_runs: max.max(1),
        run_on_latest_version: Some(latest_version()),
        drain_dag: is_paused && paused_action() == "drain",
    };
    let dry_run = use_query(
        CacheKey::new("BackfillServiceCreateBackfillDryRun")
            .param("body", serde_json::to_string(&body).unwrap_or_default()),
        {
            let body = body.clone();
            move || {
                let body = body.clone();
                async move {
                    server::dry_run_backfill(body)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: valid,
            ..QueryOptions::default()
        },
    )?;
    let dry_run_data: Option<DryRunBackfillCollection> =
        dry_run.data.clone().filter(|_| !dry_run.is_loading());
    let dry_run_error = dry_run.error.clone();

    let dag_id_for_call = dag_id.clone();
    let create = use_mutation(
        move |body: BackfillPostBody| {
            let dag_id = dag_id_for_call.clone();
            let unpause = is_paused && paused_action() == "unpause";
            async move {
                // `useTogglePause`: the reference unpauses a paused Dag before creating the
                // backfill when the user picked "Unpause".
                if unpause {
                    crate::data::detail::patch_dag(
                        dag_id,
                        serde_json::json!({ "is_paused": false }),
                    )
                    .await
                    .map_err(QueryError::from_server_fn)?;
                }
                server::create_backfill(body)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![
                BACKFILL_LIST,
                "DagServiceGetDagDetails",
                "DagServiceGetDagsUi",
                crate::data::operations::DAG_RUN_STATE_COUNTS,
                crate::data::operations::DAG_RECENT_TASK_STATE_COUNTS,
            ],
            on_success: Some(EventHandler::new(
                move |_backfill: airflow_ui_api::dto::backfills::BackfillResponse| {
                    on_close.call(());
                },
            )),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                submit_error.set(Some(error.message));
            })),
        },
    );
    let pending = create.is_pending();

    let inline_message = dry_run_data.as_ref().map(|data| {
        let total = data.total_entries.max(0);
        if total == 0 {
            return shell.t("components", "backfill.affectedNone");
        }
        let key = if is_partitioned {
            "backfill.partitionsAffected"
        } else {
            "backfill.affected"
        };
        shell.t_args(
            "components",
            key,
            &airflow_ui_i18n::TranslateArgs::new().count(total as f64),
        )
    });

    let title = shell.t("components", "backfill.dateRange");
    let range_title = if is_partitioned {
        shell.t("components", "backfill.partitionRange")
    } else {
        title
    };
    let hint = shell.t("components", "backfill.schedulerPriorityHint");
    let submit_label = shell.t("components", "backfill.run");
    let cancel_label = shell.t("common", "modal.cancel");
    let from_label = shell.t("common", "table.from");
    let to_label = shell.t("common", "table.to");

    rsx! {
        style { dangerous_inner_html: BACKFILL_FORM_CSS }
        div { class: "backfill-form", "data-testid": "run-backfill-form",
            div { class: "backfill-form__hint", role: "status", "{hint}" }
            div { class: "backfill-form__section",
                h3 { class: "backfill-form__section-title", "{range_title}" }
                div { class: "backfill-form__row",
                    label { class: "detail-field",
                        span { class: "detail-field__label", "{from_label}" }
                        input {
                            r#type: "datetime-local",
                            class: "detail-input",
                            value: "{from_date}",
                            oninput: move |event| from_date.set(event.value()),
                        }
                    }
                    label { class: "detail-field",
                        span { class: "detail-field__label", "{to_label}" }
                        input {
                            r#type: "datetime-local",
                            class: "detail-input",
                            value: "{to_date}",
                            oninput: move |event| to_date.set(event.value()),
                        }
                    }
                }
                if !order_ok {
                    p { class: "detail-field__error", role: "alert",
                        {shell.t("components", "backfill.errorStartDateBeforeEndDate")}
                    }
                }
                if let Some(error) = date_error() {
                    p { class: "detail-field__error", role: "alert", "{error}" }
                }
                if let Some(message) = inline_message {
                    p { class: "backfill-form__summary", "{message}" }
                }
            }
            fieldset { class: "backfill-form__section",
                legend { class: "backfill-form__section-title",
                    {shell.t("components", "backfill.reprocessBehavior")}
                }
                div { class: "detail-radio-row",
                    for (value, label) in [
                        ("none", shell.t("components", "backfill.missingRuns")),
                        ("failed", shell.t("components", "backfill.missingAndErroredRuns")),
                        ("completed", shell.t("components", "backfill.allRuns")),
                    ] {
                        label { class: "detail-radio detail-radio--card",
                            input {
                                r#type: "radio",
                                name: "backfill-reprocess",
                                value: "{value}",
                                checked: behavior() == value,
                                onchange: move |_| behavior.set(value.to_string()),
                            }
                            span { class: "detail-radio__title", "{label}" }
                        }
                    }
                }
            }
            div { class: "backfill-form__row backfill-form__row--inline",
                label { class: "detail-field",
                    span { class: "detail-field__label",
                        {shell.t("components", "backfill.maxRuns")}
                    }
                    input {
                        r#type: "number",
                        min: "1",
                        max: max_active_runs.map(|value| value.to_string()),
                        class: "detail-input backfill-form__number",
                        value: "{max_runs}",
                        oninput: move |event| max_runs.set(event.value()),
                    }
                }
                label { class: "backfill-form__check",
                    input {
                        r#type: "checkbox",
                        checked: backwards(),
                        onchange: move |event| backwards.set(event.checked()),
                    }
                    span { {shell.t("components", "backfill.backwards")} }
                }
                label { class: "backfill-form__check",
                    input {
                        r#type: "checkbox",
                        checked: latest_version(),
                        onchange: move |event| latest_version.set(event.checked()),
                    }
                    span { {shell.t("dags", "runAndTaskActions.options.runOnLatestVersion")} }
                }
            }
            if is_paused {
                fieldset { class: "backfill-form__section", "data-testid": "paused-dag-options",
                    legend { class: "backfill-form__section-title",
                        {shell.t("components", "pausedDag.title")}
                    }
                    div { class: "detail-radio-row",
                        for (value, label) in [
                            ("unpause", shell.t("components", "pausedDag.unpause")),
                            ("drain", shell.t("components", "pausedDag.drain")),
                            ("keepPaused", shell.t("components", "pausedDag.keepPaused")),
                        ] {
                            label { class: "detail-radio detail-radio--card",
                                input {
                                    r#type: "radio",
                                    name: "backfill-paused-action",
                                    value: "{value}",
                                    checked: paused_action() == value,
                                    onchange: move |_| paused_action.set(value.to_string()),
                                }
                                span { class: "detail-radio__title", "{label}" }
                            }
                        }
                    }
                }
            }
            label { class: "backfill-form__check",
                input {
                    r#type: "checkbox",
                    checked: override_params(),
                    onchange: move |event| override_params.set(event.checked()),
                }
                span { {shell.t("components", "backfill.overrideExistingParams")} }
            }
            if override_params() {
                label { class: "detail-field",
                    textarea {
                        class: "detail-input backfill-form__conf",
                        rows: "6",
                        value: "{conf}",
                        oninput: move |event| conf.set(event.value()),
                    }
                }
            }
            if let Some(error) = dry_run_error.clone() {
                ErrorAlert {
                    error: airflow_ui_kit::ApiError {
                        status: error.status.unwrap_or(0),
                        message: error.message,
                        detail: None,
                    }
                }
            }
            if let Some(error) = submit_error() {
                p { class: "detail-field__error", role: "alert", "{error}" }
            }
            if let Some(error) = conf_error() {
                p { class: "detail-field__error", role: "alert", "{error}" }
            }
            div { class: "backfill-form__footer",
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| on_close.call(()),
                    "{cancel_label}"
                }
                Button {
                    "data-testid": "run-backfill-submit",
                    disabled: pending || !valid,
                    onclick: move |_| {
                        submit_error.set(None);
                        date_error.set(None);
                        conf_error.set(None);
                        let (Some(from), Some(to)) = (start.clone(), end.clone()) else {
                            date_error.set(Some(
                                shell.t("components", "backfill.validation.datesRequired"),
                            ));
                            return;
                        };
                        if !order_ok {
                            date_error.set(Some(
                                shell.t("components", "backfill.validation.startBeforeEnd"),
                            ));
                            return;
                        }
                        let params = if override_params() {
                            match serde_json::from_str::<Value>(&conf()) {
                                Ok(Value::Object(map)) => Some(Value::Object(map)),
                                Ok(Value::Null) => None,
                                Ok(_) => {
                                    conf_error.set(Some(
                                        shell.t("components", "configForm.invalidJson")
                                            .replace("{{errorMessage}}", "not an object"),
                                    ));
                                    return;
                                }
                                Err(error) => {
                                    conf_error.set(Some(
                                        shell
                                            .t("components", "configForm.invalidJson")
                                            .replace("{{errorMessage}}", &error.to_string()),
                                    ));
                                    return;
                                }
                            }
                        } else {
                            None
                        };
                        create.mutate().call(BackfillPostBody {
                            dag_id: dag_id.clone(),
                            from_date: from,
                            to_date: to,
                            run_backwards: backwards(),
                            dag_run_conf: params,
                            reprocess_behavior: behavior(),
                            max_active_runs: max,
                            run_on_latest_version: Some(latest_version()),
                            drain_dag: is_paused && paused_action() == "drain",
                        });
                    },
                    "{submit_label}"
                }
            }
        }
    }
}
