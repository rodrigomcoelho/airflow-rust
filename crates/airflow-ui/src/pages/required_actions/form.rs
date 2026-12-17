//! The HITL response form and its drawer content (RT-31).
//!
//! Ports `pages/HITLTaskInstances/HITLResponseForm.tsx` and the `getHITLParamsDict` /
//! `getHITLFormData` / `getPreloadHITLFormData` helpers of `utils/hitl.ts`. The controls are the
//! kit's `FlexibleForm` over the same AIP-68 schema the connections form uses (FND-17).
//!
//! Success and refusal go through the shell toaster, like `useUpdateHITLDetail`; 403 refusals
//! stay with the shell's generic forbidden toast.

use airflow_ui_api::QueryParams;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_api::dto::hitl::{HitlDetail, HitlResponse, HitlResponseRequest};
use airflow_ui_kit::forms::{
    FieldInput, FlexibleForm, FormLabels, FormState, ParamSchema, ParamSpec, ParamsSpec, SchemaType,
};
use airflow_ui_kit::{Button, ButtonVariant, Palette, Time, ToastKind};
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation, use_query_client};
use crate::data::operations::HITL_DETAIL_LIST;
use crate::data::server_fns;
use crate::shell::{ShellContext, use_shell, use_toaster};

const PRELOAD_KEY: &str = "_options";

/// `getPreloadHITLFormData` (`utils/hitl.ts:45-74`): the `_options` URL entry, decoded, parsed and
/// filtered to the options this task actually offers.
pub(crate) fn preloaded_options(params: &QueryParams, options: &[String]) -> Vec<String> {
    let Some(raw) = params.get_raw(PRELOAD_KEY) else {
        return Vec::new();
    };
    let decoded = percent_encoding::percent_decode_str(raw).decode_utf8_lossy();
    let parsed: Option<Vec<String>> = serde_json::from_str(&decoded).ok();
    parsed
        .unwrap_or_default()
        .into_iter()
        .filter(|option| options.contains(option))
        .collect()
}

/// `getHITLParamsDict` (`utils/hitl.ts:76-177`): the option field when the task needs a select,
/// then one field per stored parameter.
fn params_spec(
    translate: impl Fn(&str, &str) -> String,
    detail: &HitlDetail,
    preloaded: &[String],
) -> ParamsSpec {
    let mut params = ParamsSpec::new();
    let is_approval = is_approval(detail);
    let should_render_option_dropdown = !preloaded.is_empty() && !is_approval;
    if should_render_option_dropdown || detail.options.len() > 4 || detail.multiple {
        let description = translate("hitl", "response.optionsDescription");
        let mut schema = ParamSchema {
            description_md: Some(description.clone()),
            title: Some(translate("hitl", "response.optionsLabel")),
            r#type: Some(if detail.multiple {
                SchemaType::Many(vec!["array".to_string()])
            } else {
                SchemaType::One("string".to_string())
            }),
            ..ParamSchema::default()
        };
        schema.r#enum = Some(
            detail
                .options
                .iter()
                .cloned()
                .map(Value::String)
                .collect(),
        );
        if detail.multiple {
            schema.items = Some(serde_json::json!({ "type": "string" }));
        }
        let value = chosen_options_value(detail).unwrap_or_else(|| {
            if detail.multiple {
                Value::Array(preloaded.iter().cloned().map(Value::String).collect())
            } else {
                preloaded
                    .first()
                    .cloned()
                    .map(Value::String)
                    .unwrap_or(Value::Null)
            }
        });
        params.insert(
            "chosen_options",
            ParamSpec {
                description: Some(description),
                schema,
                value,
            },
        );
    }

    let Value::Object(stored) = &detail.params else {
        return params;
    };
    for (key, raw) in stored {
        // A serialized param is `{value, description, schema}`; a bare value is stored as is.
        let wrapped = raw
            .as_object()
            .is_some_and(|object| object.contains_key("value"));
        let stored_value = if wrapped { raw.get("value") } else { Some(raw) };
        let final_value = detail
            .params_input
            .get(key)
            .filter(|value| !value.is_null())
            .or(stored_value)
            .cloned()
            .unwrap_or(Value::Null);
        let mut schema: ParamSchema = raw
            .get("schema")
            .filter(|schema| schema.is_object())
            .and_then(|schema| serde_json::from_value(schema.clone()).ok())
            .unwrap_or_default();
        if schema.title.is_none() {
            schema.title = Some(key.clone());
        }
        if schema.r#type.is_none() {
            schema.r#type = Some(SchemaType::One(type_name(&final_value).to_string()));
        }
        let description = raw
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default();
        params.insert(
            key.clone(),
            ParamSpec {
                description: Some(description.to_string()),
                schema,
                value: final_value,
            },
        );
    }
    params
}

/// The type `getHITLParamsDict` infers from the value (`utils/hitl.ts:140-148`).
fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Number(_) => "number",
        Value::Object(_) => "object",
        _ => "string",
    }
}

/// `getChosenOptionsValue` (`utils/hitl.ts:38-43`): the answer when received, else the defaults.
fn chosen_options_value(detail: &HitlDetail) -> Option<Value> {
    let source = if detail.response_received {
        detail.chosen_options.as_ref()
    } else {
        detail.defaults.as_ref()
    };
    let source = source?;
    if detail.multiple {
        Some(Value::Array(
            source.iter().cloned().map(Value::String).collect(),
        ))
    } else {
        source.first().cloned().map(Value::String)
    }
}

/// `getHITLFormData` (`utils/hitl.ts:179-207`).
pub(super) fn form_data(form: &FormState, option: Option<&str>) -> (Vec<String>, Value) {
    let chosen = match option {
        Some(option) => vec![option.to_string()],
        None => match form.get("chosen_options").map(|field| &field.value) {
            Some(Value::String(value)) if !value.is_empty() => vec![value.clone()],
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        },
    };
    let params_input = form
        .fields()
        .iter()
        .filter(|field| field.name != "chosen_options")
        .map(|field| (field.name.clone(), field.value.clone()))
        .collect::<serde_json::Map<_, _>>();
    (chosen, Value::Object(params_input))
}

/// The option buttons are used when every choice fits and there is nothing to preload
/// (`HITLResponseForm.tsx:72-78`).
fn should_render_option_button(detail: &HitlDetail, preloaded: &[String]) -> bool {
    detail.options.len() <= 4 && !detail.multiple && preloaded.is_empty()
}

/// `isApprovalTask` (`HITLResponseForm.tsx:72-75`).
fn is_approval(detail: &HitlDetail) -> bool {
    detail.options.len() == 2
        && detail.options.iter().any(|option| option == "Approve")
        && detail.options.iter().any(|option| option == "Reject")
}

/// `isHighlightOption` (`HITLResponseForm.tsx:44-60`): the selected option, the defaults, or no
/// default at all.
fn is_highlight_option(option: &str, detail: &HitlDetail, preloaded: &[String]) -> bool {
    let defaults = if preloaded.is_empty() {
        detail.defaults.as_deref()
    } else {
        Some(preloaded)
    };
    let selected = detail
        .chosen_options
        .as_ref()
        .map(|chosen| chosen.iter().any(|chosen| chosen == option) && detail.response_received);
    let default = defaults
        .map(|defaults| defaults.iter().any(|default| default == option) && !detail.response_received);
    selected.or(default).unwrap_or(detail.defaults.is_none())
}

fn form_labels(shell: &ShellContext) -> FormLabels {
    FormLabels {
        show_password: shell.t("components", "passwordToggle.show"),
        hide_password: shell.t("components", "passwordToggle.hide"),
        ..FormLabels::default()
    }
}

/// The HITL response form: the flexible-form params plus the option buttons or the send action.
#[component]
pub(crate) fn RequiredActionResponseForm(
    detail: HitlDetail,
    preloaded: Vec<String>,
    on_responded: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let client = use_query_client();
    let labels = form_labels(&shell);
    let params = params_spec(|namespace, key| shell.t(namespace, key), &detail, &preloaded);
    let mut form = use_signal(|| FormState::from_params_with_labels(&params, labels.clone()));
    let pending = is_pending(detail.task_instance.state.as_deref());
    let disabled = !pending || detail.response_received;
    let is_approval = is_approval(&detail);
    let option_buttons = should_render_option_button(&detail, &preloaded) || is_approval;

    let ti = detail.task_instance.clone();
    let created_at = detail.created_at.clone();
    let success_title = shell.t_args(
        "hitl",
        "response.success",
        &TranslateArgs::new().var("taskId", ti.task_id.as_str()),
    );
    let error_title = shell.t("hitl", "response.error");
    let respond = use_mutation(
        move |request: HitlResponseRequest| async move {
            server_fns::respond_required_action(request)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![
                HITL_DETAIL_LIST,
                server_fns::task_instance::TASK_INSTANCE_HITL_TRY,
            ],
            on_success: Some(EventHandler::new(move |_: HitlResponse| {
                toaster.push(ToastKind::Success, success_title.clone(), "");
                on_responded.call(());
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                if error.status != Some(403) {
                    toaster.push(ToastKind::Error, error_title.clone(), error.message);
                }
                client.invalidate(HITL_DETAIL_LIST);
                client.invalidate(server_fns::task_instance::TASK_INSTANCE_HITL_TRY);
            })),
        },
    );
    let submit = Callback::new(move |option: Option<String>| {
        if !form.peek().is_valid() {
            return;
        }
        let (chosen_options, params_input) = form_data(&form.peek(), option.as_deref());
        respond.mutate().call(HitlResponseRequest {
            dag_id: ti.dag_id.clone(),
            dag_run_id: ti.dag_run_id.clone(),
            task_id: ti.task_id.clone(),
            map_index: ti.map_index,
            region_id: ti.region_id.clone(),
            region_index: ti.region_index,
            chosen_options,
            params_input,
            request_created_at: created_at.clone(),
        });
    });

    let submitting = respond.is_pending();
    let valid = form().is_valid();
    let timezone = shell.timezone();
    let received = detail.response_received;
    let name = detail
        .responded_by_user
        .as_ref()
        .map(|user| user.name.clone());
    let respond_label = shell.t("hitl", "response.respond");
    let from = shell.t("common", "table.from").to_lowercase();

    rsx! {
        div { class: "required-actions-response",
            if received {
                p { class: "required-actions-received",
                    "{shell.t(\"hitl\", \"response.received\")}"
                    Time { datetime: detail.responded_at.clone(), timezone: timezone.clone() }
                    if let Some(name) = name {
                        " {from} {name}"
                    }
                }
            }
            div { class: "required-actions-form",
                if form().fields().is_empty() {
                    // FlexibleForm.tsx renders the HITL-only section as `FlatSection`: the subject
                    // heading and the markdown body. The body is a `p` upstream (ReactMarkdown);
                    // the kit renders it as plain text, so reproduce the section here.
                    div { class: "airflow-form-section", "data-section": detail.subject.clone(),
                        h2 { class: "airflow-form-section-title", "{detail.subject}" }
                        if let Some(body) = detail.body.clone() {
                            div { class: "airflow-form-description", p { "{body}" } }
                        }
                    }
                } else {
                    FlexibleForm {
                        fields: form().fields().to_vec(),
                        default_section: detail.subject.clone(),
                        disabled,
                        description: detail.body.clone(),
                        is_hitl: true,
                        labels: labels.clone(),
                        on_input: move |(name, input): (String, FieldInput)| {
                            form.write().apply(&name, input);
                        },
                    }
                }
            }
            footer { class: "required-actions-response-footer",
                div { class: "required-actions-spacer" }
                if option_buttons {
                    for option in detail.options.clone() {
                        Button {
                            key: "{option}",
                            palette: if is_highlight_option(&option, &detail, &preloaded) { Palette::Brand } else { Palette::Gray },
                            variant: if is_highlight_option(&option, &detail, &preloaded) { ButtonVariant::Solid } else { ButtonVariant::Subtle },
                            disabled: disabled || submitting || !valid,
                            "data-testid": format!("hitl-option-{option}"),
                            onclick: {
                                let option = option.clone();
                                move |_| submit.call(Some(option.clone()))
                            },
                            "{option}"
                        }
                    }
                } else if !received {
                    Button {
                        disabled: disabled || submitting || !valid,
                        "data-testid": "hitl-respond",
                        onclick: move |_| submit.call(None),
                        {send_icon()}
                        "{respond_label}"
                    }
                }
            }
        }
    }
}

fn is_pending(state: Option<&str>) -> bool {
    matches!(state, Some("deferred" | "awaiting_input"))
}

/// `FiSend` (react-icons 5.7.0, `fi`).
fn send_icon() -> Element {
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
            line { x1: "22", y1: "2", x2: "11", y2: "13" }
            polygon { points: "22 2 15 22 11 13 2 9 22 2" }
        }
    }
}

#[cfg(test)]
mod tests {
    use airflow_ui_api::dto::hitl::HitlUser;
    use airflow_ui_api::dto::runs::TaskInstanceResponse;
    use serde_json::json;

    use super::*;

    fn task_instance(state: &str) -> TaskInstanceResponse {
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
            state: Some(state.into()),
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

    fn detail(params: Value, params_input: Value) -> HitlDetail {
        HitlDetail {
            options: vec!["Approve".into(), "Reject".into()],
            subject: "Approve?".into(),
            body: Some("body".into()),
            defaults: None,
            multiple: false,
            params,
            assigned_users: vec![HitlUser {
                id: "1".into(),
                name: "airflow".into(),
            }],
            created_at: Some("2026-01-15T11:56:20Z".into()),
            responded_by_user: None,
            responded_at: None,
            chosen_options: None,
            params_input,
            response_received: false,
            task_instance: task_instance("awaiting_input"),
        }
    }

    #[test]
    fn an_approval_task_gets_buttons_and_no_option_field() {
        let translate = |_: &str, key: &str| key.to_string();
        let params = params_spec(translate, &detail(json!({}), json!({})), &[]);
        assert!(params.get("chosen_options").is_none());
        assert!(is_approval(&detail(json!({}), json!({}))));
    }

    #[test]
    fn a_choice_task_gets_a_single_select_of_its_options() {
        let translate = |_: &str, key: &str| key.to_string();
        let mut choice = detail(json!({}), json!({}));
        choice.options = vec![
            "A".into(),
            "B".into(),
            "C".into(),
            "D".into(),
            "E".into(),
        ];
        let params = params_spec(translate, &choice, &[]);
        let field = params.get("chosen_options").expect("option field");
        assert_eq!(
            field.schema.title.as_deref(),
            Some("response.optionsLabel")
        );
        assert_eq!(field.schema.r#enum.as_ref().map(Vec::len), Some(5));
        assert_eq!(
            field.schema.r#type,
            Some(airflow_ui_kit::forms::SchemaType::One("string".into()))
        );
    }

    #[test]
    fn preloaded_options_keep_only_the_offered_ones() {
        let params = QueryParams::parse("_options=%255B%2522Approve%2522%252C%2522No%2522%255D");
        assert_eq!(
            preloaded_options(&params, &["Approve".into(), "Reject".into()]),
            vec!["Approve".to_string()]
        );
        assert!(preloaded_options(&QueryParams::default(), &[]).is_empty());
    }

    #[test]
    fn the_form_data_separates_options_from_parameters() {
        let mut multiple = detail(
            json!({"note": {"value": "x", "description": "why", "schema": {}}}),
            json!({}),
        );
        multiple.options = vec!["A".into(), "B".into()];
        multiple.multiple = true;
        let mut form = FormState::from_params(&params_spec(
            |_, key| key.to_string(),
            &multiple,
            &[],
        ));
        form.set_value("chosen_options", json!(["B"]));
        form.set_value("note", json!("written"));
        let (chosen, params_input) = form_data(&form, None);
        assert_eq!(chosen, ["B"]);
        assert_eq!(params_input, json!({"note": "written"}));
        let (chosen, _) = form_data(&form, Some("Approve"));
        assert_eq!(chosen, ["Approve"]);
    }

    #[test]
    fn the_highlight_follows_the_answer_then_the_defaults() {
        let mut answered = detail(json!({}), json!({}));
        answered.response_received = true;
        answered.chosen_options = Some(vec!["Reject".into()]);
        assert!(!is_highlight_option("Approve", &answered, &[]));
        assert!(is_highlight_option("Reject", &answered, &[]));

        let mut defaulted = detail(json!({}), json!({}));
        defaulted.defaults = Some(vec!["Approve".into()]);
        assert!(is_highlight_option("Approve", &defaulted, &[]));
        assert!(!is_highlight_option("Reject", &defaulted, &[]));

        let no_default = detail(json!({}), json!({}));
        assert!(is_highlight_option("Approve", &no_default, &[]));
    }
}
