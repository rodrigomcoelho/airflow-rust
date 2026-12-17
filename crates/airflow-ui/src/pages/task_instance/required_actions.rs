//! RT-18: the task-instance Required Actions tab.
//!
//! Ports `pages/TaskInstance/HITLResponse.tsx` (Apache Airflow 3.4.0): the optional try selector
//! and the HITL response form. The form is the RT-31 `RequiredActionResponseForm` over FND-17; the
//! try read is `GET …/{map_index}/hitlDetails/tries/{try_number}`.
//!
//! `?try_number` selects an earlier attempt; without it the live attempt is shown, like the
//! reference. The URL's region coordinates narrow the try read.

use std::collections::BTreeMap;

use airflow_ui_api::dto::hitl::HitlDetail;
use airflow_ui_api::dto::runs::TaskInstanceResponse;
use airflow_ui_kit::{StateBadge, TaskState};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query, use_query_client};
use crate::data::server_fns::task_instance as server;
use crate::detail::query::{current_query, replace_url};
use crate::pages::required_actions::form::{RequiredActionResponseForm, preloaded_options};
use crate::shell::use_shell;

/// The tab.
#[component]
pub(crate) fn TaskInstanceRequiredActionsTab(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    path: String,
    task_instance: TaskInstanceResponse,
) -> Element {
    let shell = use_shell();
    let live_try = task_instance.try_number;
    let params = current_query();
    let mut selected_try = use_signal(|| {
        params
            .get_raw("try_number")
            .and_then(|value| value.parse::<i32>().ok())
            .unwrap_or(live_try)
    });
    let try_number = selected_try();

    let instance_map_index = i64::from(task_instance.map_index);
    let instance_region = super::instance_region(&task_instance);
    let tries_query = use_query(
        server::tries_key(&dag_id, &run_id, &task_id, instance_map_index, &instance_region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = instance_region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_tries(dag_id, run_id, task_id, instance_map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: live_try > 1,
            ..QueryOptions::default()
        },
    )?;
    let region = super::region_query(&params);
    let detail_query = use_query(
        server::hitl_try_key(
            &dag_id,
            &run_id,
            &task_id,
            map_index as i32,
            try_number,
            &region,
        ),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_hitl_try(
                        dag_id,
                        run_id,
                        task_id,
                        map_index as i32,
                        try_number,
                        region,
                    )
                    .await
                    .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let client = use_query_client();

    let mut tries: BTreeMap<i32, Option<String>> = BTreeMap::new();
    if let Some(collection) = tries_query.data.as_ref() {
        for attempt in &collection.task_instances {
            tries.insert(attempt.try_number, attempt.state.clone());
        }
    }
    tries.insert(live_try, task_instance.state.clone());

    let select_try = use_callback(move |next: i32| {
        selected_try.set(next);
        let mut params = current_query();
        if next == live_try {
            params.remove_raw("try_number");
        } else {
            params.set_raw("try_number", next.to_string());
        }
        replace_url(&path, &params);
    });

    let content = match detail_query.data.as_ref() {
        Some(detail) => {
            let mut live = task_instance.clone();
            live.state = detail.task_instance.state.clone();
            live.try_number = detail.task_instance.try_number;
            live.map_index = detail.task_instance.map_index;
            live.region_id = detail.task_instance.region_id.clone();
            live.region_index = detail.task_instance.region_index;
            let hitl = HitlDetail {
                options: detail.options.clone(),
                subject: detail.subject.clone(),
                body: detail.body.clone(),
                defaults: detail.defaults.clone(),
                multiple: detail.multiple,
                params: detail.params.clone(),
                assigned_users: detail.assigned_users.clone(),
                created_at: detail.created_at.clone(),
                responded_by_user: detail.responded_by_user.clone(),
                responded_at: detail.responded_at.clone(),
                chosen_options: detail.chosen_options.clone(),
                params_input: detail.params_input.clone(),
                response_received: detail.response_received,
                task_instance: live,
            };
            let preloaded = preloaded_options(&current_query(), &hitl.options);
            rsx! {
                RequiredActionResponseForm {
                    detail: hitl,
                    preloaded,
                    on_responded: move |_| {
                        client.invalidate(server::TASK_INSTANCE_HITL_TRY);
                        client.invalidate(server::TASK_INSTANCE_HITL);
                    },
                }
            }
        }
        None => rsx! {},
    };

    rsx! {
        div { class: "ti-required-action",
            if live_try > 1 {
                div { class: "ti-tries",
                    h3 { class: "ti-details__heading", {shell.t("components", "taskTries")} }
                    div { class: "ti-tries__buttons",
                        for (number, state) in tries {
                            button {
                                r#type: "button",
                                class: if number == try_number { "ti-try-button ti-try-button--active" } else { "ti-try-button" },
                                "data-testid": "log-attempt-select-button-{number}",
                                onclick: move |_| select_try.call(number),
                                "{number}"
                                StateBadge {
                                    state: state.as_deref().and_then(TaskState::from_api),
                                }
                            }
                        }
                    }
                }
            }
            {content}
        }
    }
}
