//! `/ui/api/events`: the audit-log list for the `/events` page (RT-29).
//!
//! The reference page calls `GET /api/v2/eventLogs` (`core_api/routes/public/event_logs.py`), which
//! `airflow-ops` already serves natively. This module maps that domain result to the UI DTO and
//! translates its query errors, so the Dioxus server function and the REST route answer from the
//! same SQL (ADR-118).

use airflow_ops::QueryError;
use airflow_ui_api::dto::browse::{EventLogCollection, EventLogResponse};

use crate::error::ApiError;

/// `GET /api/v2/eventLogs` with the page's filters, ordering and pagination.
///
/// `scope` narrows the rows and the total to what the caller may read.
pub async fn event_logs(
    query: &str,
    scope: airflow_ops::ReadScope<'_>,
) -> Result<EventLogCollection, ApiError> {
    let params = airflow_ops::parse_event_log_params(query).map_err(query_error)?;
    let logs = airflow_ops::event_logs(&params, scope)
        .await
        .map_err(ApiError::Internal)?;
    Ok(EventLogCollection {
        event_logs: logs.event_logs.into_iter().map(event_log).collect(),
        total_entries: logs.total_entries,
        total_entries_limit: logs.total_entries_limit,
        next_cursor: logs.next_cursor,
        previous_cursor: logs.previous_cursor,
    })
}

/// The domain row in the UI DTO's wire shape.
pub fn event_log(row: airflow_ops::EventLog) -> EventLogResponse {
    EventLogResponse {
        event_log_id: row.id,
        when: row.dttm,
        task_instance_id: row.task_instance_id,
        dag_id: row.dag_id,
        task_id: row.task_id,
        run_id: row.run_id,
        map_index: row.map_index,
        try_number: row.try_number,
        event: row.event,
        logical_date: row.logical_date,
        owner: row.owner,
        owner_display_name: row.owner_display_name,
        extra: row.extra,
        dag_display_name: row.dag_display_name,
        task_display_name: row.task_display_name,
        team_name: row.team_name,
    }
}

/// The FastAPI error the REST route would answer for the same query string.
fn query_error(error: QueryError) -> ApiError {
    match error {
        QueryError::Disallowed(name) => ApiError::BadRequest(format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        )),
        QueryError::TooMany(values) => {
            let provided = values
                .iter()
                .map(|value| format!("\"{value}\""))
                .collect::<Vec<_>>()
                .join(", ");
            ApiError::BadRequest(format!(
                "Ordering with more than 10 parameters is not allowed. Provided: [{provided}]"
            ))
        }
        QueryError::BadRequest(message) => ApiError::BadRequest(message),
        QueryError::Missing(field) => ApiError::Response {
            status: 422,
            message: format!("Field required: {field}"),
        },
        QueryError::Invalid {
            field,
            input,
            message,
            kind,
            ..
        } => ApiError::Invalid {
            field: field.to_string(),
            input,
            message,
            kind,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ui_dto_round_trips_the_domain_bytes() {
        let domain = airflow_ops::EventLogCollection {
            event_logs: vec![airflow_ops::EventLog {
                id: 7,
                dttm: "2026-01-15T12:00:00Z".into(),
                task_instance_id: None,
                dag_id: Some("canary".into()),
                task_id: None,
                run_id: None,
                map_index: Some(-1),
                try_number: Some(1),
                event: "dagrun_created".into(),
                logical_date: Some("2026-01-15T11:00:00Z".into()),
                owner: Some("airflow".into()),
                owner_display_name: Some("Airflow".into()),
                extra: Some(r#"{"state":"success"}"#.into()),
                dag_display_name: Some("canary".into()),
                task_display_name: None,
                team_name: None,
            }],
            total_entries: 1,
            total_entries_limit: Some(50_000),
            next_cursor: Some("next".into()),
            previous_cursor: Some("~prev".into()),
        };
        let bytes = domain.to_json();
        assert_eq!(
            bytes,
            r#"{"event_logs":[{"event_log_id":7,"when":"2026-01-15T12:00:00Z","task_instance_id":null,"dag_id":"canary","task_id":null,"run_id":null,"map_index":-1,"try_number":1,"event":"dagrun_created","logical_date":"2026-01-15T11:00:00Z","owner":"airflow","owner_display_name":"Airflow","extra":"{\"state\":\"success\"}","dag_display_name":"canary","task_display_name":null,"team_name":null}],"total_entries":1,"total_entries_limit":50000,"next_cursor":"next","previous_cursor":"~prev"}"#
        );
        let ui: EventLogCollection = serde_json::from_str(&bytes).unwrap();
        assert_eq!(ui.next_cursor.as_deref(), Some("next"));
        assert_eq!(ui.previous_cursor.as_deref(), Some("~prev"));
        assert_eq!(ui.total_entries_limit, Some(50_000));
        assert_eq!(serde_json::to_string(&ui).unwrap(), bytes);
    }

    #[test]
    fn query_errors_keep_the_rest_status() {
        assert_eq!(
            query_error(QueryError::Disallowed("nope".into())).status(),
            400
        );
        assert_eq!(
            query_error(QueryError::BadRequest("x".into())).status(),
            400
        );
        assert_eq!(query_error(QueryError::Missing("limit")).status(), 422);
        assert_eq!(
            query_error(QueryError::Invalid {
                field: "limit",
                input: "-1".into(),
                message: "Input should be greater than or equal to 0".into(),
                kind: "greater_than_equal",
                ctx: None,
            })
            .status(),
            422
        );
    }
}
