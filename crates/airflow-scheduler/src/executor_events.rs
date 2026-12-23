//! Executor events from the Celery result backend: the native port of
//! `SchedulerJobRunner.process_executor_events` (`scheduler_job_runner.py:1471-1860`).
//!
//! The executor's event buffer is not kept in memory here: the Celery task id is the task
//! instance's `external_executor_id` (written atomically with the queued state), so a terminal
//! `celery_taskmeta` row is matched to its live attempt in one batch query. That also makes the
//! poll survive a scheduler restart without adoption of an in-memory workload list.
//!
//! Only `queued`, `running` and `restarting` are polled, never `scheduled`: a rescheduled sensor
//! or a deferred task keeps its old external id (and its old SUCCESS row) until `queue_scheduled`
//! writes the new one, so a `scheduled` row would fail tasks that are simply waiting.

use std::collections::HashMap;

use airflow_executor::port::TerminalStatus;
use sqlx::PgPool;
use sqlx::Row as _;

/// One terminal Celery row joined to the attempt that still references it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub id: String,
    /// The Celery task id, equal to the row's `task_id`.
    pub external_executor_id: String,
    pub dag_id: String,
    pub task_id: String,
    pub run_id: String,
    pub try_number: i32,
    /// The task instance state read before the event is applied.
    pub state: String,
    pub queued_by_job_id: Option<i32>,
    pub next_method: Option<String>,
    /// `SUCCESS`, `FAILURE` or `REVOKED` (the row is terminal).
    pub celery_state: String,
    /// The row's traceback, never its unpickled result.
    pub info: Option<String>,
}

impl Event {
    pub fn label(&self) -> String {
        format!(
            "{}.{} {} try={}",
            self.dag_id, self.task_id, self.run_id, self.try_number
        )
    }
}

/// The live attempts that carry a Celery task id, joined with their terminal result rows:
/// two queries, one round trip each, no query per task.
pub async fn poll(pool: &PgPool) -> Result<Vec<Event>, sqlx::Error> {
    let live = sqlx::query(
        r#"
        select id::text as id, external_executor_id, dag_id, task_id, run_id, try_number,
               state, queued_by_job_id, next_method
          from task_instance
         where working_set
           and state in ('queued', 'running', 'restarting')
           and external_executor_id is not null
        "#,
    )
    .fetch_all(pool)
    .await?;
    if live.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = live
        .iter()
        .map(|row| row.get("external_executor_id"))
        .collect();
    let terminal: HashMap<String, TerminalStatus> = airflow_executor::poll_many(pool, &ids)
        .await?
        .into_iter()
        .map(|row| (row.task_id.clone(), row))
        .collect();
    let mut events = Vec::new();
    for row in live {
        let external_executor_id: String = row.get("external_executor_id");
        let Some(status) = terminal.get(&external_executor_id) else {
            continue;
        };
        events.push(Event {
            id: row.try_get("id")?,
            external_executor_id,
            dag_id: row.try_get("dag_id")?,
            task_id: row.try_get("task_id")?,
            run_id: row.try_get("run_id")?,
            try_number: row.try_get("try_number")?,
            state: row
                .try_get::<Option<String>, _>("state")?
                .unwrap_or_default(),
            queued_by_job_id: row.try_get("queued_by_job_id")?,
            next_method: row.try_get("next_method")?,
            celery_state: status.status.clone(),
            info: status.traceback.clone(),
        });
    }
    Ok(events)
}

/// The reference's `ti_queued and not ti_requeued` gate for a queued/running attempt: this
/// scheduler owns the attempt, and a SUCCESS from before a deferral does not fail the resumed
/// task (`next_method` is set).
pub fn should_process(event: &Event, job_id: i32) -> bool {
    if matches!(event.state.as_str(), "scheduled") {
        return false;
    }
    if event.queued_by_job_id != Some(job_id) {
        return false;
    }
    !(matches!(event.state.as_str(), "queued")
        && event.celery_state == "SUCCESS"
        && event.next_method.is_some())
}

/// The reference's state-mismatch message (`SJR:1717-1725`), with the executor's extra info.
pub fn mismatch_message(executor: &str, event: &Event) -> String {
    let mut message = format!(
        "Executor {executor} reported that the task instance {} finished with state {}, \
         but the task instance's state attribute is {}. Learn more: \
         https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html#task-state-changed-externally",
        event.label(),
        event.celery_state,
        event.state
    );
    if let Some(info) = &event.info {
        message.push_str(&format!(" Extra info: {info}"));
    }
    message
}

/// `TaskInstance.complete_restart` for a locked restarting attempt, before any ownership
/// check (3.4.1 completes the restart whatever the executor event says). The archival and the
/// successor are the Execution API's existing code, shared here through `airflow-execution`.
pub async fn complete_restart(pool: &PgPool, ti_id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        r#"
        select ti.id, ti.dag_id, ti.run_id, ti.task_id, ti.region_index, ti.try_number,
               ti.max_tries, dr.created_dag_version_id, dr.bundle_version
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.id = $1::uuid and ti.working_set and ti.state = 'restarting'
         for update of ti
        "#,
    )
    .bind(ti_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(false);
    };
    let id = uuid::Uuid::parse_str(ti_id).map_err(|err| sqlx::Error::Protocol(err.to_string()))?;
    airflow_execution::port::restart_successor(&mut tx, id, &row).await?;
    tx.commit().await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(state: &str, celery: &str, next_method: Option<&str>, job: Option<i32>) -> Event {
        Event {
            id: "ti".to_string(),
            external_executor_id: "celery".to_string(),
            dag_id: "dag".to_string(),
            task_id: "task".to_string(),
            run_id: "run".to_string(),
            try_number: 2,
            state: state.to_string(),
            queued_by_job_id: job,
            next_method: next_method.map(str::to_string),
            celery_state: celery.to_string(),
            info: None,
        }
    }

    #[test]
    fn only_this_schedulers_queued_or_running_attempts_are_processed() {
        assert!(should_process(
            &event("queued", "FAILURE", None, Some(7)),
            7
        ));
        assert!(should_process(
            &event("running", "FAILURE", None, Some(7)),
            7
        ));
        assert!(should_process(
            &event("restarting", "FAILURE", None, Some(7)),
            7
        ));
        // Requeued by another scheduler.
        assert!(!should_process(
            &event("queued", "FAILURE", None, Some(8)),
            7
        ));
        assert!(!should_process(&event("queued", "FAILURE", None, None), 7));
    }

    /// A rescheduled sensor or a resumed deferral keeps its external id and an old SUCCESS row
    /// until it is queued again; the success must not fail it.
    #[test]
    fn an_old_success_does_not_fail_a_resumed_or_rescheduled_task() {
        // Resume after defer: queued again with next_method set.
        assert!(!should_process(
            &event("queued", "SUCCESS", Some("execute"), Some(7)),
            7
        ));
        // Two reschedules of a sensor leave it scheduled (never polled); if it is seen queued
        // with no next_method, the row belongs to the new attempt and is processed.
        assert!(should_process(
            &event("queued", "SUCCESS", None, Some(7)),
            7
        ));
        // A running attempt is never protected by next_method.
        assert!(should_process(
            &event("running", "SUCCESS", Some("execute"), Some(7)),
            7
        ));
    }

    #[test]
    fn the_mismatch_message_carries_the_states_and_info() {
        let mut event = event("queued", "FAILURE", None, Some(7));
        event.info = Some("bridge import failed".to_string());
        let message = mismatch_message("CeleryExecutor", &event);
        assert!(message.contains("dag.task run try=2"), "{message}");
        assert!(message.contains("finished with state FAILURE"), "{message}");
        assert!(message.contains("state attribute is queued"), "{message}");
        assert!(
            message.contains("Extra info: bridge import failed"),
            "{message}"
        );
        event.info = None;
        assert!(!mismatch_message("CeleryExecutor", &event).contains("Extra info"));
    }
}
