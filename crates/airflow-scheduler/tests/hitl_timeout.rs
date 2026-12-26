mod common;

use std::time::Duration;

use airflow_scheduler::{Scheduler, SchedulerConfig};
use chrono::Utc;
use serde_json::{Value, json};
use sqlx::Row;

use common::*;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn the_timeout_sweep_does_not_overwrite_an_answer_being_written() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    // The scheduler opens the process-wide pool from the environment.
    unsafe {
        std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
    }
    let pool = scratch.pool().clone();
    sqlx::query(
        "insert into log_template (id, filename, elasticsearch_id, created_at) values (1, 'x', 'x', now())",
    )
    .execute(&pool)
    .await
    .expect("log template");
    let daily = json!({"__type": "airflow.timetables.trigger.CronTriggerTimetable",
                       "__var": {"expression": "@daily", "timezone": "UTC",
                                 "interval": 0.0, "run_immediately": false}});
    let due = Utc::now() - chrono::Duration::hours(1);
    let dag = document("approval", daily, false);
    add_dag(&pool, "approval", &dag, 1, None, false, Some(due)).await;
    let scheduler = Scheduler::start(SchedulerConfig {
        parallel_slots: 32,
        ..config()
    })
    .await
    .expect("scheduler");
    scheduler.run_once().await.expect("create the run");

    let ti_id: String = sqlx::query_scalar(
        "update task_instance set state = 'awaiting_input',
                trigger_timeout = now() - interval '1 minute'
          where dag_id = 'approval' returning id::text",
    )
    .fetch_one(&pool)
    .await
    .expect("parked task");
    sqlx::query(
        "insert into hitl_detail (ti_id, options, subject, params, params_input, created_at, defaults)
         values ($1::uuid, '[\"yes\", \"no\"]', 'ok?', '{}', '{}', now(), '[\"no\"]')",
    )
    .bind(&ti_id)
    .execute(&pool)
    .await
    .expect("hitl detail");

    // The answer is written but not committed yet when the sweep reads the request.
    let mut answer = pool.begin().await.expect("answer");
    sqlx::query(
        "update hitl_detail set chosen_options = '[\"yes\"]', responded_at = now() where ti_id = $1::uuid",
    )
    .bind(&ti_id)
    .execute(&mut *answer)
    .await
    .expect("answer");
    let (pass, ()) = tokio::join!(scheduler.run_once(), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        answer.commit().await.expect("commit the answer");
    });
    pass.expect("sweep");

    let row = sqlx::query(
        "select h.chosen_options, ti.next_kwargs from hitl_detail h
           join task_instance ti on ti.id = h.ti_id where h.ti_id = $1::uuid",
    )
    .bind(&ti_id)
    .fetch_one(&pool)
    .await
    .expect("result");
    assert_eq!(row.get::<Value, _>("chosen_options"), json!(["yes"]));
    let event = &row.get::<Value, _>("next_kwargs")["event"];
    assert_eq!(event["timedout"], json!(false), "{event}");
}
