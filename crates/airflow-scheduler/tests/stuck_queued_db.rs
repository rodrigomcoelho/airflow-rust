//! A task failed for being stuck in queued too often runs its `on_failure_callback`.

mod common;

use airflow_scheduler::{Scheduler, SchedulerConfig};
use serde_json::{Value, json};
use sqlx::Row;

use common::*;

/// `watched` and the mapped `mapped` have a failure callback, `silent` has none. Serialized by
/// Airflow 3.4.1.
const DAG: &str = include_str!("common/stuck_callback.json");

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn exhausted_stuck_tasks_queue_their_failure_callback() {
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
    let dag: Value = serde_json::from_str(DAG).expect("dag");
    add_dag(&pool, "stuck_callback", &dag, 1, None, false, None).await;
    let scheduler = Scheduler::start(SchedulerConfig {
        stuck_retries: 0,
        parallel_slots: 32,
        ..config()
    })
    .await
    .expect("scheduler");
    for sql in [
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_at, updated_at)
         values ('stuck_callback', 'r1', 'manual', now(), 'running', '{}', now(), now())",
        "insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                    pool_slots, queue, state, working_set, queued_dttm,
                                    queued_by_job_id, dag_version_id)
         select gen_random_uuid(), task, 'stuck_callback', 'r1', 1, 3, 'default_pool', 1, 'default',
                'queued', true, now() - interval '1 hour',
                (select id from job where job_type = 'SchedulerJob'),
                (select id from dag_version)
           from (values ('watched'), ('silent'), ('mapped')) t(task)",
    ] {
        sqlx::query(sql).execute(&pool).await.expect(sql);
    }

    scheduler.run_once().await.expect("pass");

    let failed: i64 =
        sqlx::query_scalar("select count(*) from task_instance where state = 'failed'")
            .fetch_one(&pool)
            .await
            .expect("states");
    assert_eq!(failed, 3, "retries do not apply to a stuck task");
    let mut requests: Vec<Value> =
        sqlx::query("select data from callback where type = 'dag_processor'")
            .fetch_all(&pool)
            .await
            .expect("callbacks")
            .iter()
            .map(|row| {
                let data: Value = row.get("data");
                let text = data["__var"]["req_data"].as_str().expect("request");
                serde_json::from_str(text).expect("request json")
            })
            .collect();
    requests.sort_by_key(|request| request["ti"]["task_id"].to_string());
    let tasks: Vec<&Value> = requests.iter().map(|r| &r["ti"]["task_id"]).collect();
    assert_eq!(tasks, [&json!("mapped"), &json!("watched")]);
    for request in &requests {
        assert_eq!(request["type"], "TaskCallbackRequest");
        assert_eq!(request["task_callback_type"], Value::Null);
        assert_eq!(
            request["msg"],
            "Task was requeued more than 0 times and will be failed."
        );
        assert_eq!(request["context_from_server"]["dag_run"]["run_id"], "r1");
    }
}
