mod common;

use airflow_scheduler::{Scheduler, SchedulerConfig};
use chrono::Utc;
use serde_json::json;

use common::*;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn dags_with_unported_timetables_do_not_starve_the_others() {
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

    // As many older due Dags as one pass selects, each with a plugin timetable.
    let plugin = json!({"__type": "my_plugin.MyTimetable", "__var": {}});
    let older = Utc::now() - chrono::Duration::hours(2);
    for index in 0..config().max_dagruns_per_loop {
        let dag_id = format!("plugin_{index}");
        let document = document(&dag_id, plugin.clone(), false);
        add_dag(&pool, &dag_id, &document, 16, None, false, Some(older)).await;
    }
    let daily = json!({"__type": "airflow.timetables.trigger.CronTriggerTimetable",
                       "__var": {"expression": "@daily", "timezone": "UTC",
                                 "interval": 0.0, "run_immediately": false}});
    let due = Utc::now() - chrono::Duration::hours(1);
    let healthy = document("healthy", daily, false);
    add_dag(&pool, "healthy", &healthy, 16, None, false, Some(due)).await;

    let scheduler = Scheduler::start(SchedulerConfig {
        parallel_slots: 32,
        ..config()
    })
    .await
    .expect("scheduler");
    scheduler.run_once().await.expect("pass 1");
    scheduler.run_once().await.expect("pass 2");

    assert_eq!(runs(&pool, "healthy").await, ["scheduled"]);
}
