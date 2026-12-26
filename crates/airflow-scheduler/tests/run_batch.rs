mod common;

use airflow_scheduler::{Scheduler, SchedulerConfig};
use chrono::{DateTime, Utc};
use serde_json::json;

use common::*;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn failing_runs_do_not_keep_the_healthy_ones_out_of_the_batch() {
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
    // Scheduling a task of a "bad" Dag fails.
    for statement in [
        "create function fail_bad() returns trigger language plpgsql as
         $$ begin raise exception 'bad run'; end $$",
        "create trigger fail_bad before update on task_instance
         for each row when (old.dag_id like 'bad%') execute function fail_bad()",
    ] {
        sqlx::query(statement)
            .execute(&pool)
            .await
            .expect("trigger");
    }
    let daily = json!({"__type": "airflow.timetables.trigger.CronTriggerTimetable",
                       "__var": {"expression": "@daily", "timezone": "UTC",
                                 "interval": 0.0, "run_immediately": false}});
    // As many failing runs as one pass examines, all ahead of the healthy one.
    for (dag_id, hours) in [("bad_1", 3), ("bad_2", 2), ("healthy", 1)] {
        let due = Utc::now() - chrono::Duration::hours(hours);
        let document = document(dag_id, daily.clone(), false);
        add_dag(&pool, dag_id, &document, 1, None, false, Some(due)).await;
    }
    let scheduler = Scheduler::start(SchedulerConfig {
        parallel_slots: 32,
        max_dagruns_per_loop_to_schedule: 2,
        ..config()
    })
    .await
    .expect("scheduler");
    let decided = async || -> Option<DateTime<Utc>> {
        sqlx::query_scalar("select last_scheduling_decision from dag_run where dag_id = 'healthy'")
            .fetch_one(&pool)
            .await
            .expect("healthy run")
    };

    scheduler.run_once().await.expect("pass 1");
    scheduler.run_once().await.expect("pass 2");
    let first = decided().await.expect("the healthy run is examined");

    // The failed runs now wait out their backoff: they must not hold the batch meanwhile.
    scheduler.run_once().await.expect("pass 3");
    scheduler.run_once().await.expect("pass 4");
    assert!(decided().await.expect("still examined") > first);
}
