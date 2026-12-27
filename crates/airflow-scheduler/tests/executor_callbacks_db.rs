//! Executor callbacks take `[core] parallelism` slots, as in 3.4.1, and a graceful stop waits
//! for the ones already running.

mod common;

use std::os::unix::fs::PermissionsExt;

use airflow_scheduler::{Scheduler, SchedulerConfig};
use sqlx::PgPool;

async fn count(pool: &PgPool, state: &str) -> i64 {
    sqlx::query_scalar("select count(*) from callback where state = $1")
        .bind(state)
        .fetch_one(pool)
        .await
        .expect("count")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn executor_callbacks_are_bounded_and_awaited() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    // Stands in for the Python child: a slow callback that succeeds.
    let child = std::env::temp_dir().join(format!("callback-child-{}", std::process::id()));
    std::fs::write(
        &child,
        "#!/bin/sh\nread _; printf '\\036{\"ok\":true,\"signature\":null}\\n'\n\
         read _; sleep 2; printf '\\036{\"result\":\"done\"}\\n'\n",
    )
    .expect("child");
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    unsafe {
        std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
        std::env::set_var("AIRFLOW__CORE__EXECUTOR", "CeleryExecutor");
        std::env::set_var("RUST_SCHEDULER_PYTHON", &child);
    }
    let pool = scratch.pool().clone();
    sqlx::query(
        "insert into callback (id, type, fetch_method, data, state, priority_weight, created_at)
         select gen_random_uuid(), 'executor', 'import_path',
                '{\"__var\": {\"path\": \"m.f\"}, \"__type\": \"dict\"}', 'pending', 1, now()
           from generate_series(1, 5)",
    )
    .execute(&pool)
    .await
    .expect("callbacks");
    let scheduler = Scheduler::start(SchedulerConfig {
        parallel_slots: 2,
        ..common::config()
    })
    .await
    .expect("scheduler");

    scheduler.run_once().await.expect("first pass");
    scheduler.run_once().await.expect("second pass");
    assert_eq!(count(&pool, "queued").await, 2);
    assert_eq!(count(&pool, "pending").await, 3);

    scheduler.complete().await.expect("complete");
    assert_eq!(count(&pool, "success").await, 2);
    assert_eq!(count(&pool, "pending").await, 3);
    std::fs::remove_file(&child).expect("remove");
}
