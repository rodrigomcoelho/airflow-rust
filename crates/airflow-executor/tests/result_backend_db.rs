//! `celery_taskmeta` rows against a real PostgreSQL: the upsert Celery's DatabaseBackend
//! performs, the guarded STARTED write and the scheduler's batch read.

use airflow_db::scratch::ScratchDatabase;
use airflow_executor::result_backend::{CeleryResult, TerminalRow, read_terminal, store};

/// The real Celery schema, so the sequence and the PickleType column are the ones in production.
async fn scratch() -> ScratchDatabase {
    let dsn = std::env::var("AIRFLOW_EXECUTOR_DSN")
        .expect("AIRFLOW_EXECUTOR_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let database = ScratchDatabase::new(&dsn).await;
    // The dump ends by emptying search_path, like the full schema does.
    let schema = format!(
        "{}\nset search_path to public;\n",
        airflow_db::port::CELERY_SCHEMA
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
        .execute(database.pool())
        .await
        .expect("celery schema");
    database
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTOR_DSN"]
async fn a_started_row_becomes_terminal_and_is_never_downgraded() {
    let scratch = scratch().await;
    let pool = scratch.pool();

    // No row is Celery's PENDING.
    assert_eq!(
        read_terminal(pool, &["task-1".to_string()]).await.unwrap(),
        vec![]
    );

    store(pool, "task-1", &CeleryResult::started(42, "worker-host"))
        .await
        .unwrap();
    let (status, date_done): (String, Option<chrono::NaiveDateTime>) =
        sqlx::query_as("select status, date_done from celery_taskmeta where task_id = 'task-1'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(status, "STARTED");
    assert!(date_done.is_none(), "STARTED is not a ready state");
    // A STARTED row is not a terminal event.
    assert_eq!(
        read_terminal(pool, &["task-1".to_string()]).await.unwrap(),
        vec![]
    );

    store(pool, "task-1", &CeleryResult::success())
        .await
        .unwrap();
    // A redelivery's STARTED must not erase the finished result.
    store(pool, "task-1", &CeleryResult::started(43, "worker-host"))
        .await
        .unwrap();

    let (status, date_done, count): (String, Option<chrono::NaiveDateTime>, i64) = sqlx::query_as(
        "select status, date_done, count(*) over () from celery_taskmeta where task_id = 'task-1'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(status, "SUCCESS");
    assert!(date_done.is_some(), "a ready state carries date_done");
    assert_eq!(count, 1, "one row per task id, updated in place");

    // The unique task_id is the upsert key and the sequence supplied the primary key.
    let ids: Vec<i32> = sqlx::query_scalar("select id from celery_taskmeta order by id")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(ids.len(), 1);
    assert!(ids[0] > 0);
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTOR_DSN"]
async fn the_scheduler_reads_terminal_rows_only_without_unpickling() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    store(pool, "done", &CeleryResult::success()).await.unwrap();
    store(
        pool,
        "failed",
        &CeleryResult::failure("bridge import failed"),
    )
    .await
    .unwrap();
    store(pool, "running", &CeleryResult::started(1, "host"))
        .await
        .unwrap();

    let ids = ["done", "failed", "running", "missing"]
        .map(str::to_string)
        .to_vec();
    let rows = read_terminal(pool, &ids).await.unwrap();
    assert_eq!(
        rows,
        vec![
            TerminalRow {
                task_id: "done".to_string(),
                status: "SUCCESS".to_string(),
                traceback: None,
            },
            TerminalRow {
                task_id: "failed".to_string(),
                status: "FAILURE".to_string(),
                traceback: Some("bridge import failed".to_string()),
            },
        ]
    );

    // The empty batch (no live workload) is one cheap query with no rows.
    assert_eq!(read_terminal(pool, &[]).await.unwrap(), vec![]);
}
