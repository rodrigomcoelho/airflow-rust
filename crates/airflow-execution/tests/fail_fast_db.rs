//! The `fail_fast` stop of `PATCH /state` against a real schema.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. Each test creates
//! its own scratch database and drops it at the end, so the configured database is never touched.
//! Run with `--test-threads=1`: the scratch names have microsecond resolution and parallel tests
//! of one process can collide on them.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::port::update_state;
use serde_json::{Value, json};
use sqlx::{Acquire, PgPool};

const DAG: &str = "ff_dag";
const RUN: &str = "ff_run";
const VERSION: &str = "00000000-0000-4000-8000-00000000d0d0";
const HEAD_VERSION: &str = "2026-12-01";

const TRIGGER: &str = "00000000-0000-4000-8000-0000000000a1";
const QUEUED: &str = "00000000-0000-4000-8000-0000000000a2";
const RUNNING: &str = "00000000-0000-4000-8000-0000000000a3";
const RETRY: &str = "00000000-0000-4000-8000-0000000000a4";
const DEFERRED: &str = "00000000-0000-4000-8000-0000000000a5";
const TEARDOWN: &str = "00000000-0000-4000-8000-0000000000a6";
const OUTSIDE: &str = "00000000-0000-4000-8000-0000000000a7";
const MAPPED: &str = "00000000-0000-4000-8000-0000000000a8";
const MAPPED_REGION: &str = "00000000-0000-4000-8000-0000000000a9";
const FINISHED: &str = "00000000-0000-4000-8000-0000000000aa";
const ARCHIVED: &str = "00000000-0000-4000-8000-0000000000ab";
const NO_STATE: &str = "00000000-0000-4000-8000-0000000000ac";
const CONCURRENT_A: &str = "00000000-0000-4000-8000-0000000000b1";
const CONCURRENT_B: &str = "00000000-0000-4000-8000-0000000000b2";

fn dag_data() -> Value {
    let task = |task_id: &str, teardown: bool| {
        let mut fields = json!({"task_id": task_id, "task_type": "BashOperator"});
        if teardown {
            fields["is_teardown"] = json!(true);
        }
        json!({"__var": fields, "__type": "operator"})
    };
    json!({
        "dag": {
            "dag_id": DAG,
            "tasks": [
                task("trigger", false),
                task("queued_one", false),
                task("running_one", false),
                task("retry_one", false),
                task("deferred_one", false),
                task("teardown_one", true),
                task("mapped", false),
                task("finished", false),
                task("archived", false),
                task("no_state", false),
                task("concurrent_a", false),
                task("concurrent_b", false),
            ],
        }
    })
}

async fn seed(pool: &PgPool, fail_fast: bool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits, fail_fast)
        values ('{DAG}', false, false, 'dags-folder', '/opt/airflow/dags/ff.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false, {fail_fast});
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 created_at, last_updated)
        values ('{VERSION}'::uuid, 1, '{DAG}', 'dags-folder', 'v1', now(), now());
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                             conf, created_dag_version_id, bundle_version)
        values (nextval('dag_run_id_seq'), '{DAG}', '{RUN}', 'manual', now(), 'running',
                '2026-11-19T00:00:00Z', '{{}}'::jsonb, '{VERSION}'::uuid, 'v1');
        "#
    )))
    .execute(pool)
    .await
    .expect("seed dag and run");
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash,
                                    dag_version_id)
        values ($1::uuid, $2, $3, now(), now(), 'hash', $4::uuid)
        "#,
    )
    .bind(uuid::Uuid::now_v7().to_string())
    .bind(DAG)
    .bind(dag_data())
    .bind(VERSION)
    .execute(pool)
    .await
    .expect("serialized dag");
}

/// One attempt; the region defaults to the live, unmapped row.
async fn ti(
    pool: &PgPool,
    id: &str,
    task_id: &str,
    state: Option<&str>,
    working_set: Option<bool>,
    region: Option<(&str, i32)>,
) {
    sqlx::query(
        r#"
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, hostname, pid, start_date,
                                   region_id, region_index)
        values ($1::uuid, $2, $3, $4, 1, 0, 'default_pool', 1, $5, $6, 'test', 42,
                case when $5 = 'running' then now() end,
                coalesce($7::uuid, '00000000-0000-0000-0000-000000000000'::uuid), coalesce($8, -1))
        "#,
    )
    .bind(id)
    .bind(task_id)
    .bind(DAG)
    .bind(RUN)
    .bind(state)
    .bind(working_set)
    .bind(region.map(|(id, _)| id.to_string()))
    .bind(region.map(|(_, index)| index))
    .execute(pool)
    .await
    .expect("task instance");
}

async fn seed_attempts(pool: &PgPool) {
    ti(pool, TRIGGER, "trigger", Some("running"), Some(true), None).await;
    ti(pool, QUEUED, "queued_one", Some("queued"), Some(true), None).await;
    ti(
        pool,
        RUNNING,
        "running_one",
        Some("running"),
        Some(true),
        None,
    )
    .await;
    ti(
        pool,
        RETRY,
        "retry_one",
        Some("up_for_retry"),
        Some(true),
        None,
    )
    .await;
    ti(
        pool,
        DEFERRED,
        "deferred_one",
        Some("deferred"),
        Some(true),
        None,
    )
    .await;
    ti(
        pool,
        TEARDOWN,
        "teardown_one",
        Some("queued"),
        Some(true),
        None,
    )
    .await;
    ti(pool, OUTSIDE, "outside", Some("queued"), Some(true), None).await;
    ti(pool, MAPPED, "mapped", Some("queued"), Some(true), None).await;
    ti(
        pool,
        MAPPED_REGION,
        "mapped",
        Some("running"),
        Some(true),
        Some(("11111111-1111-1111-1111-111111111111", 7)),
    )
    .await;
    ti(
        pool,
        FINISHED,
        "finished",
        Some("success"),
        Some(true),
        None,
    )
    .await;
    ti(pool, ARCHIVED, "archived", Some("queued"), None, None).await;
    ti(pool, NO_STATE, "no_state", None, Some(true), None).await;
    sqlx::query(
        r#"
        update task_instance
           set retry_reason = 'boom', retry_delay_override = 12, retry_at = now()
         where id = $1::uuid
        "#,
    )
    .bind(RETRY)
    .execute(pool)
    .await
    .expect("region and retry fields");
}

async fn state(pool: &PgPool, id: &str) -> Option<String> {
    sqlx::query_scalar("select state from task_instance where id = $1::uuid")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("state")
}

fn failed_body() -> Value {
    json!({"state": "failed", "end_date": "2026-11-19T12:00:00Z"})
}

async fn scratch() -> ScratchDatabase {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    ScratchDatabase::migrated(&dsn).await
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn failed_terminal_state_stops_the_remaining_tasks() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool, true).await;
    seed_attempts(pool).await;

    update_state(pool, TRIGGER, "execution", &failed_body(), HEAD_VERSION)
        .await
        .expect("update");

    assert_eq!(state(pool, TRIGGER).await.as_deref(), Some("failed"));
    // A running task is failed and keeps its empty end date/duration (`ti.error`).
    assert_eq!(state(pool, RUNNING).await.as_deref(), Some("failed"));
    assert_eq!(state(pool, MAPPED_REGION).await.as_deref(), Some("failed"));
    for (id, name) in [
        (QUEUED, "queued_one"),
        (DEFERRED, "deferred_one"),
        (MAPPED, "mapped"),
        (NO_STATE, "no_state"),
    ] {
        assert_eq!(state(pool, id).await.as_deref(), Some("skipped"), "{name}");
    }
    let (start, end, duration): (
        Option<chrono::DateTime<chrono::Utc>>,
        Option<chrono::DateTime<chrono::Utc>>,
        Option<f64>,
    ) = sqlx::query_as(
        "select start_date, end_date, duration from task_instance where id = $1::uuid",
    )
    .bind(RETRY)
    .fetch_one(pool)
    .await
    .expect("retry row");
    let (retry_reason, retry_delay, retry_at): (
        Option<String>,
        Option<f64>,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = sqlx::query_as(
        "select retry_reason, retry_delay_override, retry_at
           from task_instance where id = $1::uuid",
    )
    .bind(RETRY)
    .fetch_one(pool)
    .await
    .expect("retry fields");
    assert_eq!(state(pool, RETRY).await.as_deref(), Some("skipped"));
    assert!(start.is_some() && end.is_some());
    assert_eq!(duration, Some(0.0));
    assert_eq!((retry_reason, retry_delay, retry_at), (None, None, None));
    // Teardown, tasks missing from the run's Dag version and finished tasks are left alone.
    assert_eq!(state(pool, TEARDOWN).await.as_deref(), Some("queued"));
    assert_eq!(state(pool, OUTSIDE).await.as_deref(), Some("queued"));
    assert_eq!(state(pool, FINISHED).await.as_deref(), Some("success"));
    // An archived attempt outside the working set keeps its state but still gets the log row.
    assert_eq!(state(pool, ARCHIVED).await.as_deref(), Some("queued"));
    // `updated_at` is set on every written row (its 3.4.1 onupdate), and only on those.
    for (id, changed) in [
        (QUEUED, true),
        (RUNNING, true),
        (RETRY, true),
        (TEARDOWN, false),
        (OUTSIDE, false),
        (FINISHED, false),
        (ARCHIVED, false),
    ] {
        let updated: bool = sqlx::query_scalar(
            "select updated_at is not null from task_instance where id = $1::uuid",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("updated_at");
        assert_eq!(updated, changed, "{id}");
    }

    let logs: Vec<(String, String)> =
        sqlx::query_as("select task_id, event from log where run_id = $1 order by task_id, event")
            .bind(RUN)
            .fetch_all(pool)
            .await
            .expect("logs");
    let logs: Vec<(String, String)> = logs
        .into_iter()
        .filter(|(_, event)| event == "fail task" || event == "skip task")
        .collect();
    assert_eq!(
        logs,
        vec![
            ("archived".to_string(), "skip task".to_string()),
            ("deferred_one".to_string(), "skip task".to_string()),
            ("mapped".to_string(), "fail task".to_string()),
            ("mapped".to_string(), "skip task".to_string()),
            ("no_state".to_string(), "skip task".to_string()),
            ("queued_one".to_string(), "skip task".to_string()),
            ("retry_one".to_string(), "skip task".to_string()),
            ("running_one".to_string(), "fail task".to_string()),
        ]
    );
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn up_for_retry_and_dags_without_fail_fast_stop_nothing() {
    let retrying = scratch().await;
    let pool = retrying.pool();
    seed(pool, true).await;
    seed_attempts(pool).await;
    update_state(
        pool,
        TRIGGER,
        "execution",
        &json!({"state": "up_for_retry", "end_date": "2026-11-19T12:00:00Z"}),
        HEAD_VERSION,
    )
    .await
    .expect("retry");
    assert_eq!(state(pool, QUEUED).await.as_deref(), Some("queued"));
    assert_eq!(state(pool, RUNNING).await.as_deref(), Some("running"));

    drop(retrying);
    let no_fail_fast = scratch().await;
    let pool = no_fail_fast.pool();
    seed(pool, false).await;
    seed_attempts(pool).await;
    update_state(pool, TRIGGER, "execution", &failed_body(), HEAD_VERSION)
        .await
        .expect("update");
    assert_eq!(state(pool, QUEUED).await.as_deref(), Some("queued"));
    assert_eq!(state(pool, RUNNING).await.as_deref(), Some("running"));
    let stopped: i64 = sqlx::query_scalar(
        "select count(*) from log where run_id = $1 and event in ('fail task', 'skip task')",
    )
    .bind(RUN)
    .fetch_one(pool)
    .await
    .expect("count");
    assert_eq!(stopped, 0);
}

/// How many sessions of the scratch database wait on a lock right now.
async fn lock_waiters(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        r#"
        select count(*) from pg_stat_activity
         where datname = current_database() and wait_event_type = 'Lock'
           and pid <> pg_backend_pid()
        "#,
    )
    .fetch_one(pool)
    .await
    .expect("lock waiters")
}

async fn until_waiters(pool: &PgPool, expected: i64) {
    for _ in 0..200 {
        if lock_waiters(pool).await >= expected {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("no {expected} lock waiters");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn two_failures_of_one_run_do_not_deadlock_and_change_each_task_once() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool, true).await;
    ti(
        pool,
        CONCURRENT_A,
        "concurrent_a",
        Some("running"),
        Some(true),
        None,
    )
    .await;
    ti(
        pool,
        CONCURRENT_B,
        "concurrent_b",
        Some("running"),
        Some(true),
        None,
    )
    .await;

    // Deterministic interleaving: `holder` keeps the second task's row, the first failure queues
    // behind it inside the fail-fast stop, and the second failure starts meanwhile. If the run
    // were not locked first, releasing the row would let the two failures wait on each other.
    let mut holder = pool.acquire().await.expect("holder connection");
    let mut hold = holder.begin().await.expect("holder transaction");
    sqlx::query("select id from task_instance where id = $1::uuid for update")
        .bind(CONCURRENT_B)
        .execute(&mut *hold)
        .await
        .expect("lock second task");

    let body = failed_body();
    let second = tokio::spawn({
        let pool = pool.clone();
        let body = body.clone();
        async move { update_state(&pool, CONCURRENT_B, "execution", &body, HEAD_VERSION).await }
    });
    until_waiters(pool, 1).await;
    let first = tokio::spawn({
        let pool = pool.clone();
        async move { update_state(&pool, CONCURRENT_A, "execution", &body, HEAD_VERSION).await }
    });
    until_waiters(pool, 2).await;
    hold.commit().await.expect("release second task");

    // The run lock serializes them: the second sees the first's states and does nothing.
    first.await.expect("first task").expect("first failure");
    second.await.expect("second task").expect("second failure");

    assert_eq!(state(pool, CONCURRENT_A).await.as_deref(), Some("failed"));
    assert_eq!(state(pool, CONCURRENT_B).await.as_deref(), Some("failed"));
    // Each task was written once: one log row per task.
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "select task_id, count(*) from log where run_id = $1 group by task_id order by task_id",
    )
    .bind(RUN)
    .fetch_all(pool)
    .await
    .expect("logs");
    assert_eq!(
        rows,
        vec![
            ("concurrent_a".to_string(), 1),
            ("concurrent_b".to_string(), 1),
        ]
    );
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn unreadable_serialized_dag_keeps_the_failure() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool, true).await;
    seed_attempts(pool).await;
    sqlx::query("update serialized_dag set data = null, data_compressed = $1")
        .bind(b"not a zlib payload".as_slice())
        .execute(pool)
        .await
        .expect("corrupt serialized dag");

    update_state(pool, TRIGGER, "execution", &failed_body(), HEAD_VERSION)
        .await
        .expect("the failure is still recorded");
    assert_eq!(state(pool, TRIGGER).await.as_deref(), Some("failed"));
    assert_eq!(state(pool, QUEUED).await.as_deref(), Some("queued"));
    assert_eq!(state(pool, RUNNING).await.as_deref(), Some("running"));
}
