//! The HITL request upsert against a real schema: the write, the response reset and validation.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. The test creates
//! its own scratch database and drops it at the end, so the configured database is never touched.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::HitlCreateBody;
use airflow_execution::human;
use serde_json::json;
use sqlx::PgPool;

const DAG: &str = "hitl_dag";
const RUN: &str = "hitl_run";
const TI: &str = "00000000-0000-4000-8000-0000000000b1";

async fn seed(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('{DAG}', false, false, 'dags-folder', '/opt/airflow/dags/hitl.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
        values (nextval('dag_run_id_seq'), '{DAG}', '{RUN}', 'manual', now(), 'running',
                '2026-11-19T00:00:00Z', '{{}}'::jsonb);
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, hostname, pid, start_date)
        values ('{TI}'::uuid, 'approve', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1,
                'running', true, 'test', 42, now());
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");
}

fn body() -> HitlCreateBody {
    HitlCreateBody::parse(&json!({
        "ti_id": TI,
        "options": ["approve", "reject"],
        "subject": "Review the canary",
        "multiple": true,
        "params": {"limit": 2},
        "assigned_users": [{"id": "u1", "name": "User One"}],
    }))
    .expect("valid body")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn the_upsert_waits_for_the_task_instance_lock() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    seed(pool).await;

    // Another writer holds the task instance row: the upsert must wait for it (the reference's
    // first lock) instead of writing past it.
    let mut holder = pool.begin().await.expect("holder transaction");
    sqlx::query("select id from task_instance where id = $1::uuid for update")
        .bind(TI)
        .execute(&mut *holder)
        .await
        .expect("lock the task instance");
    let waiting = {
        let pool = pool.clone();
        tokio::spawn(async move { human::create(&pool, TI, &body()).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !waiting.is_finished(),
        "the upsert finished while another transaction held the task instance"
    );
    holder.commit().await.expect("release");
    let created = waiting.await.expect("join").expect("create after release");
    assert_eq!(created["subject"], "Review the canary");
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn the_hitl_upsert_rewrites_the_request_and_drops_the_response() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    seed(pool).await;

    let created = human::create(pool, TI, &body()).await.expect("create");
    assert_eq!(created["subject"], "Review the canary");
    assert_eq!(created["options"], json!(["approve", "reject"]));
    assert_eq!(
        created["assigned_users"],
        json!([{"id": "u1", "name": "User One"}])
    );
    assert_eq!(created["params"], json!({"limit": 2}));

    // A response recorded for the attempt, then a retry: the upsert clears the response part.
    sqlx::query(
        "update hitl_detail set responded_at = now(), chosen_options = '[\"approve\"]'::json, params_input = '{\"a\":1}'::json where ti_id = $1::uuid",
    )
    .bind(TI)
    .execute(pool)
    .await
    .expect("response");
    human::create(pool, TI, &body()).await.expect("rewrite");
    let (responded_at, chosen, params): (
        Option<chrono::DateTime<chrono::Utc>>,
        Option<serde_json::Value>,
        Option<serde_json::Value>,
    ) = sqlx::query_as(
        "select responded_at, chosen_options, params_input from hitl_detail where ti_id = $1::uuid",
    )
    .bind(TI)
    .fetch_one(pool)
    .await
    .expect("row");
    assert_eq!(responded_at, None);
    assert_eq!(chosen, None);
    assert_eq!(params, Some(json!({})));

    // An invalid body writes nothing.
    let invalid = HitlCreateBody::parse(&json!({"ti_id": TI, "options": [], "subject": "x"}))
        .expect_err("empty options");
    assert_eq!(invalid.status(), 422);
    human::create(pool, TI, &body())
        .await
        .expect("still one row");
    let count: i64 = sqlx::query_scalar("select count(*) from hitl_detail")
        .fetch_one(pool)
        .await
        .expect("count");
    assert_eq!(count, 1);
}
