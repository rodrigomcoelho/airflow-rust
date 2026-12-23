//! The hook row update writes every changed column of a task instance back through
//! `jsonb_populate_record`, so one statement carries a whole batch. Needs a PostgreSQL server in
//! `AIRFLOW_DAGS_DSN`; the test creates and drops its own scratch database.

use std::collections::HashMap;

use airflow_dags::ti_mutation::{MutationResult, apply_changes};
use airflow_db::scratch::ScratchDatabase;
use serde_json::{Value, json};

const TI: &str = "0190a5d0-0000-7000-8000-000000000001";

async fn seed(pool: &sqlx::PgPool) {
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}')",
    )
    .execute(pool)
    .await
    .expect("bundle");
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('hook_dag', true, false, 'dags-folder', '/opt/airflow/dags/hook_dag.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)
        "#,
    )
    .execute(pool)
    .await
    .expect("dag");
    sqlx::query(
        r#"
        insert into dag_run (dag_id, run_id, run_type, run_after, state, queued_at, conf,
                             created_at, updated_at)
        values ('hook_dag', 'manual__1', 'manual', now(), 'queued', now(), '{"route": "spark"}',
                now(), now())
        "#,
    )
    .execute(pool)
    .await
    .expect("run");
    sqlx::query(
        r#"
        insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                   queue, priority_weight, retry_reason, executor_config,
                                   state, task_display_name)
        values ($1::uuid, 't', 'hook_dag', 'manual__1', 0, 'default_pool', 1, 'default', 5,
                'keep', '\x80057d94'::bytea, null, 't')
        "#,
    )
    .bind(TI)
    .execute(pool)
    .await
    .expect("task instance");
}

async fn stored(pool: &sqlx::PgPool) -> Value {
    sqlx::query_scalar::<_, Value>("select to_jsonb(ti) from task_instance ti where id = $1::uuid")
        .bind(TI)
        .fetch_one(pool)
        .await
        .expect("row")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn hook_changes_rewrite_the_row_and_keep_every_other_column() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    let pool = scratch.pool().clone();
    seed(&pool).await;
    let base = stored(&pool).await;

    let mut rows = HashMap::new();
    rows.insert(TI.to_string(), base.clone());
    let results = [MutationResult {
        id: TI.to_string(),
        changes: json!({
            "queue": "hook_queue",
            "priority_weight": 9,
            "retry_reason": null,
            "start_date": "2026-01-02T03:04:05.123456+00:00",
            "executor_config": "\\x80057d7100",
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
    }];
    let mut tx = pool.begin().await.expect("tx");
    apply_changes(&mut tx, &rows, &results)
        .await
        .expect("update");
    tx.commit().await.expect("commit");

    let after = stored(&pool).await;
    assert_eq!(after["queue"], json!("hook_queue"));
    assert_eq!(after["priority_weight"], json!(9));
    assert_eq!(after["retry_reason"], Value::Null);
    assert_eq!(
        after["start_date"],
        json!("2026-01-02T03:04:05.123456+00:00")
    );
    assert_eq!(after["executor_config"], json!("\\x80057d7100"));
    // Everything the hook did not change keeps the stored value.
    for column in [
        "pool",
        "pool_slots",
        "state",
        "task_display_name",
        "working_set",
        "dag_id",
    ] {
        assert_eq!(after[column], base[column], "{column} changed");
    }
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn no_changes_run_no_statement() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    let pool = scratch.pool().clone();
    seed(&pool).await;
    let base = stored(&pool).await;
    let mut rows = HashMap::new();
    rows.insert(TI.to_string(), base.clone());
    let results = [MutationResult {
        id: TI.to_string(),
        changes: Default::default(),
    }];
    let mut tx = pool.begin().await.expect("tx");
    apply_changes(&mut tx, &rows, &results).await.expect("noop");
    tx.commit().await.expect("commit");
    assert_eq!(stored(&pool).await, base);
}
