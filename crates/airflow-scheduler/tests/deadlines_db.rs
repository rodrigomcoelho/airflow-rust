//! The deadline sweep is one transaction, as in 3.4.1: it queues a callback once, whatever fails
//! half way and however many schedulers sweep.

mod common;

use std::time::Duration;

use airflow_scheduler::deadlines;
use serde_json::json;
use sqlx::PgPool;

async fn expired_deadline(pool: &PgPool) {
    let dag = common::document("late", json!(null), false);
    common::add_dag(pool, "late", &dag, 1, None, false, None).await;
    for statement in [
        "insert into log_template (id, filename, elasticsearch_id, created_at) values (1, 'x', 'x', now())",
        "insert into dag_run (dag_id, run_id, run_type, run_after, clear_number, \
                              state, log_template_id, updated_at) \
         values ('late', 'r', 'manual', now(), 0, 'running', 1, now())",
        "insert into callback (id, type, fetch_method, data, state, priority_weight, created_at) \
         values ('00000000-0000-0000-0000-000000000001', 'triggerer', 'import_path', \
                 '{\"__var\": {\"path\": \"m.f\", \"kwargs\": {\"__var\": {}, \"__type\": \"dict\"}}, \
                   \"__type\": \"dict\"}', 'scheduled', 1, now())",
        "insert into deadline (id, created_at, last_updated_at, dagrun_id, deadline_time, missed, callback_id) \
         select '00000000-0000-0000-0000-000000000002', now(), now(), id, now() - interval '1 hour', \
                false, '00000000-0000-0000-0000-000000000001' from dag_run",
    ] {
        sqlx::query(statement).execute(pool).await.expect(statement);
    }
}

async fn run_sql(pool: &PgPool, sql: &'static str) {
    sqlx::raw_sql(sql).execute(pool).await.expect(sql);
}

async fn triggers(pool: &PgPool) -> i64 {
    sqlx::query_scalar("select count(*) from trigger")
        .fetch_one(pool)
        .await
        .expect("triggers")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn a_failed_sweep_leaves_nothing_behind() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    let pool = scratch.pool();
    expired_deadline(pool).await;
    // The last write of the sweep fails.
    run_sql(
        pool,
        "create function refuse() returns trigger language plpgsql as \
           $$ begin raise exception 'refused'; end $$; \
         create trigger refuse before update on deadline for each row execute function refuse()",
    )
    .await;

    deadlines::process(pool).await.expect_err("refused");
    assert_eq!(triggers(pool).await, 0);

    run_sql(pool, "drop trigger refuse on deadline").await;
    assert_eq!(deadlines::process(pool).await.expect("sweep"), 1);
    assert_eq!(triggers(pool).await, 1);
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn a_second_scheduler_skips_a_deadline_being_handled() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    let pool = scratch.pool().clone();
    expired_deadline(&pool).await;
    // The first sweep stops in the middle, at its insert, until the gate opens.
    run_sql(
        &pool,
        "create function gate() returns trigger language plpgsql as \
           $$ begin perform pg_advisory_xact_lock(7); return new; end $$; \
         create trigger gate before insert on trigger for each row execute function gate()",
    )
    .await;
    let mut gate = pool.begin().await.expect("gate");
    sqlx::query("select pg_advisory_xact_lock(7)")
        .execute(&mut *gate)
        .await
        .expect("close the gate");

    let first = tokio::spawn({
        let pool = pool.clone();
        async move { deadlines::process(&pool).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    let second = tokio::time::timeout(Duration::from_secs(5), deadlines::process(&pool)).await;
    gate.commit().await.expect("open the gate");

    assert_eq!(first.await.expect("join").expect("first"), 1);
    assert_eq!(second.expect("skips the locked row").expect("second"), 0);
    assert_eq!(triggers(&pool).await, 1);
}
