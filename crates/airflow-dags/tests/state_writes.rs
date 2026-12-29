//! A clear or a delete that meets a concurrent state write acts on the state that write left, not on
//! the one it read before. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`; the test creates and
//! drops its own scratch database.

use std::time::Duration;

use airflow_db::scratch::ScratchDatabase;
use sqlx::{PgPool, Postgres, Transaction};

/// `tasks.flow >> tasks.custom`, serialized by Airflow 3.4.1.
const DAG: &str = include_str!("fixtures/clear_cols.json");

async fn execute(pool: &PgPool, sql: &str) {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
        .execute(pool)
        .await
        .expect(sql);
}

/// A finished run `run_id` whose only task instance is in `ti_state`.
async fn run(pool: &PgPool, run_id: &str, ti_state: &str) {
    execute(
        pool,
        &format!(
            "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_dag_version_id, created_at, updated_at) \
             values ('clear_cols', '{run_id}', 'manual', now(), 'success', '{{}}', '00000000-0000-4000-8000-000000000001', now(), now())"
        ),
    )
    .await;
    execute(
        pool,
        &format!(
            "insert into task_instance (id, task_id, dag_id, run_id, state, try_number, max_tries, pool, pool_slots, queue, \
                 priority_weight, operator, working_set, hostname, unixname, task_display_name, dag_version_id) \
             values (gen_random_uuid(), 'flow', 'clear_cols', '{run_id}', '{ti_state}', 1, 2, 'p1', 1, 'q1', \
                 2, '_PythonDecoratedOperator', true, '', '', 'flow', '00000000-0000-4000-8000-000000000001')"
        ),
    )
    .await;
}

/// The other writer: `sql` stays uncommitted, holding its row lock.
async fn hold(pool: &PgPool, sql: &str) -> Transaction<'static, Postgres> {
    let mut tx = pool.begin().await.expect("begin");
    sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
        .execute(&mut *tx)
        .await
        .expect(sql);
    tx
}

/// Commits `tx` once `waiters` sessions are blocked on a lock.
async fn release(pool: &PgPool, tx: Transaction<'static, Postgres>, waiters: i64) {
    for _ in 0..500 {
        let blocked: i64 = sqlx::query_scalar(
            "select count(*) from pg_stat_activity \
             where datname = current_database() and wait_event_type = 'Lock'",
        )
        .fetch_one(pool)
        .await
        .expect("activity");
        if blocked >= waiters {
            tx.commit().await.expect("commit");
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing waited for the lock");
}

async fn states(pool: &PgPool, run_id: &str) -> Vec<(Option<String>, Option<bool>)> {
    sqlx::query_as(
        "select state, working_set from task_instance where run_id = $1 order by try_number",
    )
    .bind(run_id)
    .fetch_all(pool)
    .await
    .expect("states")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn writes_act_on_the_state_a_concurrent_writer_left() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let pool = scratch.pool().clone();
    // Every case runs; what went wrong is reported together.
    let mut wrong: Vec<String> = Vec::new();
    for sql in [
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
        "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, \
             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits) \
         values ('clear_cols', true, false, 'dags-folder', '/opt/airflow/dags/clear_cols.py', \
             'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)",
        "insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated) \
         values ('00000000-0000-4000-8000-000000000001', 1, 'clear_cols', 'dags-folder', now(), now())",
    ] {
        execute(&pool, sql).await;
    }
    sqlx::query(
        "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) \
         values (gen_random_uuid(), 'clear_cols', $1::jsonb, now(), now(), 'h', \
             '00000000-0000-4000-8000-000000000001')",
    )
    .bind(DAG)
    .execute(&pool)
    .await
    .expect("serialized");

    // The task finishes while a clear of its task instances is under way.
    run(&pool, "finishes", "running").await;
    let writer = hold(
        &pool,
        "update task_instance set state = 'success' where run_id = 'finishes'",
    )
    .await;
    let body = br#"{"dag_run_id":"finishes","dry_run":false,"only_failed":false}"#;
    let (cleared, ()) = tokio::join!(
        airflow_dags::clear_task_instances("clear_cols", body, None),
        release(&pool, writer, 1)
    );
    cleared.expect("clear");
    let archived = [(Some("success".to_string()), None), (None, Some(true))];
    let found = states(&pool, "finishes").await;
    if found != archived {
        wrong.push(format!(
            "clear of task instances over a finishing task: {found:?}"
        ));
    }

    // The same through the clear of a whole run.
    run(&pool, "finishes_run", "running").await;
    let writer = hold(
        &pool,
        "update task_instance set state = 'success' where run_id = 'finishes_run'",
    )
    .await;
    let (cleared, ()) = tokio::join!(
        airflow_dags::clear_run("clear_cols", "finishes_run", br#"{"dry_run":false}"#, None),
        release(&pool, writer, 1)
    );
    cleared.expect("clear run");
    let found = states(&pool, "finishes_run").await;
    if found != archived {
        wrong.push(format!("clear of a run over a finishing task: {found:?}"));
    }

    // Two clears of the same run at once.
    run(&pool, "twice", "success").await;
    let writer = hold(
        &pool,
        "select 1 from dag_run where run_id = 'twice' for update",
    )
    .await;
    let body = br#"{"dag_run_id":"twice","dry_run":false,"only_failed":false}"#;
    let (first, second, ()) = tokio::join!(
        airflow_dags::clear_task_instances("clear_cols", body, None),
        airflow_dags::clear_task_instances("clear_cols", body, None),
        release(&pool, writer, 2)
    );
    for error in [first.err(), second.err()].into_iter().flatten() {
        wrong.push(format!("two clears at once: {error:?}"));
    }
    let found = states(&pool, "twice").await;
    if found != archived {
        wrong.push(format!("two clears at once: {found:?}"));
    }

    // A run that starts again while it is being deleted stays.
    run(&pool, "restarted", "success").await;
    let writer = hold(
        &pool,
        "update dag_run set state = 'running' where run_id = 'restarted'",
    )
    .await;
    let (deleted, ()) = tokio::join!(
        airflow_dags::delete_run("clear_cols", "restarted"),
        release(&pool, writer, 1)
    );
    let kept: i64 = sqlx::query_scalar("select count(*) from dag_run where run_id = 'restarted'")
        .fetch_one(&pool)
        .await
        .expect("count");
    if deleted.is_ok() || kept != 1 {
        wrong.push("a run that started again was deleted".to_string());
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
