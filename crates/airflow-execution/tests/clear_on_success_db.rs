//! `[state_store] clear_on_success` of `PATCH /state` against a real schema.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. The test creates
//! its own scratch database and drops it at the end, so the configured database is never touched.
//! It owns its whole process (one test), so it can set the configuration variable.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::port::update_state;
use serde_json::json;
use sqlx::PgPool;

const DAG: &str = "clear_dag";
const RUN: &str = "clear_run";
const HEAD_VERSION: &str = "2026-12-01";
const SUCCESS_TI: &str = "00000000-0000-4000-8000-0000000000c1";
const CLEARED_TI: &str = "00000000-0000-4000-8000-0000000000c2";
const FAILED_TI: &str = "00000000-0000-4000-8000-0000000000c3";
const CUSTOM_TI: &str = "00000000-0000-4000-8000-0000000000c4";

async fn seed(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('{DAG}', false, false, 'dags-folder', '/opt/airflow/dags/clear.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
        values (nextval('dag_run_id_seq'), '{DAG}', '{RUN}', 'manual', now(), 'running',
                '2026-11-19T00:00:00Z', '{{}}'::jsonb);
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, hostname, pid, start_date)
        values ('{SUCCESS_TI}'::uuid, 'kept', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1,
                'running', true, 'test', 42, now()),
               ('{CLEARED_TI}'::uuid, 'cleared', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1,
                'running', true, 'test', 42, now()),
               ('{FAILED_TI}'::uuid, 'failed', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1,
                'running', true, 'test', 42, now()),
               ('{CUSTOM_TI}'::uuid, 'custom', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1,
                'running', true, 'test', 42, now());
        insert into task_state_store (dag_run_id, dag_id, run_id, task_id, region_id,
                                      region_index, key, value, updated_at)
        select dr.id, ti.dag_id, ti.run_id, ti.task_id,
               '00000000-0000-0000-0000-000000000000'::uuid, -1, k.key, '"v"', now()
          from dag_run dr
          join task_instance ti on ti.run_id = dr.run_id and ti.dag_id = dr.dag_id
          cross join (values ('first'), ('second')) as k(key)
         where dr.run_id = '{RUN}' and ti.id in ('{SUCCESS_TI}'::uuid, '{CLEARED_TI}'::uuid,
                                                 '{FAILED_TI}'::uuid, '{CUSTOM_TI}'::uuid);
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");
}

fn success_body() -> serde_json::Value {
    json!({"state": "success", "end_date": "2026-11-19T12:00:00Z", "task_outlets": [],
           "outlet_events": []})
}

async fn count_for(pool: &PgPool, ti: &str) -> i64 {
    let task: String = sqlx::query_scalar("select task_id from task_instance where id = $1::uuid")
        .bind(ti)
        .fetch_one(pool)
        .await
        .expect("task");
    sqlx::query_scalar("select count(*) from task_state_store where task_id = $1")
        .bind(task)
        .fetch_one(pool)
        .await
        .expect("count")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn success_clears_the_task_state_store_when_configured() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    seed(pool).await;

    // The default keeps the keys after a success.
    update_state(pool, SUCCESS_TI, "execution", &success_body(), HEAD_VERSION)
        .await
        .expect("success");
    assert_eq!(count_for(pool, SUCCESS_TI).await, 2);

    // `[state_store] clear_on_success` deletes this attempt's keys, and only on success.
    // SAFETY: single test in this process, called before any concurrent code reads the value.
    unsafe { std::env::set_var("AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS", "true") };
    update_state(pool, CLEARED_TI, "execution", &success_body(), HEAD_VERSION)
        .await
        .expect("cleared success");
    assert_eq!(count_for(pool, CLEARED_TI).await, 0);
    assert_eq!(count_for(pool, SUCCESS_TI).await, 2);
    update_state(
        pool,
        FAILED_TI,
        "execution",
        &json!({"state": "failed", "end_date": "2026-11-19T12:00:00Z"}),
        HEAD_VERSION,
    )
    .await
    .expect("failure");
    assert_eq!(count_for(pool, FAILED_TI).await, 2);

    // A custom backend keeps its keys elsewhere (it is user code): the metastore rows stay.
    unsafe { std::env::set_var("AIRFLOW__STATE_STORE__BACKEND", "my.backend.StateStore") };
    update_state(pool, CUSTOM_TI, "execution", &success_body(), HEAD_VERSION)
        .await
        .expect("custom backend success");
    assert_eq!(count_for(pool, CUSTOM_TI).await, 2);
}
