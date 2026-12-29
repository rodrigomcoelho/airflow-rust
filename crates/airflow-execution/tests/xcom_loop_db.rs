//! XCom reads of a task inside a loop, against a real schema.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. The test creates its
//! own scratch database and drops it at the end, so the configured database is never touched.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::{ExecutionError, get_xcom};

const TI: &str = "00000000-0000-4000-8000-0000000000f1";
const REGION: &str = "00000000-0000-4000-8000-0000000000f2";

/// A loop's region is top-level too, but belongs to the loop's node, not to the task: the read
/// must be refused, not answered "not found".
#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn a_top_level_loop_region_is_refused() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('looped', false, false, 'dags-folder', '/opt/airflow/dags/l.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
        values (1, 'looped', 'run', 'manual', now(), 'running', now());
        insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path, created_at)
        values ('{REGION}', 'looped', 'run', 'body', '{REGION}', ''::bytea, now());
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, region_id, region_index)
        values ('{TI}', 'step', 'looped', 'run', 1, 0, 'default_pool', 1, 'running', true,
                '{REGION}', 0);
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");

    for include_prior_dates in [false, true] {
        let error = get_xcom(
            pool,
            TI,
            "looped",
            "run",
            "step",
            "return_value",
            -1,
            include_prior_dates,
            None,
            false,
            false,
        )
        .await
        .expect_err("refused");
        assert!(matches!(error, ExecutionError::NotPorted(_)), "{error:?}");
    }
}
