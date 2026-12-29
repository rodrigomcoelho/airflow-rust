//! The Execution API reads a compressed `serialized_dag` row.
//! Needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::{TriggerPayload, inactive_assets, trigger};
use serde_json::json;

/// zlib of a serialized Dag `zdag`: integer param `limit`, `default_args.start_date` 2025-01-01
/// and one task `a` with the outlet asset `out`.
const COMPRESSED: &str = "789c6550c14ec3300cfd952957a02b9b76e95770e0364d91d564c55a9a548e03822aff8e9d0d69801439f6b39fdf4b5663edbba78c299a61b37fdc18079364abde169da4e64b21edf83394c01668ca6d2433105b07ec756cd7ef0e4ffdb39cd7be1fda7968d154212f40302bed7834016764d9b88af818202b6c00e91cd24797dda513258cc8622a778dd8bd68bc33218c43abf248b8f0d57e2c210898c7373f4373682d7f2ecd9dc35125f5b940adf7d3c1c87ef2646aada7934c30e44b337a4f4f8b27e044bf57a4c2c1f3bf617991ff231661beee29ad5108b5cafb61bb5548a46fcab73f07856afd06a6af81d3";

const TI: &str = "00000000-0000-4000-8000-000000000003";

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn trigger_and_inlet_check_read_a_compressed_dag() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN").expect("AIRFLOW_EXECUTION_DSN");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('zdag', true, false, 'dags-folder', '/opt/airflow/dags/zdag.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
        values ('00000000-0000-4000-8000-000000000001', 1, 'zdag', 'dags-folder', now(), now());
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ('00000000-0000-4000-8000-000000000002', 'zdag', 'null'::jsonb,
                decode('{COMPRESSED}', 'hex'), now(), now(), '0123456789abcdef0123456789abcdef',
                '00000000-0000-4000-8000-000000000001');
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, created_dag_version_id)
        values (nextval('dag_run_id_seq'), 'zdag', 'r1', 'manual', now(), 'running',
                '00000000-0000-4000-8000-000000000001');
        insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                   state, working_set, dag_version_id)
        values ('{TI}', 'a', 'zdag', 'r1', 1, 'default_pool', 1, 'running', true,
                '00000000-0000-4000-8000-000000000001');
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");

    let assets = inactive_assets(pool, TI).await.expect("inlets and outlets");
    assert_eq!(
        assets,
        json!({"inactive_assets": [{"name": "out", "uri": "s3://out", "type": "Asset"}]})
    );

    let payload: TriggerPayload =
        serde_json::from_value(json!({"logical_date": "2020-01-01T00:00:00Z"})).expect("payload");
    let error = trigger(pool, "zdag", "r2", &payload, None)
        .await
        .expect_err("before start_date");
    assert!(format!("{error:?}").contains("start_date"), "{error:?}");
}
