//! Creating a run validates `conf` against a compressed `serialized_dag` row.
//! Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`.

use airflow_dags::dags_write::create_run;
use airflow_dags::{RunKind, TriggeredBy};
use airflow_db::scratch::ScratchDatabase;

/// zlib of a serialized Dag `zdag`: integer param `limit`, `default_args.start_date` 2025-01-01
/// and one task `a` with the outlet asset `out`.
const COMPRESSED: &str = "789c6550c14ec3300cfd952957a02b9b76e95770e0364d91d564c55a9a548e03822aff8e9d0d69801439f6b39fdf4b5663edbba78c299a61b37fdc18079364abde169da4e64b21edf83394c01668ca6d2433105b07ec756cd7ef0e4ffdb39cd7be1fda7968d154212f40302bed7834016764d9b88af818202b6c00e91cd24797dda513258cc8622a778dd8bd68bc33218c43abf248b8f0d57e2c210898c7373f4373682d7f2ecd9dc35125f5b940adf7d3c1c87ef2646aada7934c30e44b337a4f4f8b27e044bf57a4c2c1f3bf617991ff231661beee29ad5108b5cafb61bb5548a46fcab73f07856afd06a6af81d3";

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn params_of_a_compressed_dag_are_validated() {
    let server = std::env::var("AIRFLOW_DAGS_DSN").expect("AIRFLOW_DAGS_DSN");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The scratch pool never rewrites compressed rows, like a row written after start-up.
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
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");

    let error = create_run(
        pool,
        "zdag",
        br#"{"logical_date":null,"conf":{"limit":"many"}}"#,
        TriggeredBy::RestApi,
        RunKind::Manual,
        None,
    )
    .await
    .expect_err("invalid param");
    assert_eq!(error.status(), 400, "{}", error.body());
    assert!(error.body().contains("param limit"), "{}", error.body());
}
