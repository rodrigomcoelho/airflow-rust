//! Clear requests never treat an unreadable compressed `serialized_dag` row as an empty Dag.
//! Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`; the test creates and drops its own scratch
//! database, so the configured installation is never touched.

use std::io::Write;

use airflow_db::scratch::ScratchDatabase;
use flate2::Compression;
use flate2::write::ZlibEncoder;

fn compress(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes).expect("compress");
    encoder.finish().expect("finish")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn unreadable_serialized_dag_proxies_and_errors_without_touching_tis() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let pool = scratch.pool().clone();
    sqlx::query("truncate dag cascade")
        .execute(&pool)
        .await
        .expect("truncate");
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
    )
    .execute(&pool)
    .await
    .expect("bundle");
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('clear_bad', true, false, 'dags-folder', '/opt/airflow/dags/clear_bad.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)
        "#,
    )
    .execute(&pool)
    .await
    .expect("dag");
    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ('00000000-0000-4000-8000-000000000001'::uuid, 1, 'clear_bad', 'dags-folder',
                null, null, now(), now())
        "#,
    )
    .execute(&pool)
    .await
    .expect("version");
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ('00000000-0000-4000-8000-000000000002'::uuid, 'clear_bad', 'null'::jsonb,
                'not zlib'::bytea, now(), now(), '0123456789abcdef0123456789abcdef',
                '00000000-0000-4000-8000-000000000001'::uuid)
        "#,
    )
    .execute(&pool)
    .await
    .expect("serialized");
    sqlx::query(
        r#"
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                             created_dag_version_id, conf)
        values (nextval('dag_run_id_seq'), 'clear_bad', 'r1', 'manual', now(), 'success', now(),
                '00000000-0000-4000-8000-000000000001'::uuid, '{}'::jsonb)
        "#,
    )
    .execute(&pool)
    .await
    .expect("run");
    sqlx::query(
        r#"
        insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                   state, working_set, dag_version_id)
        values ('00000000-0000-4000-8000-000000000003'::uuid, 'a', 'clear_bad', 'r1', 1,
                'default_pool', 1, 'success', true,
                '00000000-0000-4000-8000-000000000001'::uuid)
        "#,
    )
    .execute(&pool)
    .await
    .expect("ti");

    assert!(
        airflow_dags::clear_run_needs_proxy("clear_bad", "r1", br#"{"dry_run":false}"#)
            .await
            .expect("predicate")
    );
    assert!(
        airflow_dags::clear_run_needs_proxy("clear_bad", "r1", br#"{"dry_run":true}"#)
            .await
            .expect("dry-run predicate")
    );
    let error = airflow_dags::clear_run("clear_bad", "r1", br#"{"dry_run":false}"#, None)
        .await
        .expect_err("transaction must fail");
    assert_eq!(error.status(), 500);
    assert!(error.body().contains("unavailable"), "{}", error.body());

    assert!(
        airflow_dags::bulk_clear_needs_proxy(
            "clear_bad",
            br#"{"dag_runs":[{"dag_run_id":"r1"}],"dry_run":false}"#
        )
        .await
        .expect("bulk predicate")
    );
    let error = airflow_dags::bulk_clear(
        "clear_bad",
        br#"{"dag_runs":[{"dag_run_id":"r1"}],"dry_run":false}"#,
        None,
    )
    .await
    .expect_err("bulk transaction must fail");
    assert_eq!(error.status(), 500);

    assert!(
        airflow_dags::clear_partitions_needs_proxy(
            "clear_bad",
            br#"{"run_id":"r1","clear_task_instances":true,"dry_run":false}"#
        )
        .await
        .expect("partitions predicate")
    );
    let error = airflow_dags::clear_partitions(
        "clear_bad",
        br#"{"run_id":"r1","clear_task_instances":true,"dry_run":false}"#,
    )
    .await
    .expect_err("partitions transaction must fail");
    assert_eq!(error.status(), 500);

    let ti: (Option<String>, bool) = sqlx::query_as(
        "select state, working_set from task_instance where id = '00000000-0000-4000-8000-000000000003'::uuid",
    )
    .fetch_one(&pool)
    .await
    .expect("ti state");
    assert_eq!(ti, (Some("success".to_string()), true));
    let run_state: Option<String> = sqlx::query_scalar(
        "select state from dag_run where dag_id = 'clear_bad' and run_id = 'r1'",
    )
    .fetch_one(&pool)
    .await
    .expect("run state");
    assert_eq!(run_state.as_deref(), Some("success"));

    // Valid compressed rows decode for the version diff through the same decoder; unreadable
    // ones answer the native `serialized_dag_decode_failed` unavailable body.
    sqlx::query("truncate dag cascade")
        .execute(&pool)
        .await
        .expect("truncate");
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('diff_bad', true, false, 'dags-folder', '/opt/airflow/dags/diff_bad.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)
        "#,
    )
    .execute(&pool)
    .await
    .expect("dag");
    let doc = br#"{"__version": 3, "dag": {"dag_id": "diff_bad", "tasks": []}}"#;
    for (number, compressed) in [(1, Some(compress(doc))), (2, Some(compress(doc)))] {
        let version_id = format!("00000000-0000-4000-8000-00000000020{number}");
        let serialized_id = format!("00000000-0000-4000-8000-00000000030{number}");
        sqlx::query(
            "insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, \
                                      version_data, created_at, last_updated) \
             values ($1::uuid, $2, 'diff_bad', 'dags-folder', null, null, now(), now())",
        )
        .bind(&version_id)
        .bind(number)
        .execute(&pool)
        .await
        .expect("version");
        sqlx::query(
            "insert into serialized_dag (id, dag_id, data, data_compressed, created_at, \
                                         last_updated, dag_hash, dag_version_id) \
             values ($1::uuid, 'diff_bad', 'null'::jsonb, $2, now(), now(), $3, $4::uuid)",
        )
        .bind(&serialized_id)
        .bind(compressed)
        .bind(format!("{number:032x}"))
        .bind(&version_id)
        .execute(&pool)
        .await
        .expect("serialized");
    }
    let body = airflow_dags::diff("diff_bad", 1, 2, airflow_dags::DEFAULT_MAX_CHANGES, false)
        .await
        .expect("diff");
    assert!(body.contains("\"mode\":\"observed_state\""), "{body}");
    sqlx::query(
        "update serialized_dag set data_compressed = 'not zlib'::bytea \
          where id = '00000000-0000-4000-8000-000000000302'::uuid",
    )
    .execute(&pool)
    .await
    .expect("corrupt");
    let body = airflow_dags::diff("diff_bad", 1, 2, airflow_dags::DEFAULT_MAX_CHANGES, false)
        .await
        .expect("diff");
    assert!(body.contains("serialized_dag_decode_failed"), "{body}");
    println!(
        "clear_api: corrupt compressed row answered natively without TI damage; diff decoder shared"
    );
}
