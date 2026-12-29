//! Bulk delete of mapped and loop task instances. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`;
//! the test creates and drops its own scratch database.

use std::collections::HashMap;

use airflow_dags::bulk::{execute_bulk_task_instances, parse_bulk_task_instances};
use airflow_db::scratch::ScratchDatabase;

/// A mapped `m` and a loop group `body` (task `body.step`), serialized by Airflow 3.4.1.
const DAG: &str = include_str!("fixtures/bulk_regions.json");

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn bulk_delete_matches_mapped_rows_and_refuses_loop_rows() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    let pool = scratch.pool().clone();
    for sql in [
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
        "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, \
             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits) \
         values ('bulk_regions', true, false, 'dags-folder', '/opt/airflow/dags/bulk_regions.py', \
             'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)",
        "insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated) \
         values ('00000000-0000-4000-8000-000000000001', 1, 'bulk_regions', 'dags-folder', now(), now())",
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_at, updated_at) \
         values ('bulk_regions', 'r1', 'manual', now(), 'success', '{}', now(), now())",
        // `m`'s own expansion region and the first pass of the loop.
        "insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path, resumes_from_index, slot_key, created_at) \
         select id::uuid, 'bulk_regions', 'r1', node, id::uuid, ''::bytea, 0, decode(key, 'hex'), now() \
           from (values ('00000000-0000-4000-8000-0000000000a1', 'm', 'a1'), \
                        ('00000000-0000-4000-8000-0000000000b1', 'body', 'b1')) r(id, node, key)",
        "insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state, working_set, region_id, region_index, dag_version_id) \
         select gen_random_uuid(), task, 'bulk_regions', 'r1', 1, 'default_pool', 1, 'success', true, region::uuid, n, \
             '00000000-0000-4000-8000-000000000001' \
           from (values ('m', '00000000-0000-4000-8000-0000000000a1', 0), \
                        ('m', '00000000-0000-4000-8000-0000000000a1', 1), \
                        ('body.step', '00000000-0000-4000-8000-0000000000b1', 0), \
                        ('body.step', '00000000-0000-4000-8000-0000000000b1', 1)) t(task, region, n)",
    ] {
        sqlx::query(sql).execute(&pool).await.expect(sql);
    }
    sqlx::query(
        "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) \
         values ('00000000-0000-4000-8000-000000000002', 'bulk_regions', $1::jsonb, now(), now(), \
             '0123456789abcdef0123456789abcdef', '00000000-0000-4000-8000-000000000001')",
    )
    .bind(DAG)
    .execute(&pool)
    .await
    .expect("serialized");

    // One connection: a read on the pool while the request's transaction is open would time out.
    let one = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(5))
        .connect_with((*pool.connect_options()).clone())
        .await
        .expect("one-connection pool");
    let missing = airflow_dags::task_instance_patch::patch(
        &one,
        "bulk_regions",
        "r1",
        "nope",
        br#"{"note":"x"}"#,
        None,
        None,
        None,
        None,
        None,
        false,
    )
    .await
    .expect_err("unknown task");
    assert_eq!(missing.status(), 404, "{missing:?}");

    let authorized = HashMap::from([(("bulk_regions".to_string(), "DELETE".to_string()), true)]);
    let delete = async |entity: &str| {
        let body = format!(r#"{{"actions":[{{"action":"delete","entities":[{entity}]}}]}}"#);
        let actions = parse_bulk_task_instances(body.as_bytes()).expect("body");
        let envelope =
            execute_bulk_task_instances(&one, "bulk_regions", "r1", &actions, None, &authorized)
                .await
                .expect("bulk");
        envelope.delete.expect("delete")
    };
    let count = async |task: &str| -> i64 {
        sqlx::query_scalar("select count(*) from task_instance where task_id = $1")
            .bind(task)
            .fetch_one(&pool)
            .await
            .expect("count")
    };

    // Every loop row, or one of them: the reference wants region coordinates.
    for entity in [
        r#""body.step""#,
        r#"{"task_id":"body.step","map_index":-1}"#,
    ] {
        let result = delete(entity).await;
        assert_eq!(count("body.step").await, 2, "{entity}");
        assert_eq!(result.errors.len(), 1, "{entity}: {result:?}");
        assert_eq!(result.errors[0].status_code, Some(409), "{entity}");
    }
    // "All map indexes" reads dag x run x task over every such entity: `body.step` of run r2
    // makes the loop rows of r1 part of the batch, and nothing in it is deleted.
    let result = delete(r#""m",{"task_id":"body.step","dag_run_id":"r2"}"#).await;
    assert_eq!(count("m").await, 2, "{result:?}");
    assert_eq!(result.errors.len(), 1, "{result:?}");
    assert_eq!(result.errors[0].status_code, Some(409));

    let result = delete(r#"{"task_id":"m","map_index":1}"#).await;
    assert_eq!(result.success, ["bulk_regions.r1.m[1]"], "{result:?}");
    assert_eq!(count("m").await, 1);

    let authorized = HashMap::from([(("bulk_regions".to_string(), "PUT".to_string()), true)]);
    let body = br#"{"actions":[{"action":"update","entities":[{"task_id":"m","note":"n"},
        {"task_id":"body.step","dag_run_id":"r2","note":"n"}]}]}"#;
    let actions = parse_bulk_task_instances(body).expect("body");
    let envelope =
        execute_bulk_task_instances(&pool, "bulk_regions", "r1", &actions, None, &authorized)
            .await
            .expect("bulk");
    let errors = envelope.update.expect("update").errors;
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].status_code, Some(409), "{errors:?}");
}
