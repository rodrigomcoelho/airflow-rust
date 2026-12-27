//! XCom lists of a Dag with several versions. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`;
//! the test creates and drops its own scratch database.

use airflow_api_core::ui::task_instance::xcom_entries;
use airflow_db::scratch::ScratchDatabase;
use serde_json::Value;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn task_xcoms_of_a_dag_with_two_versions_keep_the_task_display_name() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let pool = scratch.pool().clone();
    for sql in [
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
        "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, \
             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits) \
         values ('d', true, false, 'dags-folder', '/opt/airflow/dags/d.py', \
             'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)",
        "insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated) \
         select ('00000000-0000-4000-8000-00000000000' || n)::uuid, n, 'd', 'dags-folder', now(), now() \
           from generate_series(1, 2) n",
        // As serialized by Airflow 3.4.1: the display name key is `_task_display_name`.
        "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) \
         select id, 'd', '{\"__version\": 3, \"dag\": {\"dag_id\": \"d\", \"tasks\": [{\"__type\": \"operator\", \
             \"__var\": {\"task_id\": \"t\", \"_task_display_name\": \"Pretty\"}}]}}', now(), now(), \
             lpad(version_number::text, 32, '0'), id from dag_version",
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_at, updated_at) \
         values ('d', 'r1', 'manual', now(), 'success', '{}', now(), now())",
        "insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state, working_set, task_display_name, dag_version_id) \
         values ('00000000-0000-4000-8000-000000000003', 't', 'd', 'r1', 1, 'default_pool', 1, 'success', true, 'Pretty', \
             '00000000-0000-4000-8000-000000000002')",
        "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\") \
         values (gen_random_uuid(), '00000000-0000-4000-8000-000000000003', 'return_value', '1', now())",
    ] {
        sqlx::query(sql).execute(&pool).await.expect(sql);
    }

    let task = xcom_entries("d", "r1", "t", "", None)
        .await
        .expect("task instance XComs");
    let all = airflow_api_core::ui::xcoms::entries("", None)
        .await
        .expect("all XComs");
    for body in [task, all] {
        let body: Value = serde_json::from_str(&body).expect("json");
        assert_eq!(body["xcom_entries"][0]["task_display_name"], "Pretty");
    }
}
