//! A task instance that has a trigger is answered with it and with the triggerer's job
//! (`TaskInstanceResponse.trigger` / `triggerer_job`). Needs a PostgreSQL server in
//! `AIRFLOW_DAGS_DSN`; the test creates and drops its own scratch database.

use airflow_db::scratch::ScratchDatabase;
use serde_json::json;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn a_deferred_task_instance_carries_its_trigger_and_triggerer_job() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    let pool = scratch.pool();
    for sql in [
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
        "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, \
             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits) \
         values ('d', false, false, 'dags-folder', '/d.py', 'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)",
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_at, updated_at) \
         values ('d', 'r1', 'manual', now(), 'running', '{}', now(), now())",
        "insert into job (id, job_type, state, latest_heartbeat, start_date, hostname, unixname) \
         values (7, 'TriggererJob', 'running', '2026-01-02T03:04:05Z', '2026-01-02T03:00:00Z', 'host', 'airflow')",
        "insert into trigger (id, classpath, kwargs, created_date, triggerer_id, queue) \
         values (3, 'p.T', '{\"secret\": 1}', '2026-01-02T03:04:05.5Z', 7, 'q')",
        "insert into task_instance (id, task_id, dag_id, run_id, state, trigger_id, try_number, max_tries, pool, \
             pool_slots, queue, priority_weight, working_set, hostname, unixname, task_display_name) \
         values (gen_random_uuid(), 't', 'd', 'r1', 'deferred', 3, 1, 0, 'default_pool', 1, 'default', 1, true, '', '', 't')",
    ] {
        sqlx::query(sql).execute(pool).await.expect(sql);
    }

    let instance = airflow_dags::task_instances::task_instance(pool, "d", "r1", "t", None, None)
        .await
        .expect("read")
        .expect("row");

    assert_eq!(
        instance.trigger.expect("trigger"),
        json!({"id": 3, "classpath": "p.T", "kwargs": "{}",
               "created_date": "2026-01-02T03:04:05.500000Z", "queue": "q", "triggerer_id": 7})
    );
    assert_eq!(
        instance.triggerer_job.expect("job"),
        json!({"id": 7, "dag_id": null, "state": "running", "job_type": "TriggererJob",
               "start_date": "2026-01-02T03:00:00Z", "end_date": null,
               "latest_heartbeat": "2026-01-02T03:04:05Z", "executor_class": null,
               "hostname": "host", "unixname": "airflow", "team_names": [], "bundle_names": null,
               "dag_display_name": null})
    );
}
