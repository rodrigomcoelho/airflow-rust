//! `PATCH /api/v2/dags?dag_id_prefix_pattern=` selects like the listing: case-sensitive, with the
//! reference's range bounds. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`; the test creates and
//! drops its own scratch database.

use airflow_dags::bulk::{execute_patch_dags, parse_patch_dags_query};
use airflow_db::scratch::ScratchDatabase;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn the_prefix_is_case_sensitive_and_keeps_punctuation() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    let pool = scratch.pool();
    for sql in [
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
        "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, \
             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits) \
         select id, false, false, 'dags-folder', '/d.py', 'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false \
           from unnest(array['MyDag', 'mydag', 'other']) id",
    ] {
        sqlx::query(sql).execute(pool).await.expect(sql);
    }

    let paused = async |prefix: &str| -> Vec<String> {
        // Without `dag_id_pattern` the reference matches `%None%`, i.e. next to nothing.
        let text = format!("dag_id_pattern=~&dag_id_prefix_pattern={prefix}");
        let query = parse_patch_dags_query(&text).expect("query");
        execute_patch_dags(pool, br#"{"is_paused":true}"#, &query, None)
            .await
            .expect("patch");
        sqlx::query_scalar("update dag set is_paused = false where is_paused returning dag_id")
            .fetch_all(pool)
            .await
            .expect("paused")
    };

    assert_eq!(paused("MyD").await, ["MyDag"]);
    assert_eq!(paused("myd").await, ["mydag"]);
}
