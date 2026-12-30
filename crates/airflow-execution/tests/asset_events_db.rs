//! `GET /execution/asset-events/*` against a real schema: each event carries its own consumers.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. The test creates its
//! own scratch database and drops it at the end, so the configured database is never touched.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::events::{Query, by_asset};
use serde_json::json;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn each_event_lists_the_runs_that_consumed_it() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    sqlx::raw_sql(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('consumer', false, false, 'dags-folder', '/opt/airflow/dags/c.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state)
        values (1, 'consumer', 'first', 'asset_triggered', '2026-11-19T00:00:00Z', 'success'),
               (2, 'consumer', 'second', 'asset_triggered', '2026-11-19T01:00:00Z', 'success');
        insert into asset (id, name, uri, "group", extra, created_at, updated_at)
        values (1, 'a', 's3://a', 'asset', '{}', now(), now());
        insert into asset_event (id, asset_id, extra, source_map_index, "timestamp")
        values (10, 1, '{}', -1, '2026-11-18T01:00:00Z'),
               (11, 1, '{}', -1, '2026-11-18T02:00:00Z'),
               (12, 1, '{}', -1, '2026-11-18T03:00:00Z');
        insert into dagrun_asset_event (dag_run_id, event_id) values (2, 10), (1, 10), (2, 12);
        "#,
    )
    .execute(pool)
    .await
    .expect("seed");

    let body = by_asset(pool, Some("a"), Some("s3://a"), &Query::default())
        .await
        .expect("events");
    let consumers: Vec<Vec<&str>> = body["asset_events"]
        .as_array()
        .expect("list")
        .iter()
        .map(|event| {
            let runs = event["created_dagruns"].as_array().expect("runs");
            runs.iter()
                .filter_map(|run| run["run_id"].as_str())
                .collect()
        })
        .collect();
    assert_eq!(consumers, [vec!["first", "second"], vec![], vec!["second"]]);
    assert_eq!(body["asset_events"][0]["id"], json!(10));
}
