//! DagRun serialization of the Execution API against a real schema: the consumed asset events
//! and the team of the run.
//!
//! `GET /execution/dag-runs/{dag_id}/{run_id}` (`routes/dag_runs.py:67-83`) validates the DagRun
//! ORM row, and `safe_extract_from_orm` (`datamodels/taskinstance.py:420-447`) fills an unloaded
//! `consumed_asset_events` with `[]` instead of lazy-loading it, so the route always answers an
//! empty list. The `/run` context (`routes/task_instances.py:293-326`) eager-loads it and carries
//! the real events.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. The test creates its
//! own scratch database and drops it at the end, so the configured database is never touched. It
//! owns its process (one test), so it can set the configuration variables.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::port::{RunPayload, run_task_instance};
use airflow_execution::runtime::dag_run;
use serde_json::{Value, json};
use sqlx::PgPool;

const DAG: &str = "ctx_dag";
const RUN: &str = "ctx_run";
const TI: &str = "00000000-0000-4000-8000-0000000000e1";
const HEAD_VERSION: &str = "2026-12-01";

async fn seed(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into team (name) values ('team_a') on conflict do nothing;
        insert into dag_bundle_team (dag_bundle_name, team_name) values ('dags-folder', 'team_a')
          on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('{DAG}', false, false, 'dags-folder', '/opt/airflow/dags/ctx.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                             data_interval_start, data_interval_end, start_date, end_date,
                             clear_number, conf, triggering_user_name, partition_key,
                             partition_date)
        values (424242, '{DAG}', '{RUN}', 'asset_triggered', '2026-11-19T00:00:00Z', 'running',
                '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z', '2026-11-19T01:00:00Z',
                null, null, 3, '{{"k":1}}'::jsonb, 'someone', 'pk', '2026-11-19T00:00:00Z');
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set)
        values ('{TI}'::uuid, 'consumer', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1, 'queued',
                true);
        insert into asset (id, name, uri, "group", extra, created_at, updated_at)
        values (990101, 'ctx_asset', 's3://ctx/asset', 'asset', '{{"a":1}}', now(), now());
        insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id,
                                 source_run_id, source_map_index, "timestamp", partition_key)
        values (990201, 990101, '{{"e":2}}', 'producer', 'upstream_dag', 'upstream_run', 4,
                '2026-11-18T10:30:00.123456Z', 'part-7');
        insert into asset_alias (id, name, "group") values (990102, 'ctx_alias', 'asset');
        insert into asset_alias_asset_event (alias_id, event_id) values (990102, 990201);
        insert into dagrun_asset_event (dag_run_id, event_id) values (424242, 990201);
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");
}

fn consumed() -> Value {
    json!([{
        "asset": {"name": "ctx_asset", "uri": "s3://ctx/asset", "extra": {"a": 1}},
        "extra": {"e": 2},
        "source_task_id": "producer",
        "source_dag_id": "upstream_dag",
        "source_run_id": "upstream_run",
        "source_map_index": 4,
        "source_aliases": [{"name": "ctx_alias"}],
        "timestamp": "2026-11-18T10:30:00.123456Z",
        "partition_key": "part-7",
    }])
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn dag_run_reads_and_run_context_serialize_events_and_team() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    seed(pool).await;
    // SAFETY: single test in this process, set before the multi-team lookup runs.
    unsafe { std::env::set_var("AIRFLOW__CORE__MULTI_TEAM", "true") };

    // The DagRun route never loads the association: `safe_extract_from_orm` answers [].
    let body = dag_run(pool, DAG, RUN).await.expect("dag run");
    assert_eq!(
        body,
        json!({
            "dag_id": DAG,
            "run_id": RUN,
            "logical_date": "2026-11-19T00:00:00Z",
            "data_interval_start": "2026-11-19T00:00:00Z",
            "data_interval_end": "2026-11-19T01:00:00Z",
            "run_after": "2026-11-19T00:00:00Z",
            "start_date": null,
            "end_date": null,
            "clear_number": 3,
            "run_type": "asset_triggered",
            "state": "running",
            "conf": {"k": 1},
            "triggering_user_name": "someone",
            "consumed_asset_events": [],
            "partition_key": "pk",
            "partition_date": "2026-11-19T00:00:00Z",
            // The route's plain select never loads the note relationship.
            "note": null,
            "team_name": "team_a",
        })
    );

    // The /run context eager-loads the association and carries the real events.
    let context = run_task_instance(
        pool,
        TI,
        "execution",
        &RunPayload {
            state: "running".to_string(),
            hostname: "test".to_string(),
            unixname: "test".to_string(),
            pid: 42,
            start_date: None,
        },
        None,
        HEAD_VERSION,
    )
    .await
    .expect("run context");
    let context: Value = serde_json::from_str(&context.body).expect("context json");
    assert_eq!(context["dag_run"]["consumed_asset_events"], consumed());
    assert_eq!(context["dag_run"]["team_name"], json!("team_a"));
}
