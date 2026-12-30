//! Clear, task group filters and task group lookups answer the same for a compressed
//! `serialized_dag` row as for a plain one. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`; the
//! test creates and drops its own scratch database.

use std::io::Write;

use airflow_db::scratch::ScratchDatabase;
use flate2::Compression;
use flate2::write::ZlibEncoder;
use serde_json::{Value, json};
use sqlx::PgPool;

const DAG: &str = "ui_parity_states";

// The run is pinned to version 1 (it has a bundle version); version 2 is the latest.
const SEED: &str = r#"
insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                 partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                 has_task_concurrency_limits)
values ('ui_parity_states', true, false, 'dags-folder', '/opt/airflow/dags/ui_parity_states.py',
        'airflow.timetables.trigger.CronTriggerTimetable', '[]', 16, 0, false);
insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, created_at,
                         last_updated)
values ('00000000-0000-4000-8000-000000000001', 1, 'ui_parity_states', 'dags-folder', 'a',
        now(), now()),
       ('00000000-0000-4000-8000-000000000002', 2, 'ui_parity_states', 'dags-folder', 'b',
        now(), now());
insert into dag_run (id, dag_id, run_id, run_type, run_after, logical_date, state, bundle_version,
                     created_dag_version_id)
values (nextval('dag_run_id_seq'), 'ui_parity_states', 'r1', 'manual', '2026-01-01', '2026-01-01',
        'success', 'a', '00000000-0000-4000-8000-000000000001');
insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state,
                           working_set, dag_version_id, task_display_name, priority_weight)
values ('00000000-0000-4000-8000-000000000003', 'state_success', 'ui_parity_states', 'r1', 1,
        'default_pool', 1, 'success', true, '00000000-0000-4000-8000-000000000001', 'state_success', 1),
       ('00000000-0000-4000-8000-000000000004', 'group_a.group_first', 'ui_parity_states', 'r1', 1,
        'default_pool', 1, 'success', true, '00000000-0000-4000-8000-000000000001', 'group_first', 1);
"#;

/// A real serialized Dag (the structure parity fixture of the API crate).
fn document() -> Value {
    let dag: Value = serde_json::from_str(include_str!(
        "../../airflow-api-core/tests/fixtures/ui_parity_states.dag.json"
    ))
    .expect("fixture");
    json!({"__version": 3, "dag": dag})
}

async fn answers(pool: &PgPool) -> Vec<String> {
    let params = airflow_dags::parse_ti_list_params("task_group_id=group_a").expect("params");
    let filtered = airflow_dags::task_instances::task_instances(pool, DAG, "r1", &params)
        .await
        .expect("task group filter");
    let latest = airflow_dags::task_instances::task_group_task_ids(DAG, "group_a")
        .await
        .expect("latest Dag");
    let cleared = airflow_dags::clear::clear(
        pool,
        DAG,
        br#"{"dry_run":true,"only_failed":false,"dag_run_id":"r1","task_ids":["state_success"]}"#,
        None,
    )
    .await
    .expect("clear task instances");
    let run = br#"{"dry_run":true}"#;
    let proxied = airflow_dags::clear_run_needs_proxy(DAG, "r1", run)
        .await
        .expect("proxy predicate");
    let run_cleared = airflow_dags::clear_run(DAG, "r1", run, None)
        .await
        .expect("clear run");
    vec![
        filtered.to_json(),
        format!("{latest:?}"),
        cleared,
        proxied.to_string(),
        run_cleared,
    ]
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn a_compressed_dag_answers_like_a_plain_one() {
    let server = std::env::var("AIRFLOW_DAGS_DSN").expect("AIRFLOW_DAGS_DSN");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test also connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let pool = scratch.pool();
    sqlx::raw_sql(SEED).execute(pool).await.expect("seed");
    for version in [1, 2] {
        sqlx::query(
            "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, \
                                         dag_version_id) \
             values ($1::uuid, 'ui_parity_states', $2, now(), now(), $3, $1::uuid)",
        )
        .bind(format!("00000000-0000-4000-8000-00000000000{version}"))
        .bind(document())
        .bind(format!("{version:032x}"))
        .execute(pool)
        .await
        .expect("serialized");
    }
    let plain = answers(pool).await;
    assert!(plain[0].contains("group_a.group_first"), "{}", plain[0]);
    assert!(plain[2].contains("state_success"), "{}", plain[2]);

    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(document().to_string().as_bytes())
        .expect("compress");
    sqlx::query("update serialized_dag set data = 'null'::jsonb, data_compressed = $1")
        .bind(encoder.finish().expect("finish"))
        .execute(pool)
        .await
        .expect("compress rows");
    assert_eq!(answers(pool).await, plain);
}
