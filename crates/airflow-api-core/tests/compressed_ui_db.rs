//! The UI grid, structure, calendar and dependency views answer the same for a compressed
//! `serialized_dag` row as for a plain one. Needs a PostgreSQL server in `AIRFLOW_UI_DSN`; the
//! test creates and drops its own scratch database.

use std::io::Write;

use airflow_api_core::ui::calendar::calendar;
use airflow_api_core::ui::dependencies::{DependenciesQuery, dependencies};
use airflow_api_core::ui::grid::{GridQuery, grid_structure};
use airflow_api_core::ui::structure::{StructureQuery, structure_data};
use airflow_db::scratch::ScratchDatabase;
use flate2::Compression;
use flate2::write::ZlibEncoder;
use serde_json::{Value, json};
use sqlx::PgPool;

const SEED: &str = r#"
insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                 partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                 has_task_concurrency_limits)
values ('ui_parity_states', false, false, 'dags-folder', '/opt/airflow/dags/ui_parity_states.py',
        'airflow.timetables.trigger.CronTriggerTimetable', '[]', 16, 0, false);
insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
values ('00000000-0000-4000-8000-000000000001', 1, 'ui_parity_states', 'dags-folder', now(), now()),
       ('00000000-0000-4000-8000-000000000002', 2, 'ui_parity_states', 'dags-folder', now(), now());
insert into dag_run (id, dag_id, run_id, run_type, run_after, logical_date, state,
                     created_dag_version_id)
values (nextval('dag_run_id_seq'), 'ui_parity_states', 'r1', 'manual', now(), now(), 'success',
        '00000000-0000-4000-8000-000000000001');
insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state,
                           working_set, dag_version_id)
values ('00000000-0000-4000-8000-000000000003', 'only_v1', 'ui_parity_states', 'r1', 1,
        'default_pool', 1, 'success', true, '00000000-0000-4000-8000-000000000001');
insert into asset (id, name, uri, "group", extra, created_at, updated_at)
values (1, 'in', 's3://in', 'asset', '{}', now(), now());
insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at)
values (1, 'ui_parity_states', now(), now());
"#;

/// The real serialized Dag of the structure parity test, with one dependency; version 1 has a
/// task that version 2 dropped.
fn document(version: i32) -> Value {
    let mut dag: Value =
        serde_json::from_str(include_str!("fixtures/ui_parity_states.dag.json")).expect("fixture");
    dag["dag_dependencies"] = json!([{"source": "ui_parity_states", "target": "other",
        "dependency_type": "trigger", "dependency_id": "t", "label": "t"}]);
    if version == 1 {
        dag["tasks"].as_array_mut().expect("tasks").push(json!(
            {"__type": "operator", "__var": {"task_id": "only_v1", "task_type": "EmptyOperator"}}
        ));
        dag["task_group"]["children"]["only_v1"] = json!(["operator", "only_v1"]);
    }
    json!({"__version": 3, "dag": dag})
}

async fn views(pool: &PgPool) -> Vec<String> {
    let dag_id = "ui_parity_states";
    let grid = grid_structure(pool, dag_id, &GridQuery::parse("limit=10").expect("query"))
        .await
        .expect("grid");
    let mut views = vec![serde_json::to_string(&grid).expect("json")];
    for version_number in [None, Some(1)] {
        let query = StructureQuery {
            version_number,
            ..StructureQuery::default()
        };
        let structure = structure_data(pool, dag_id, &query)
            .await
            .expect("structure");
        views.push(serde_json::to_string(&structure).expect("json"));
    }
    let runs = calendar(dag_id, "").await.expect("calendar");
    views.push(serde_json::to_string(&runs).expect("json"));
    for query in ["", "dependency_type=data&node_id=asset:1"] {
        let query = DependenciesQuery::parse(query).expect("query");
        let graph = dependencies(&query, None).await.expect("dependencies");
        views.push(serde_json::to_string(&graph).expect("json"));
    }
    views
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_UI_DSN"]
async fn views_of_a_compressed_dag_match_the_plain_one() {
    let server = std::env::var("AIRFLOW_UI_DSN").expect("AIRFLOW_UI_DSN");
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
        .bind(document(version))
        .bind(format!("{version:032x}"))
        .execute(pool)
        .await
        .expect("serialized");
    }
    let plain = views(pool).await;
    assert!(plain[0].contains("only_v1"), "{}", plain[0]);
    assert!(plain[4].contains("other"), "{}", plain[4]);
    assert!(plain[5].contains("task:ui_parity_states"), "{}", plain[5]);

    for version in [1, 2] {
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(document(version).to_string().as_bytes())
            .expect("compress");
        sqlx::query(
            "update serialized_dag set data = 'null'::jsonb, data_compressed = $2 \
             where dag_version_id = $1::uuid",
        )
        .bind(format!("00000000-0000-4000-8000-00000000000{version}"))
        .bind(encoder.finish().expect("finish"))
        .execute(pool)
        .await
        .expect("compress row");
    }
    assert_eq!(views(pool).await, plain);
}
