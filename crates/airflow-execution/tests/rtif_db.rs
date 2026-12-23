//! `PUT /rtif` against a real schema: the live-attempt answer and the pruning of old records.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. The test creates
//! its own scratch database and drops it at the end, so the configured database is never touched.
//! It owns its whole process (one test), so it can change the pruning configuration.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::rtif;
use serde_json::json;
use sqlx::PgPool;

const DAG: &str = "rtif_dag";
const TASK: &str = "rtif_task";
const HEAD_VERSION: &str = "2026-12-01";
/// run_5's live attempt (the most recent run): the caller of the route.
const LIVE: &str = "00000000-0000-4000-8000-000000000107";
/// run_3's third attempt, archived (working_set null).
const ARCHIVED: &str = "00000000-0000-4000-9000-000000000105";
/// run_2's attempt, re-inserted for the N = 0 case.
const RUN2: &str = "00000000-0000-4000-8000-000000000102";

async fn seed(pool: &PgPool) {
    let mut sql = String::from(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('RTIF_DAG', false, false, 'dags-folder', '/opt/airflow/dags/rtif.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        "#,
    )
    .replace("RTIF_DAG", DAG);
    // Five runs, oldest first; run_after orders them for the pruning query.
    for run in 1..=5 {
        sql.push_str(&format!(
            r#"
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
            values (nextval('dag_run_id_seq'), '{DAG}', 'run_{run}',
                    'manual', '2026-11-0{run}T00:00:00Z'::timestamptz, 'success',
                    '2026-11-0{run}T00:00:00Z'::timestamptz, '{{}}'::jsonb);
            "#
        ));
    }
    // One attempt per run; run_3 has a mapped pair (region 0 and 1) and an archived third one.
    let attempts: &[(&str, u8, bool, i32)] = &[
        ("00000000-0000-4000-8000-000000000101", 1, true, -1),
        (RUN2, 2, true, -1),
        ("00000000-0000-4000-8000-000000000103", 3, true, 0),
        ("00000000-0000-4000-9000-000000000104", 3, true, 1),
        (ARCHIVED, 3, false, -1),
        ("00000000-0000-4000-8000-000000000106", 4, true, -1),
        (LIVE, 5, true, -1),
    ];
    for (id, run, live, region_index) in attempts {
        let working_set = if *live { "true" } else { "null" };
        sql.push_str(&format!(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries,
                                       pool, pool_slots, state, working_set, region_index,
                                       start_date)
            values ('{id}'::uuid, '{TASK}', '{DAG}', 'run_{run}', 1, 0, 'default_pool', 1,
                    'running', {working_set}, {region_index}, now());
            insert into rtif_v2 (id, task_instance_id, rendered_fields)
            values (gen_random_uuid(), '{id}'::uuid, '{{"k":"v"}}'::json);
            "#
        ));
    }
    // The legacy table is keyed by coordinates plus an owner row pointing at the attempt.
    sql.push_str(&format!(
        r#"
        insert into legacy_task_data_owner (dag_id, task_id, run_id, map_index, task_instance_id)
        values ('{DAG}', '{TASK}', 'run_1', -1, '00000000-0000-4000-8000-000000000101'::uuid),
               ('{DAG}', '{TASK}', 'run_5', -1, '{LIVE}'::uuid);
        insert into rtif_v1 (dag_id, task_id, run_id, map_index, rendered_fields)
        values ('{DAG}', '{TASK}', 'run_1', -1, '{{}}'::json),
               ('{DAG}', '{TASK}', 'run_5', -1, '{{}}'::json);
        "#
    ));
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .expect("seed");
}

async fn rtif_rows(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar(
        r#"
        select dr.run_id || ':' || coalesce(ti.working_set::text, 'archived')
          from rtif_v2 r
          join task_instance ti on ti.id = r.task_instance_id
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         order by 1
        "#,
    )
    .fetch_all(pool)
    .await
    .expect("rtif rows")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn rtif_answers_404_410_and_prunes_the_next_batch_of_runs() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    seed(pool).await;

    // Unknown id: 404; archived attempt: 410; a non-object body: 422.
    let unknown = "00000000-0000-4000-8000-0000000002ff";
    assert_eq!(
        rtif(pool, unknown, &json!({"k": "v"}), HEAD_VERSION)
            .await
            .expect_err("unknown")
            .status(),
        404
    );
    assert_eq!(
        rtif(pool, ARCHIVED, &json!({"k": "v"}), HEAD_VERSION)
            .await
            .expect_err("archived")
            .status(),
        410
    );
    assert_eq!(
        rtif(pool, LIVE, &json!([1]), HEAD_VERSION)
            .await
            .expect_err("not a dict")
            .status(),
        422
    );

    // The reference keeps the N most recent runs and clears the N runs just past them; older
    // leftovers are `airflow db clean`'s. N = 2 with 5 runs: keep run_5, run_4; clear run_3
    // (mapped pair and archived attempt included), run_2.
    unsafe {
        std::env::set_var("AIRFLOW__CORE__NUM_DAG_RUNS_TO_RETAIN_RENDERED_FIELDS", "2");
    }
    rtif(pool, LIVE, &json!({"k": "v"}), HEAD_VERSION)
        .await
        .expect("rtif");
    let rows = rtif_rows(pool).await;
    assert_eq!(rows, ["run_1:true", "run_4:true", "run_5:true"], "{rows:?}");
    let legacy: Vec<String> = sqlx::query_scalar("select run_id from rtif_v1 order by run_id")
        .fetch_all(pool)
        .await
        .expect("legacy");
    assert_eq!(
        legacy,
        ["run_5"],
        "the legacy DELETE keeps every run in the window"
    );

    // N = 0 keeps every record, the row of an old run included.
    unsafe {
        std::env::set_var("AIRFLOW__CORE__NUM_DAG_RUNS_TO_RETAIN_RENDERED_FIELDS", "0");
    }
    sqlx::query(
        "insert into rtif_v2 (id, task_instance_id, rendered_fields) values (gen_random_uuid(), $1::uuid, '{}'::json)",
    )
    .bind(RUN2)
    .execute(pool)
    .await
    .expect("reinsert");
    rtif(pool, LIVE, &json!({"k": "v"}), HEAD_VERSION)
        .await
        .expect("rtif");
    assert_eq!(rtif_rows(pool).await.len(), 4);
}
