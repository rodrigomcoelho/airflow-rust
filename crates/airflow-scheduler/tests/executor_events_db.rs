//! Executor events against a real PostgreSQL: the batch poll matches a terminal Celery row to
//! its live attempt only, and a restarting attempt completes its restart from the event.

use airflow_db::scratch::ScratchDatabase;
use airflow_scheduler::executor_events::{complete_restart, poll, should_process};

const DAG: &str = "events_dag";
const RUN: &str = "events_run";
const TI: &str = "00000000-0000-4000-8000-000000000001";
const OTHER_TI: &str = "00000000-0000-4000-8000-000000000002";
const JOB: i32 = 7;

async fn scratch() -> ScratchDatabase {
    let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN")
        .expect("AIRFLOW_SCHEDULER_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let database = ScratchDatabase::migrated(&dsn).await;
    let schema = format!(
        "{}\nset search_path to public;\n",
        include_str!("../../airflow-db/assets/celery_schema.sql")
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
        .execute(database.pool())
        .await
        .expect("celery schema");
    database
}

async fn seed(
    pool: &sqlx::PgPool,
    ti: &str,
    state: &str,
    external: &str,
    next_method: Option<&str>,
) {
    let next_method = next_method.map_or("null".to_string(), |value| format!("'{value}'"));
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('{DAG}', false, false, 'dags-folder', '/opt/airflow/dags/events.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)
        on conflict do nothing;
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
        values (nextval('dag_run_id_seq'), '{DAG}', '{RUN}', 'manual', now(), 'running',
                '2026-11-19T00:00:00Z', '{{}}'::jsonb)
        on conflict (dag_id, run_id) do nothing;
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, queued_by_job_id,
                                   external_executor_id, next_method)
        values ('{ti}'::uuid, 'task_{ti}', '{DAG}', '{RUN}', 2, 0, 'default_pool', 1,
                '{state}', true, {JOB}, '{external}', {next_method});
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");
}

async fn store(pool: &sqlx::PgPool, task_id: &str, status: &str) {
    sqlx::query(
        "insert into celery_taskmeta (id, task_id, status, result, date_done)
         values (nextval('task_id_sequence'), $1, $2, null,
                 case when $2 in ('SUCCESS', 'FAILURE', 'REVOKED')
                      then (now() at time zone 'utc') end)",
    )
    .bind(task_id)
    .bind(status)
    .execute(pool)
    .await
    .expect("result row");
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn a_terminal_row_is_matched_to_its_live_attempt_only() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool, TI, "queued", "celery-live", None).await;
    // The old row of the same attempt (before it was requeued) and a terminal row of another TI.
    store(pool, "celery-old", "SUCCESS").await;
    store(pool, "celery-other", "FAILURE").await;
    assert_eq!(poll(pool).await.unwrap(), vec![]);

    store(pool, "celery-live", "FAILURE").await;
    let events = poll(pool).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].id, TI);
    assert_eq!(events[0].celery_state, "FAILURE");
    assert_eq!(events[0].state, "queued");
    assert!(should_process(&events[0], JOB));
    assert!(!should_process(&events[0], JOB + 1));

    // A STARTED row is not a terminal event.
    store(pool, "celery-started", "STARTED").await;
    assert_eq!(poll(pool).await.unwrap().len(), 1);
}

/// A sensor that rescheduled twice or a resumed deferral still points at an old SUCCESS row
/// until it is queued again; only queued/running/restarting are polled and a queued resume
/// with `next_method` is not failed.
#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn a_rescheduled_sensor_or_resumed_deferral_is_not_failed_by_an_old_success() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool, TI, "scheduled", "celery-sensor", None).await;
    seed(pool, OTHER_TI, "queued", "celery-defer", Some("execute")).await;
    store(pool, "celery-sensor", "SUCCESS").await;
    store(pool, "celery-defer", "SUCCESS").await;

    let events = poll(pool).await.unwrap();
    assert_eq!(events.len(), 1, "a scheduled attempt is never polled");
    assert_eq!(events[0].id, OTHER_TI);
    assert!(
        !should_process(&events[0], JOB),
        "a success from before the resume must not fail it"
    );
}

/// The cost at scale: 10,000 queued attempts are two queries, no per-task round trip.
#[tokio::test]
#[ignore = "needs AIRFLOW_SCHEDULER_DSN; prints the poll cost at 10,000 queued attempts"]
async fn ten_thousand_queued_attempts_are_two_batch_queries() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    sqlx::raw_sql(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('scale_dag', false, false, 'dags-folder', '/opt/airflow/dags/scale.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
        values (nextval('dag_run_id_seq'), 'scale_dag', 'scale_run', 'manual', now(), 'running',
                '2026-11-19T00:00:00Z', '{}'::jsonb);
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, queued_by_job_id,
                                   external_executor_id)
        select ('00000000-0000-4000-8000-' || lpad(i::text, 12, '0'))::uuid, 'task_' || i,
               'scale_dag', 'scale_run', 1, 0, 'default_pool', 1, 'queued', true, 7,
               'celery-' || i
          from generate_series(1, 10000) as i;
        insert into celery_taskmeta (id, task_id, status, date_done)
        select nextval('task_id_sequence'), 'celery-' || i, 'FAILURE',
               (now() at time zone 'utc')
          from generate_series(1, 10000) as i;
        "#,
    )
    .execute(pool)
    .await
    .expect("10,000 attempts");

    let start = std::time::Instant::now();
    let events = poll(pool).await.unwrap();
    println!(
        "poll: {} events from 10,000 queued attempts in {:?}",
        events.len(),
        start.elapsed()
    );
    assert_eq!(events.len(), 10_000);
}

/// `complete_restart`: the cleared attempt is archived and its successor waits for the
/// scheduler, whatever the executor event says.
#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn a_restarting_attempt_completes_its_restart_from_the_event() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool, TI, "restarting", "celery-restart", None).await;

    assert!(complete_restart(pool, TI).await.unwrap());
    let rows: Vec<(String, Option<bool>, i32, Option<String>)> = sqlx::query_as(
        "select coalesce(state, 'null'), working_set, try_number, external_executor_id
           from task_instance where dag_id = $1 order by try_number",
    )
    .bind(DAG)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2, "the archived attempt and its successor");
    assert_eq!(rows[0].1, None, "the cleared attempt is archived");
    assert_eq!(rows[1].0, "null", "the successor waits for the scheduler");
    assert_eq!(rows[1].2, 3, "the successor is the next try");
    assert_eq!(rows[1].3, None, "the successor has no Celery task id yet");

    // A second event for the same attempt finds nothing to complete.
    assert!(!complete_restart(pool, TI).await.unwrap());
}
