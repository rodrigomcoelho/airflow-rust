//! The whole queued batch is published even when a database write fails half way: the tasks are
//! already `queued`, and one that is never published waits for the stuck-in-queued timeout. Needs
//! a PostgreSQL server in `AIRFLOW_SCHEDULER_DSN` and an empty Redis in `AIRFLOW_SCHEDULER_REDIS`.

mod common;

use airflow_scheduler::{Scheduler, SchedulerConfig};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use common::*;

const DAG: &str = include_str!("common/stuck_callback.json");

#[tokio::test]
#[ignore = "needs PostgreSQL in AIRFLOW_SCHEDULER_DSN and Redis in AIRFLOW_SCHEDULER_REDIS"]
async fn a_failed_heartbeat_does_not_strand_the_rest_of_the_batch() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let redis = std::env::var("AIRFLOW_SCHEDULER_REDIS").expect("AIRFLOW_SCHEDULER_REDIS");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    // The scheduler opens the process-wide pool from the environment.
    unsafe {
        std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
        std::env::set_var("AIRFLOW__API_AUTH__JWT_SECRET", "s".repeat(64));
        std::env::set_var("AIRFLOW__CORE__EXECUTOR", "CeleryExecutor");
    }
    let pool = scratch.pool().clone();
    sqlx::query(
        "insert into log_template (id, filename, elasticsearch_id, created_at) values (1, 'x', 'x', now())",
    )
    .execute(&pool)
    .await
    .expect("log template");
    let dag: Value = serde_json::from_str(DAG).expect("dag");
    add_dag(&pool, "stuck_callback", &dag, 1, None, false, None).await;
    let scheduler = Scheduler::start(SchedulerConfig {
        heartbeat_secs: 0.0,
        parallel_slots: 32,
        max_tis_per_query: 16,
        redis_url: Some(redis.clone()),
        ..config()
    })
    .await
    .expect("scheduler");
    for sql in [
        "insert into slot_pool (pool, slots, include_deferred) values ('default_pool', 128, false)
         on conflict do nothing",
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_at, updated_at)
         values ('stuck_callback', 'r1', 'manual', now(), 'running', '{}', now(), now())",
        "insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                    pool_slots, queue, state, working_set, dag_version_id)
         select gen_random_uuid(), task, 'stuck_callback', 'r1', 1, 3, 'default_pool', 1,
                'publish_batch', 'scheduled', true, (select id from dag_version)
           from (values ('watched'), ('silent'), ('mapped')) t(task)",
        // The heartbeat fails once tasks are queued.
        "create function refuse() returns trigger language plpgsql as
             $$ begin
                  if exists (select 1 from task_instance where state = 'queued') then
                    raise exception 'refused';
                  end if;
                  return new;
                end $$",
        "create trigger refuse before update on job for each row execute function refuse()",
    ] {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }

    let pass = scheduler.run_once().await;

    let mut connection =
        tokio::net::TcpStream::connect(redis.trim_start_matches("redis://").trim_end_matches("/0"))
            .await
            .expect("redis");
    connection
        .write_all(b"LLEN publish_batch\r\nDEL publish_batch\r\n")
        .await
        .expect("llen");
    let mut reply = [0_u8; 4];
    connection.read_exact(&mut reply).await.expect("reply");
    assert_eq!(std::str::from_utf8(&reply).expect("utf8"), ":3\r\n");
    assert!(pass.is_err(), "the database error is still reported");
}
