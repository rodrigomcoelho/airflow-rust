//! The next-run upsert against a scratch PostgreSQL database.
//!
//! Run with `AIRFLOW_DAGPROC_DSN=postgres://airflow:airflow@localhost:PORT/scratch` and `--ignored`.

use std::time::Duration;

use airflow_dagproc::{NextRun, upsert_next_runs};
use sqlx::PgPool;

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGPROC_DSN"]
async fn the_next_run_of_an_existing_dag_is_written_without_waiting_on_itself() {
    let dsn = std::env::var("AIRFLOW_DAGPROC_DSN").expect("AIRFLOW_DAGPROC_DSN");
    let pool = PgPool::connect(&dsn).await.expect("connect");
    sqlx::raw_sql(
        r#"
        drop table if exists dag cascade;
        create table dag (
            dag_id varchar(250) primary key,
            next_dagrun timestamptz,
            next_dagrun_data_interval_start timestamptz,
            next_dagrun_data_interval_end timestamptz,
            next_dagrun_create_after timestamptz,
            next_dagrun_partition_key text,
            next_dagrun_partition_date timestamptz
        );
        insert into dag (dag_id) values ('existing');
        "#,
    )
    .execute(&pool)
    .await
    .expect("schema");
    let next = NextRun {
        logical_date: Some("2026-01-01T00:00:00Z".parse().expect("date")),
        ..NextRun::default()
    };
    // The update must run on the connection that holds the row locks: a second one waits on
    // them forever and Postgres cannot see that as a deadlock.
    tokio::time::timeout(
        Duration::from_secs(10),
        upsert_next_runs(&pool, &[("existing".to_string(), next)]),
    )
    .await
    .expect("the upsert must not wait on its own locks")
    .expect("upsert");
    let written: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("select next_dagrun from dag where dag_id = 'existing'")
            .fetch_one(&pool)
            .await
            .expect("read back");
    assert_eq!(written, Some("2026-01-01T00:00:00Z".parse().expect("date")));
}
