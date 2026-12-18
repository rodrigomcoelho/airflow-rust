//! Bounded health job queries against a scratch PostgreSQL database.
//!
//! Run with `AIRFLOW_HEALTH_DSN=postgres://airflow:airflow@localhost:PORT/scratch` and `--ignored`.

use airflow_db::health;
use chrono::{DateTime, SecondsFormat, Utc};

fn isoformat(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Micros, false)
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_HEALTH_DSN"]
async fn health_reads_only_live_and_latest_unfinished_jobs() {
    let dsn = std::env::var("AIRFLOW_HEALTH_DSN").expect("AIRFLOW_HEALTH_DSN");
    let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
    sqlx::raw_sql(
        r#"
        drop table if exists job_team, job cascade;
        create table job (
            id serial primary key,
            job_type varchar(30),
            state varchar(20),
            hostname varchar(255),
            latest_heartbeat timestamptz,
            end_date timestamptz,
            bundle_names jsonb
        );
        create table job_team (
            job_id integer not null,
            team_name varchar(128) not null
        );
        "#,
    )
    .execute(&pool)
    .await
    .expect("schema");

    sqlx::raw_sql(
        r#"
        insert into job (job_type, state, hostname, latest_heartbeat, end_date) values
            ('SchedulerJob', 'running', 'sched-live', now() - interval '5 seconds', null),
            ('SchedulerJob', 'running', 'sched-stale', now() - interval '2 hours', null),
            ('SchedulerJob', 'success', 'sched-finished', now() - interval '1 second', now()),
            ('SchedulerJob', 'failed', 'sched-latest', now() - interval '1 second', null),
            ('SchedulerJob', 'running', 'sched-null-heartbeat', null, null);
        "#,
    )
    .execute(&pool)
    .await
    .expect("jobs");

    let response = health(Some(&pool)).await;
    let value = serde_json::to_value(&response).expect("json");
    assert_eq!(value["scheduler"]["status"], "healthy");
    assert_eq!(value["scheduler"]["detailed_status"], "healthy");
    let latest: DateTime<Utc> =
        sqlx::query_scalar("select latest_heartbeat from job where hostname = 'sched-latest'")
            .fetch_one(&pool)
            .await
            .expect("latest heartbeat");
    assert_eq!(
        value["scheduler"]["latest_scheduler_heartbeat"],
        isoformat(latest)
    );
    let instances = value["scheduler"]["instances"]
        .as_array()
        .expect("instances");
    let hosts: Vec<&str> = instances
        .iter()
        .filter_map(|instance| instance["hostname"].as_str())
        .collect();
    assert_eq!(hosts, ["sched-live"]);

    // With only unfinished rows and no live heartbeat, the latest row is retained.
    sqlx::raw_sql(
        "truncate job; insert into job (job_type, state, hostname, latest_heartbeat, end_date) \
         values ('SchedulerJob', 'failed', 'sched-newest-dead', now() - interval '1 hour', null), \
                ('SchedulerJob', 'running', 'sched-older-dead', now() - interval '3 hours', null)",
    )
    .execute(&pool)
    .await
    .expect("jobs");
    let response = health(Some(&pool)).await;
    let value = serde_json::to_value(&response).expect("json");
    assert_eq!(value["scheduler"]["status"], "unhealthy");
    assert_eq!(value["scheduler"]["detailed_status"], "down");
    assert!(value["scheduler"]["instances"].is_null());
    let expected: DateTime<Utc> =
        sqlx::query_scalar("select latest_heartbeat from job where hostname = 'sched-newest-dead'")
            .fetch_one(&pool)
            .await
            .expect("latest heartbeat");
    assert_eq!(
        value["scheduler"]["latest_scheduler_heartbeat"],
        isoformat(expected)
    );
}
