//! `Trigger.clean_unused` against a scratch PostgreSQL database.
//!
//! Run with `AIRFLOW_TRIGGERER_DSN=postgres://airflow:airflow@localhost:PORT/scratch` and `--ignored`.

use airflow_triggerer::port::clean_unused;

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
async fn clean_unused_detaches_null_state_rows_and_keeps_referenced_triggers() {
    let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
    let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
    sqlx::raw_sql(
        r#"
        drop table if exists callback, asset_watcher, trigger, task_instance cascade;
        create table trigger (
            id serial primary key,
            classpath text not null default '',
            kwargs text not null default '',
            queue text,
            triggerer_id integer,
            created_date timestamptz not null default now()
        );
        create table task_instance (
            id uuid primary key,
            state varchar(20),
            trigger_id integer,
            updated_at timestamptz
        );
        create table asset_watcher (id integer primary key, trigger_id integer);
        create table callback (id integer primary key, trigger_id integer);

        insert into trigger (classpath, kwargs)
        select 'triggers.' || n, '{}' from generate_series(1, 7) as n;

        insert into task_instance (id, state, trigger_id) values
            ('00000000-0000-0000-0000-000000000001', null, 1),
            ('00000000-0000-0000-0000-000000000002', 'success', 2),
            ('00000000-0000-0000-0000-000000000003', 'deferred', 3),
            ('00000000-0000-0000-0000-000000000005', 'failed', 5),
            ('00000000-0000-0000-0000-000000000007', null, 6);
        insert into asset_watcher values (1, 5);
        insert into callback values (1, 6);
        "#,
    )
    .execute(&pool)
    .await
    .expect("fixture");

    clean_unused(&pool).await.expect("clean unused");

    let triggers: Vec<i32> = sqlx::query_scalar("select id from trigger order by id")
        .fetch_all(&pool)
        .await
        .expect("triggers");
    assert_eq!(triggers, [3, 5, 6]);
    for (id, expected) in [
        ("00000000-0000-0000-0000-000000000001", None),
        ("00000000-0000-0000-0000-000000000002", None),
        ("00000000-0000-0000-0000-000000000003", Some(3)),
        ("00000000-0000-0000-0000-000000000005", None),
        ("00000000-0000-0000-0000-000000000007", None),
    ] {
        let trigger_id: Option<i32> =
            sqlx::query_scalar("select trigger_id from task_instance where id = $1::uuid")
                .bind(id)
                .fetch_one(&pool)
                .await
                .expect("task instance");
        assert_eq!(trigger_id, expected, "{id}");
    }
}
