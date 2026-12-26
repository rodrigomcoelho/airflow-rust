//! `start_from_trigger::defer` against a real PostgreSQL schema.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_SCHEDULER_DSN`. It works in temp
//! tables inside one rolled-back transaction, so the configured database is never touched. It
//! owns its process (one test), so it can set `[core] multi_team`.

use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Transaction};

use airflow_scheduler::start_from_trigger::{Outcome, dag_team, defer};
use airflow_scheduler::state::TaskFacts;

fn facts(extra: Value) -> TaskFacts {
    let mut task = json!({"task_type": "BaseOperator"});
    if let (Some(task), Some(extra)) = (task.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            task.insert(key.clone(), value.clone());
        }
    }
    TaskFacts::from_effective("t", &task, None).expect("facts")
}

async fn seed(tx: &mut Transaction<'_, Postgres>) {
    sqlx::raw_sql(
        r#"
        create temp table trigger (
            id serial primary key, classpath text not null, kwargs text not null,
            queue text, team_name text, created_date timestamptz not null default now(),
            triggerer_id integer) on commit drop;
        create temp table dag (dag_id text primary key, bundle_name text) on commit drop;
        create temp table dag_bundle_team (
            dag_bundle_name text primary key, team_name text) on commit drop;
        create temp table task_instance (
            id uuid primary key, state varchar(20), trigger_id integer,
            next_method varchar(100), next_kwargs jsonb, start_date timestamptz,
            trigger_timeout timestamptz, retry_reason varchar(100),
            retry_delay_override integer, retry_at timestamptz,
            try_number integer not null default 0, updated_at timestamptz) on commit drop;
        insert into dag values ('d', 'bundle');
        insert into dag_bundle_team values ('bundle', 'team_a');
        insert into task_instance (id, state, try_number, retry_reason, retry_at)
            values ('00000000-0000-0000-0000-000000000031', null, 0, 'reason', now()),
                   ('00000000-0000-0000-0000-000000000032', 'up_for_retry', 3, null, null);
        "#,
    )
    .execute(&mut **tx)
    .await
    .expect("fixture");
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
async fn defer_creates_the_trigger_and_moves_the_ti() {
    let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let pool = PgPool::connect(&dsn).await.expect("connect");
    // The Dag's team only matters with multi-team on; this test owns its process.
    unsafe { std::env::set_var("AIRFLOW__CORE__MULTI_TEAM", "true") };
    let mut tx = pool.begin().await.expect("transaction");
    seed(&mut tx).await;
    let task = facts(json!({
        "start_from_trigger": true,
        "start_trigger_args": {
            "__type": "START_TRIGGER_ARGS",
            "trigger_cls": "a.b.Trigger",
            "trigger_kwargs": {"__type": "dict", "__var": {"value": "v"}},
            "next_method": "execute_complete",
            "next_kwargs": {"__type": "dict", "__var": {"k": 1}},
            "timeout": 60.0,
        },
        "execution_timeout": {"__type": "timedelta", "__var": 30.0},
    }));
    // The team of the Dag comes from its bundle, once per Dag.
    let team = dag_team(&mut tx, "d").await.expect("team");
    assert_eq!(team.as_deref(), Some("team_a"));
    assert_eq!(
        defer(
            &mut tx,
            "00000000-0000-0000-0000-000000000031",
            None,
            team.as_deref(),
            &task
        )
        .await
        .expect("defer"),
        Outcome::Deferred
    );
    #[allow(clippy::type_complexity)]
    let (
        state,
        trigger,
        method,
        next,
        timed_out,
        retry_reason,
        retry_override,
        retry_null,
        tries,
        updated,
    ): (
        Option<String>,
        Option<i32>,
        Option<String>,
        Value,
        bool,
        Option<String>,
        Option<i32>,
        bool,
        i32,
        bool,
    ) = sqlx::query_as(
        "select state, trigger_id, next_method, next_kwargs,
                trigger_timeout between now() + interval '25 seconds'
                                    and now() + interval '35 seconds',
                retry_reason, retry_delay_override, retry_at is null, try_number,
                updated_at is not null
           from task_instance where id = '00000000-0000-0000-0000-000000000031'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("task instance");
    assert_eq!(state.as_deref(), Some("deferred"));
    assert!(trigger.is_some());
    assert_eq!(method.as_deref(), Some("execute_complete"));
    // The envelope is stored undecoded, exactly as the reference does.
    assert_eq!(next, json!({"__type": "dict", "__var": {"k": 1}}));
    assert!(
        timed_out,
        "the shorter execution_timeout caps trigger_timeout"
    );
    assert_eq!(
        (retry_reason, retry_override, retry_null),
        (None, None, true)
    );
    assert_eq!(tries, 1);
    assert!(updated, "the update bumps updated_at");
    let (classpath, kwargs, trigger_team): (String, String, Option<String>) =
        sqlx::query_as("select classpath, kwargs, team_name from trigger")
            .fetch_one(&mut *tx)
            .await
            .expect("trigger");
    assert_eq!(classpath, "a.b.Trigger");
    assert_eq!(trigger_team.as_deref(), Some("team_a"));
    let plain = match airflow_config::get("core", "fernet_key")
        .filter(|keys| !keys.trim().is_empty())
    {
        Some(keys) => String::from_utf8(airflow_fernet::decrypt(&kwargs, &keys).expect("decrypt"))
            .expect("utf-8"),
        None => kwargs,
    };
    assert_eq!(
        serde_json::from_str::<Value>(&plain).unwrap(),
        json!({"__type": "dict", "__var": {"value": "v"}})
    );

    // A task without start_trigger_args is scheduled as before, with no warning.
    assert_eq!(
        defer(
            &mut tx,
            "00000000-0000-0000-0000-000000000031",
            None,
            None,
            &facts(json!({}))
        )
        .await
        .expect("defer"),
        Outcome::NoArgs
    );

    // Args that are there but unreadable: not queued as a normal task, nothing written.
    assert_eq!(
        defer(
            &mut tx,
            "00000000-0000-0000-0000-000000000032",
            Some("up_for_retry"),
            None,
            &facts(json!({"start_from_trigger": true, "start_trigger_args": "oops"}))
        )
        .await
        .expect("defer"),
        Outcome::Unreadable
    );

    // The state moved between the read and the write: no trigger is left behind, and this is
    // not an unsupported task.
    assert_eq!(
        defer(
            &mut tx,
            "00000000-0000-0000-0000-000000000032",
            Some("failed"),
            team.as_deref(),
            &task
        )
        .await
        .expect("defer"),
        Outcome::Superseded
    );
    let triggers: i64 = sqlx::query_scalar("select count(*) from trigger")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    assert_eq!(triggers, 1);
    tx.rollback().await.expect("rollback");
    unsafe { std::env::remove_var("AIRFLOW__CORE__MULTI_TEAM") };
}
