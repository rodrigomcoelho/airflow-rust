//! Asset-triggered and asset-gated run creation against a scratch PostgreSQL database.
//!
//! Run with `AIRFLOW_SCHEDULER_DSN=postgres://airflow:airflow@localhost:PORT/airflow` and
//! `--ignored`. The test creates its own database on that server and drops it, so the
//! installation's own database is never touched.

use std::time::Duration;

use airflow_scheduler::{Scheduler, SchedulerConfig};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

fn asset(name: &str, uri: &str) -> Value {
    json!({"__type": "asset", "name": name, "uri": uri, "group": "asset", "extra": {}})
}

fn document(dag_id: &str, timetable: Value, catchup: bool) -> Value {
    json!({"__version__": 3, "dag": {
        "dag_id": dag_id,
        "tasks": [{"__type": "operator", "__var": {
            "task_id": "only",
            "task_type": "BashOperator",
            "downstream_task_ids": [],
            "trigger_rule": "all_success",
            "retry_delay": 300.0,
            "pool": "default_pool",
            "pool_slots": 1,
            "priority_weight": 1,
            "queue": "default",
            "max_tries": 0
        }}],
        "timetable": timetable,
        "catchup": catchup,
        "start_date": 0.0,
        "timezone": "UTC"
    }})
}

fn asset_triggered(condition: Value, batch: bool) -> Value {
    json!({"__type": "airflow.timetables.simple.AssetTriggeredTimetable",
           "__var": {"asset_condition": condition, "batch_asset_events": batch}})
}

fn asset_and_time(condition: Value) -> Value {
    json!({"__type": "airflow.timetables.assets.AssetAndTimeSchedule",
           "__var": {"asset_condition": condition,
                     "timetable": {"__type": "airflow.timetables.trigger.CronTriggerTimetable",
                                   "__var": {"expression": "@daily", "timezone": "UTC",
                                             "interval": 0.0, "run_immediately": false}}}})
}

async fn add_dag(
    pool: &PgPool,
    dag_id: &str,
    document: &Value,
    max_active_runs: i32,
    asset_expression: Option<&Value>,
    gated: bool,
    next_dagrun: Option<DateTime<Utc>>,
) {
    let version = uuid::Uuid::new_v4().to_string();
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
    )
    .execute(pool)
    .await
    .expect("bundle");
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                         bundle_name, fileloc, timetable_type, partition_mapper_info,
                         max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits, has_import_errors, fail_fast,
                         timetable_asset_gated, asset_expression,
                         next_dagrun, next_dagrun_data_interval_start,
                         next_dagrun_data_interval_end, next_dagrun_create_after)
        values ($1, false, false, false, false, 'dags-folder', $2, 'Timetable', '[]',
                16, $3, 0, false, false, false, $4, $5,
                $6, $6, $6, $6)
        "#,
    )
    .bind(dag_id)
    .bind(format!("/opt/airflow/dags/{dag_id}.py"))
    .bind(max_active_runs)
    .bind(gated)
    .bind(asset_expression)
    .bind(next_dagrun)
    .execute(pool)
    .await
    .expect("dag");
    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ($1::uuid, 1, $2, 'dags-folder', null, null, now(), now())
        "#,
    )
    .bind(&version)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("version");
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ($1::uuid, $2, $3, null, now(), now(), $4, $1::uuid)
        "#,
    )
    .bind(&version)
    .bind(dag_id)
    .bind(document)
    .bind(
        format!("{:0<32}", dag_id)
            .chars()
            .take(32)
            .collect::<String>(),
    )
    .execute(pool)
    .await
    .expect("serialized");
}

async fn add_asset(pool: &PgPool, name: &str, uri: &str) -> i32 {
    sqlx::query_scalar(
        r#"
        insert into asset (name, uri, "group", extra, created_at, updated_at)
        values ($1, $2, 'asset', '{}', now(), now()) returning id
        "#,
    )
    .bind(name)
    .bind(uri)
    .fetch_one(pool)
    .await
    .expect("asset")
}

async fn add_event(pool: &PgPool, asset_id: i32) -> i32 {
    sqlx::query_scalar(
        r#"insert into asset_event (asset_id, extra, "timestamp") values ($1, '{}', now()) returning id"#,
    )
    .bind(asset_id)
    .fetch_one(pool)
    .await
    .expect("event")
}

async fn queue(pool: &PgPool, dag_id: &str, asset_id: i32, event_id: i32) {
    sqlx::query(
        r#"insert into asset_dag_run_queue (target_dag_id, asset_event_id, asset_id, created_at)
           values ($1, $2, $3, now())"#,
    )
    .bind(dag_id)
    .bind(event_id)
    .bind(asset_id)
    .execute(pool)
    .await
    .expect("queue");
}

fn config() -> SchedulerConfig {
    SchedulerConfig {
        redis_url: String::new(),
        heartbeat_secs: 1.0,
        idle_sleep_secs: 0.1,
        parallel_slots: 0,
        max_dagruns_per_loop: 10,
        max_dagruns_per_loop_to_schedule: 20,
        max_tis_per_query: 1,
        orphaned_check_interval_secs: 300.0,
        task_queued_timeout_secs: 600.0,
        stuck_retries: 2,
        num_runs: 1,
        only_idle: false,
        max_consecutive_failed_dag_runs: 0,
    }
}

async fn runs(pool: &PgPool, dag_id: &str) -> Vec<String> {
    sqlx::query("select run_type from dag_run where dag_id = $1 order by id")
        .bind(dag_id)
        .fetch_all(pool)
        .await
        .expect("runs")
        .iter()
        .map(|row| row.get::<String, _>(0))
        .collect()
}

async fn exceeds(pool: &PgPool, dag_id: &str) -> bool {
    sqlx::query_scalar("select exceeds_max_non_backfill from dag where dag_id = $1")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .expect("exceeds")
}

async fn queued(pool: &PgPool, dag_id: &str) -> i64 {
    sqlx::query_scalar("select count(*) from asset_dag_run_queue where target_dag_id = $1")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .expect("queue count")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn asset_events_create_runs_and_consume_their_queue_rows() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    // The scheduler opens the process-wide pool from the environment.
    unsafe {
        std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
    }
    let pool = scratch.pool().clone();

    sqlx::query(
        "insert into log_template (id, filename, elasticsearch_id, created_at) values (1, 'x', 'x', now())",
    )
    .execute(&pool)
    .await
    .expect("log template");
    let a = add_asset(&pool, "asset_a", "s3://a").await;
    let b = add_asset(&pool, "asset_b", "s3://b").await;
    let c = add_asset(&pool, "asset_c", "s3://c").await;
    sqlx::query("insert into asset_active (name, uri) select name, uri from asset")
        .execute(&pool)
        .await
        .expect("active");

    let all_a = json!({"__type": "asset_all", "objects": [asset("asset_a", "s3://a")]});
    let all_ab = json!({"__type": "asset_all", "objects": [asset("asset_a", "s3://a"), asset("asset_b", "s3://b")]});
    let any_ac = json!({"__type": "asset_any", "objects": [asset("asset_a", "s3://a"), asset("asset_c", "s3://c")]});
    let due = Utc::now() - chrono::Duration::hours(1);
    add_dag(
        &pool,
        "asset_one",
        &document("asset_one", asset_triggered(all_a.clone(), false), false),
        1,
        Some(&all_a),
        false,
        None,
    )
    .await;
    add_dag(
        &pool,
        "asset_two",
        &document("asset_two", asset_triggered(all_ab.clone(), true), false),
        16,
        Some(&all_ab),
        false,
        None,
    )
    .await;
    add_dag(
        &pool,
        "asset_or",
        &document("asset_or", asset_triggered(any_ac.clone(), true), false),
        16,
        Some(&any_ac),
        false,
        None,
    )
    .await;
    add_dag(
        &pool,
        "asset_gated",
        &document("asset_gated", asset_and_time(all_a.clone()), false),
        16,
        Some(&all_a),
        true,
        Some(due),
    )
    .await;
    // A Dag that no longer depends on an asset: its queued rows are deleted.
    // The Python Dag processor can store "no asset" as SQL NULL or as a JSON null.
    add_dag(
        &pool,
        "asset_stale",
        &document("asset_stale", asset_triggered(all_a.clone(), true), false),
        16,
        None,
        false,
        None,
    )
    .await;
    add_dag(
        &pool,
        "asset_stale_json",
        &document(
            "asset_stale_json",
            asset_triggered(all_a.clone(), true),
            false,
        ),
        16,
        Some(&Value::Null),
        false,
        None,
    )
    .await;

    let e1 = add_event(&pool, a).await;
    let e2 = add_event(&pool, c).await;
    let e3 = add_event(&pool, b).await;
    let e4 = add_event(&pool, a).await;
    queue(&pool, "asset_one", a, e1).await;
    queue(&pool, "asset_one", a, e4).await;
    queue(&pool, "asset_two", a, e1).await;
    queue(&pool, "asset_two", b, e3).await;
    queue(&pool, "asset_or", c, e2).await;
    queue(&pool, "asset_gated", a, e1).await;
    queue(&pool, "asset_stale", a, e1).await;
    queue(&pool, "asset_stale_json", a, e1).await;

    let scheduler = Scheduler::start(config()).await.expect("scheduler");
    scheduler.run_once().await.expect("pass 1");

    // One event per run without batching; the max_active_runs=1 Dag creates one run and keeps
    // the second event queued.
    assert_eq!(runs(&pool, "asset_one").await, ["asset_triggered"]);
    assert_eq!(queued(&pool, "asset_one").await, 1);
    assert_eq!(runs(&pool, "asset_two").await, ["asset_triggered"]);
    assert_eq!(queued(&pool, "asset_two").await, 0);
    assert_eq!(runs(&pool, "asset_or").await, ["asset_triggered"]);
    assert_eq!(runs(&pool, "asset_gated").await, ["scheduled"]);
    assert_eq!(queued(&pool, "asset_gated").await, 0);
    assert_eq!(runs(&pool, "asset_stale").await, Vec::<String>::new());
    assert_eq!(queued(&pool, "asset_stale").await, 0);
    assert_eq!(runs(&pool, "asset_stale_json").await, Vec::<String>::new());
    assert_eq!(queued(&pool, "asset_stale_json").await, 0);
    // The batch run consumed both events of its condition.
    let consumed: i64 = sqlx::query_scalar(
        "select count(*) from dagrun_asset_event dae join dag_run dr on dr.id = dae.dag_run_id where dr.dag_id = 'asset_two'",
    )
    .fetch_one(&pool)
    .await
    .expect("consumed");
    assert_eq!(consumed, 2);

    // A second pass creates nothing new: asset_one is at max_active_runs.
    scheduler.run_once().await.expect("pass 2");
    assert_eq!(runs(&pool, "asset_one").await.len(), 1);
    assert_eq!(queued(&pool, "asset_one").await, 1);

    // Once the run finishes, the queued event creates the next run.
    sqlx::query("update dag_run set state = 'success' where dag_id = 'asset_one'")
        .execute(&pool)
        .await
        .expect("finish run");
    tokio::time::sleep(Duration::from_millis(10)).await;
    scheduler.run_once().await.expect("pass 3");
    assert_eq!(runs(&pool, "asset_one").await.len(), 2);
    assert_eq!(queued(&pool, "asset_one").await, 0);

    // Several schedulers at once: the row locks serialize them and no event is consumed twice.
    let race = add_asset(&pool, "asset_race", "s3://race").await;
    sqlx::query("insert into asset_active (name, uri) values ('asset_race', 's3://race')")
        .execute(&pool)
        .await
        .expect("race active");
    let race_condition =
        json!({"__type": "asset_all", "objects": [asset("asset_race", "s3://race")]});
    add_dag(
        &pool,
        "asset_race",
        &document(
            "asset_race",
            asset_triggered(race_condition.clone(), false),
            false,
        ),
        16,
        Some(&race_condition),
        false,
        None,
    )
    .await;
    for _ in 0..4 {
        let event = add_event(&pool, race).await;
        queue(&pool, "asset_race", race, event).await;
    }
    let second = Scheduler::start(config()).await.expect("second scheduler");
    let (first_pass, second_pass) = tokio::join!(scheduler.run_once(), second.run_once());
    first_pass.expect("first scheduler");
    second_pass.expect("second scheduler");
    let consumed: i64 = sqlx::query_scalar(
        "select count(*) from dagrun_asset_event dae
           join dag_run dr on dr.id = dae.dag_run_id where dr.dag_id = 'asset_race'",
    )
    .fetch_one(&pool)
    .await
    .expect("consumed");
    let distinct: i64 = sqlx::query_scalar(
        "select count(distinct dae.event_id) from dagrun_asset_event dae
           join dag_run dr on dr.id = dae.dag_run_id where dr.dag_id = 'asset_race'",
    )
    .fetch_one(&pool)
    .await
    .expect("distinct");
    assert_eq!(consumed, distinct, "an event was consumed by two runs");
    assert!(consumed >= 1, "the concurrent schedulers created no run");
    assert_eq!(
        consumed + queued(&pool, "asset_race").await,
        4,
        "every event is either consumed or still queued"
    );
    for _ in 0..6 {
        scheduler.run_once().await.expect("drain pass");
    }
    assert_eq!(queued(&pool, "asset_race").await, 0);
    second.complete().await.expect("second complete");

    // A queued row locked by another session is skipped by SKIP LOCKED, never deleted.
    let held_event = add_event(&pool, race).await;
    queue(&pool, "asset_race", race, held_event).await;
    let mut holder = pool.begin().await.expect("holder transaction");
    sqlx::query(
        "select 1 from asset_dag_run_queue \
          where target_dag_id = 'asset_race' and asset_event_id = $1 for update",
    )
    .bind(held_event)
    .execute(&mut *holder)
    .await
    .expect("hold the row");
    scheduler.run_once().await.expect("pass with a locked row");
    let left: i64 = sqlx::query_scalar(
        "select count(*) from asset_dag_run_queue where target_dag_id = 'asset_race' and asset_event_id = $1",
    )
    .bind(held_event)
    .fetch_one(&pool)
    .await
    .expect("row count");
    assert_eq!(left, 1, "a row locked elsewhere must survive the pass");
    holder.rollback().await.expect("release the row");
    scheduler.run_once().await.expect("pass after release");
    assert_eq!(queued(&pool, "asset_race").await, 0);

    // A max_active_runs=1 time Dag: the flag set by the first run must clear when the run
    // finishes (success or dagrun_timeout), or the Dag is never selected again without a parse.
    // Earlier runs are finished so the per-loop run limit only sees these two Dags.
    sqlx::query("update dag_run set state = 'success' where state in ('queued', 'running')")
        .execute(&pool)
        .await
        .expect("settle earlier runs");
    let due = Utc::now() - chrono::Duration::hours(1);
    let cron = json!({"__type": "airflow.timetables.trigger.CronTriggerTimetable",
                      "__var": {"expression": "* * * * *", "timezone": "UTC",
                                "interval": 0.0, "run_immediately": false}});
    add_dag(
        &pool,
        "time_limited",
        &document("time_limited", cron.clone(), false),
        1,
        None,
        false,
        Some(due),
    )
    .await;
    add_dag(
        &pool,
        "time_timeout",
        &json!({"__version__": 3, "dag": {
            "dag_id": "time_timeout",
            "tasks": document("time_timeout", cron.clone(), false)["dag"]["tasks"].clone(),
            "timetable": cron,
            "catchup": false,
            "start_date": 0.0,
            "timezone": "UTC",
            "dagrun_timeout": {"__type": "timedelta", "__var": 1.0}
        }}),
        1,
        None,
        false,
        Some(due),
    )
    .await;

    scheduler.run_once().await.expect("first limited pass");
    assert_eq!(runs(&pool, "time_limited").await.len(), 1);
    assert!(exceeds(&pool, "time_limited").await);
    assert_eq!(runs(&pool, "time_timeout").await.len(), 1);
    assert!(exceeds(&pool, "time_timeout").await);

    // The task succeeds: update_state finishes the run and clears the flag.
    sqlx::query("update task_instance set state = 'success' where dag_id = 'time_limited'")
        .execute(&pool)
        .await
        .expect("finish task");
    // The run is older than its dagrun_timeout: the scheduler fails it and clears the flag.
    sqlx::query(
        "update dag_run set start_date = now() - interval '1 hour' \
          where dag_id = 'time_timeout' and state = 'running'",
    )
    .execute(&pool)
    .await
    .expect("age the run");
    scheduler.run_once().await.expect("finishing pass");
    assert!(!exceeds(&pool, "time_limited").await);
    assert!(!exceeds(&pool, "time_timeout").await);

    scheduler.run_once().await.expect("next run pass");
    assert_eq!(runs(&pool, "time_limited").await.len(), 2);
    assert_eq!(runs(&pool, "time_timeout").await.len(), 2);
    scheduler.complete().await.expect("complete");
}
