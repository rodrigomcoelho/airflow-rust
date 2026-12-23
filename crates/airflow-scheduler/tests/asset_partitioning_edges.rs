//! Edge cases of the partitioned path: wait policies, inactive assets, unreadable or broken
//! rows, stale definitions and the partition-aware scheduled run.
//!
//! Run with `AIRFLOW_SCHEDULER_DSN=postgres://airflow:airflow@localhost:PORT/airflow` and
//! `--ignored`. The test creates its own database on that server and drops it.

mod common;

use airflow_scheduler::Scheduler;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;

use common::*;

fn cron_partition_timetable() -> Value {
    json!({"__type": "airflow.timetables.trigger.CronPartitionTimetable",
           "__var": {"expression": "0 0 * * *", "timezone": "UTC", "run_immediately": false,
                     "run_offset": 0, "key_format": "%Y-%m-%dT%H:%M:%S"}})
}

/// A rollup over the week around the APDR key, satisfied by at least two upstream days.
fn rollup_min_two() -> Value {
    json!({"__type": "airflow.partition_mappers.base.RollupMapper",
           "__var": {
               "upstream_mapper": {
                   "__type": "airflow.partition_mappers.temporal.StartOfDayMapper",
                   "__var": {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                             "output_format": "%Y-%m-%d"}},
               "window": {"__type": "airflow.partition_mappers.window.WeekWindow",
                          "__var": {"direction": "forward"}},
               "wait_policy": {"__type": "airflow.partition_mappers.wait_policy.MinimumCount",
                               "__var": {"n": 2}}}})
}

async fn add_reference(pool: &PgPool, dag_id: &str, asset_id: i32) {
    sqlx::query(
        "insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at) \
         values ($1, $2, now(), now())",
    )
    .bind(asset_id)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("reference");
}

async fn pending_apdrs(pool: &PgPool, dag_id: &str) -> i64 {
    sqlx::query_scalar(
        "select count(*) from asset_partition_dag_run \
         where target_dag_id = $1 and created_dag_run_id is null",
    )
    .bind(dag_id)
    .fetch_one(pool)
    .await
    .expect("pending apdrs")
}

async fn key_logs(pool: &PgPool, apdr_id: i32) -> i64 {
    sqlx::query_scalar(
        "select count(*) from partitioned_asset_key_log where asset_partition_dag_run_id = $1",
    )
    .bind(apdr_id)
    .fetch_one(pool)
    .await
    .expect("key logs")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn partitioned_edges_keep_the_pass_and_each_row_independent() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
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

    let rollup_asset = add_asset(&pool, "rollup", "s3://rollup").await;
    let frozen = add_asset(&pool, "frozen", "s3://frozen").await;
    let broken = add_asset(&pool, "broken", "s3://broken").await;
    let switched = add_asset(&pool, "switched", "s3://switched").await;
    let saved = add_asset(&pool, "saved", "s3://saved").await;
    let good = add_asset(&pool, "good", "s3://good").await;
    // `frozen` stays inactive: no Dag reference activates it.
    sqlx::query(
        "insert into asset_active (name, uri) select name, uri from asset where name <> 'frozen'",
    )
    .execute(&pool)
    .await
    .expect("active");

    let condition = |name: &str| json!({"__type": "asset_all", "objects": [asset(name, &format!("s3://{name}"))]});
    let rollup_timetable = partitioned_timetable_with(
        condition("rollup"),
        json!([[asset("rollup", "s3://rollup"), rollup_min_two()]]),
        identity_mapper(),
    );
    add_dag(
        &pool,
        "dag_rollup",
        &document("dag_rollup", rollup_timetable.clone(), false),
        16,
        None,
        false,
        None,
    )
    .await;
    let frozen_timetable = partitioned_timetable(condition("frozen"));
    add_dag(
        &pool,
        "dag_frozen",
        &document("dag_frozen", frozen_timetable.clone(), false),
        16,
        None,
        false,
        None,
    )
    .await;
    let broken_timetable = partitioned_timetable(condition("broken"));
    add_dag(
        &pool,
        "dag_broken",
        &document("dag_broken", broken_timetable.clone(), false),
        16,
        None,
        false,
        None,
    )
    .await;
    // A corrupt compressed payload: the Dag cannot be read.
    sqlx::query(
        "update serialized_dag set data = null, data_compressed = $1 where dag_id = 'dag_broken'",
    )
    .bind(vec![0u8])
    .execute(&pool)
    .await
    .expect("corrupt");
    // The Dag switched to a plain asset schedule: its pending APDR was queued under the old
    // partitioned timetable.
    add_dag(
        &pool,
        "dag_switched",
        &document(
            "dag_switched",
            asset_triggered(condition("switched"), true),
            false,
        ),
        16,
        None,
        false,
        None,
    )
    .await;
    let saved_timetable = partitioned_timetable(condition("saved"));
    let mut saved_document = document("dag_saved", saved_timetable.clone(), false);
    saved_document["dag"]["tasks"][0]["__var"]["executor_config"] =
        json!({"__type": "unsupported.Type", "__var": {}});
    add_dag(&pool, "dag_saved", &saved_document, 16, None, false, None).await;
    let good_timetable = partitioned_timetable(condition("good"));
    add_dag(
        &pool,
        "dag_good",
        &document("dag_good", good_timetable.clone(), false),
        16,
        None,
        false,
        None,
    )
    .await;
    add_dag(
        &pool,
        "dag_time",
        &document("dag_time", cron_partition_timetable(), false),
        16,
        None,
        false,
        None,
    )
    .await;
    sqlx::query("update dag set timetable_partitioned = true where dag_id = 'dag_time'")
        .execute(&pool)
        .await
        .expect("partitioned time dag");
    for (dag_id, asset_id) in [
        ("dag_rollup", rollup_asset),
        ("dag_broken", broken),
        ("dag_switched", switched),
        ("dag_saved", saved),
        ("dag_good", good),
    ] {
        add_reference(&pool, dag_id, asset_id).await;
    }

    let rollup_event = add_event(&pool, rollup_asset).await;
    let frozen_event = add_event(&pool, frozen).await;
    let broken_event = add_event(&pool, broken).await;
    let switched_event = add_event(&pool, switched).await;
    let saved_event = add_event(&pool, saved).await;
    let good_event = add_event(&pool, good).await;

    // FIFO order: the row that fails in its savepoint comes before the good one.
    let saved_apdr = add_apdr(
        &pool,
        "dag_saved",
        "2024-01-01",
        None,
        Some(&partition_fingerprint(&saved_timetable)),
    )
    .await;
    add_key_log(
        &pool,
        saved_apdr,
        saved,
        saved_event,
        "2024-01-01",
        "2024-01-01",
        "dag_saved",
    )
    .await;
    let good_apdr = add_apdr(
        &pool,
        "dag_good",
        "2024-01-01",
        None,
        Some(&partition_fingerprint(&good_timetable)),
    )
    .await;
    add_key_log(
        &pool,
        good_apdr,
        good,
        good_event,
        "2024-01-01",
        "2024-01-01",
        "dag_good",
    )
    .await;
    let rollup_apdr = add_apdr(
        &pool,
        "dag_rollup",
        "2024-03-11",
        None,
        Some(&partition_fingerprint(&rollup_timetable)),
    )
    .await;
    add_key_log(
        &pool,
        rollup_apdr,
        rollup_asset,
        rollup_event,
        "2024-03-11T00:00:00",
        "2024-03-11",
        "dag_rollup",
    )
    .await;
    let frozen_apdr = add_apdr(
        &pool,
        "dag_frozen",
        "2024-01-01",
        None,
        Some(&partition_fingerprint(&frozen_timetable)),
    )
    .await;
    add_key_log(
        &pool,
        frozen_apdr,
        frozen,
        frozen_event,
        "2024-01-01",
        "2024-01-01",
        "dag_frozen",
    )
    .await;
    // Unreadable Dag: its fingerprint cannot be computed, so the row must never be dropped.
    let broken_apdr = add_apdr(
        &pool,
        "dag_broken",
        "2024-01-01",
        None,
        Some(&json!({"x": 1})),
    )
    .await;
    add_key_log(
        &pool,
        broken_apdr,
        broken,
        broken_event,
        "2024-01-01",
        "2024-01-01",
        "dag_broken",
    )
    .await;
    let switched_apdr = add_apdr(
        &pool,
        "dag_switched",
        "2024-01-01",
        None,
        Some(&partition_fingerprint(&partitioned_timetable(condition(
            "switched",
        )))),
    )
    .await;
    add_key_log(
        &pool,
        switched_apdr,
        switched,
        switched_event,
        "2024-01-01",
        "2024-01-01",
        "dag_switched",
    )
    .await;

    let scheduler = Scheduler::start(config()).await.expect("scheduler");
    scheduler
        .run_once()
        .await
        .expect("a broken row does not end the pass");

    // The good APDR after the failing one was still processed.
    assert_eq!(runs(&pool, "dag_good").await.len(), 1);
    assert_eq!(runs(&pool, "dag_saved").await.len(), 0);
    assert_eq!(pending_apdrs(&pool, "dag_saved").await, 1);
    // A Dag that cannot be read keeps its rows.
    assert_eq!(pending_apdrs(&pool, "dag_broken").await, 1);
    assert_eq!(key_logs(&pool, broken_apdr).await, 1);
    // A rollup waits for its wait policy (one of the week's days is not enough).
    assert_eq!(runs(&pool, "dag_rollup").await.len(), 0);
    // An inactive asset does not count, so the row is frozen.
    assert_eq!(runs(&pool, "dag_frozen").await.len(), 0);
    assert_eq!(pending_apdrs(&pool, "dag_frozen").await, 1);
    // A Dag that switched away from the partitioned timetable drops the stale APDR and its log.
    assert_eq!(pending_apdrs(&pool, "dag_switched").await, 0);
    assert_eq!(key_logs(&pool, switched_apdr).await, 0);
    assert_eq!(runs(&pool, "dag_switched").await.len(), 0);

    // The second upstream day satisfies the rollup; the reactivated asset unfreezes its row.
    let rollup_event2 = add_event(&pool, rollup_asset).await;
    add_key_log(
        &pool,
        rollup_apdr,
        rollup_asset,
        rollup_event2,
        "2024-03-12T00:00:00",
        "2024-03-11",
        "dag_rollup",
    )
    .await;
    sqlx::query("insert into asset_active (name, uri) values ('frozen', 's3://frozen')")
        .execute(&pool)
        .await
        .expect("reactivate");
    scheduler.run_once().await.expect("pass 2");
    assert_eq!(runs(&pool, "dag_rollup").await.len(), 1);
    assert_eq!(runs(&pool, "dag_frozen").await.len(), 1);

    // The partition-aware scheduled run: key, date, run id, and the slot advancing to the next
    // partition.
    sqlx::query(
        "update dag set next_dagrun = '2026-01-02T00:00:00Z', \
                        next_dagrun_data_interval_start = '2026-01-01T00:00:00Z', \
                        next_dagrun_data_interval_end = '2026-01-02T00:00:00Z', \
                        next_dagrun_create_after = '2026-01-02T00:00:00Z', \
                        next_dagrun_partition_key = '2026-01-01T00:00:00', \
                        next_dagrun_partition_date = '2026-01-01T00:00:00Z' \
          where dag_id = 'dag_time'",
    )
    .execute(&pool)
    .await
    .expect("time slot");
    scheduler.run_once().await.expect("pass 3");
    let time_runs: Vec<(String, Option<String>, Option<DateTime<Utc>>)> = sqlx::query_as(
        "select run_id, partition_key, partition_date from dag_run where dag_id = 'dag_time' order by id",
    )
    .fetch_all(&pool)
    .await
    .expect("time runs");
    assert_eq!(time_runs.len(), 1);
    assert_eq!(time_runs[0].1.as_deref(), Some("2026-01-01T00:00:00"));
    assert_eq!(
        time_runs[0].2,
        Some("2026-01-01T00:00:00Z".parse().expect("date"))
    );
    let prefix = "scheduled__2026-01-02T00:00:00+00:00__2026-01-01T00:00:00__";
    assert!(
        time_runs[0].0.starts_with(prefix),
        "run id {}",
        time_runs[0].0
    );
    assert_eq!(time_runs[0].0.len(), prefix.len() + 8, "random suffix");

    let advanced_key: Option<String> =
        sqlx::query_scalar("select next_dagrun_partition_key from dag where dag_id = 'dag_time'")
            .fetch_one(&pool)
            .await
            .expect("advanced key");
    let advanced_key = advanced_key.expect("the slot advanced to the next partition");
    assert_ne!(advanced_key, "2026-01-01T00:00:00");
    sqlx::query("update dag set next_dagrun_create_after = now() - interval '1 second' where dag_id = 'dag_time'")
        .execute(&pool)
        .await
        .expect("due");
    scheduler.run_once().await.expect("pass 4");
    let time_runs: Vec<(String, Option<String>)> = sqlx::query_as(
        "select run_id, partition_key from dag_run where dag_id = 'dag_time' order by id",
    )
    .fetch_all(&pool)
    .await
    .expect("time runs 2");
    assert_eq!(time_runs.len(), 2);
    assert_eq!(time_runs[1].1.as_deref(), Some(advanced_key.as_str()));
    assert!(
        time_runs[1].0.contains(&format!("__{advanced_key}__")),
        "run id {}",
        time_runs[1].0
    );
    scheduler.complete().await.expect("complete");
}
