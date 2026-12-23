//! The partition queue of `register_asset_change` against a real schema.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_ASSETS_DSN`. Each test creates
//! its own scratch database from `crates/airflow-db/assets/schema.sql` and drops it at the end,
//! so the configured database is never touched.

use std::sync::Arc;
use std::time::Duration;

use airflow_assets::events::{AssetChange, register_asset_change};
use airflow_db::scratch::ScratchDatabase;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

const ASSET: i32 = 9001;
const ASSET_NAME: &str = "db_test_asset";
const ASSET_URI: &str = "s3://db-test/asset";

async fn scratch() -> ScratchDatabase {
    let dsn = std::env::var("AIRFLOW_ASSETS_DSN").expect("AIRFLOW_ASSETS_DSN");
    ScratchDatabase::migrated(&dsn).await
}

fn mapper(type_name: &str, var: Value) -> Value {
    json!({"__type": type_name, "__var": var})
}

fn identity() -> Value {
    mapper(
        "airflow.partition_mappers.identity.IdentityMapper",
        json!({}),
    )
}

fn timetable(partition_mapper: Value, batch: bool) -> Value {
    json!({
        "asset_condition": {"__type": "asset", "name": ASSET_NAME, "uri": ASSET_URI,
                            "group": "asset", "extra": {}},
        "default_partition_mapper": partition_mapper,
        "batch_asset_events": batch,
    })
}

fn fan_out_week(max_downstream_keys: Option<u64>) -> Value {
    let mut var = json!({
        "upstream_mapper": mapper("airflow.partition_mappers.temporal.StartOfWeekMapper", json!({})),
        "window": {"__type": "airflow.partition_mappers.window.WeekWindow",
                   "__var": {"direction": "forward"}},
        "downstream_mapper": mapper("airflow.partition_mappers.temporal.StartOfDayMapper", json!({})),
    });
    if let Some(cap) = max_downstream_keys {
        var["max_downstream_keys"] = json!(cap);
    }
    mapper("airflow.partition_mappers.temporal.FanOutMapper", var)
}

async fn seed(pool: &PgPool) {
    sqlx::query("insert into dag_bundle (name) values ('dags-folder') on conflict do nothing")
        .execute(pool)
        .await
        .expect("bundle");
    sqlx::query(
        "insert into asset (id, name, uri, \"group\", extra, created_at, updated_at) \
         values ($1, $2, $3, 'asset', '{}', now(), now())",
    )
    .bind(ASSET)
    .bind(ASSET_NAME)
    .bind(ASSET_URI)
    .execute(pool)
    .await
    .expect("asset");
}

/// A partition-aware consumer of ASSET whose serialized timetable carries `timetable`.
async fn consumer(pool: &PgPool, dag_id: &str, timetable: Value) {
    sqlx::query(
        "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, \
                          timetable_partitioned, partition_mapper_info, max_active_tasks, \
                          max_consecutive_failed_dag_runs, has_task_concurrency_limits) \
         values ($1, false, false, 'dags-folder', '/opt/airflow/dags/test.py', \
                 'airflow.timetables.simple.PartitionedAssetTimetable', true, '[]', 16, 0, false)",
    )
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("dag");
    let version = Uuid::new_v4();
    sqlx::query(
        "insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated) \
         values ($1, 1, $2, 'dags-folder', now(), now())",
    )
    .bind(version)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("dag version");
    let data = json!({"dag": {"dag_id": dag_id, "timetable": {
        "__type": "airflow.timetables.simple.PartitionedAssetTimetable", "__var": timetable}}});
    sqlx::query(
        "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) \
         values ($1, $2, $3, now(), now(), 'hash', $4)",
    )
    .bind(Uuid::new_v4())
    .bind(dag_id)
    .bind(&data)
    .bind(version)
    .execute(pool)
    .await
    .expect("serialized dag");
    sqlx::query(
        "insert into dag_schedule_asset_reference \
           (asset_id, dag_id, allow_producer_teams, allow_global_producers, created_at, updated_at) \
         values ($1, $2, '[]', true, now(), now())",
    )
    .bind(ASSET)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("reference");
}

async fn emit(pool: &PgPool, key: Option<&str>, date: Option<DateTime<Utc>>) {
    let mut tx = pool.begin().await.expect("begin");
    register_asset_change(
        &mut tx,
        &AssetChange {
            asset_id: ASSET,
            extra: None,
            partition_key: key,
            partition_date: date,
            source: None,
            source_alias_names: &[],
            teams: None,
        },
    )
    .await
    .expect("register");
    tx.commit().await.expect("commit");
}

async fn pending(pool: &PgPool) -> Vec<(String, String, Option<DateTime<Utc>>)> {
    sqlx::query_as(
        "select target_dag_id, partition_key, partition_date \
           from asset_partition_dag_run order by target_dag_id, partition_key",
    )
    .fetch_all(pool)
    .await
    .expect("pending rows")
}

async fn key_log(pool: &PgPool) -> Vec<(String, String)> {
    sqlx::query_as(
        "select target_dag_id, target_partition_key \
           from partitioned_asset_key_log order by 1, 2",
    )
    .fetch_all(pool)
    .await
    .expect("key log")
}

async fn log_rows(pool: &PgPool) -> Vec<(String, String)> {
    sqlx::query_as("select event, coalesce(extra, '') from log order by id")
        .fetch_all(pool)
        .await
        .expect("log rows")
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn fan_out_queues_one_pending_row_per_key() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    consumer(pool, "fan_out_dag", timetable(fan_out_week(None), false)).await;

    emit(pool, Some("2026-03-13T10:42:15"), None).await;

    let keys: Vec<String> = pending(pool)
        .await
        .into_iter()
        .map(|(dag_id, key, _)| {
            assert_eq!(dag_id, "fan_out_dag");
            key
        })
        .collect();
    let week: Vec<String> = (9..=15).map(|day| format!("2026-03-{day:02}")).collect();
    assert_eq!(keys, week);
    assert_eq!(key_log(pool).await.len(), 7);
    assert!(log_rows(pool).await.is_empty());
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn rollup_product_and_chain_each_map_through_their_builtin() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;

    async fn assert_maps(
        pool: &PgPool,
        dag_id: &str,
        partition_mapper: Value,
        key: &str,
        expected: &str,
    ) {
        consumer(pool, dag_id, timetable(partition_mapper, true)).await;
        emit(pool, Some(key), None).await;
        assert_eq!(
            pending(pool).await,
            vec![(dag_id.to_string(), expected.to_string(), None)],
            "{dag_id}"
        );
        assert_eq!(key_log(pool).await.len(), 1, "{dag_id}");
        assert!(log_rows(pool).await.is_empty(), "{dag_id}");
        // Only this consumer takes part in the next case.
        sqlx::query("delete from dag_schedule_asset_reference")
            .execute(pool)
            .await
            .expect("detach consumer");
        sqlx::query("delete from partitioned_asset_key_log")
            .execute(pool)
            .await
            .expect("clear key log");
        sqlx::query("delete from asset_partition_dag_run")
            .execute(pool)
            .await
            .expect("clear pending");
    }

    assert_maps(
        pool,
        "rollup_dag",
        mapper(
            "airflow.partition_mappers.base.RollupMapper",
            json!({
                "upstream_mapper": mapper("airflow.partition_mappers.temporal.StartOfDayMapper", json!({})),
                "window": {"__type": "airflow.partition_mappers.window.DayWindow", "__var": {}},
                "wait_policy": {"__type": "airflow.partition_mappers.wait_policy.WaitForAll", "__var": {}},
            }),
        ),
        "2026-03-13T10:42:15",
        "2026-03-13",
    )
    .await;
    assert_maps(
        pool,
        "product_dag",
        mapper(
            "airflow.partition_mappers.product.ProductMapper",
            json!({"delimiter": "|", "mappers": [identity(),
                mapper("airflow.partition_mappers.temporal.StartOfDayMapper", json!({}))]}),
        ),
        "us|2026-03-13T10:42:15",
        "us|2026-03-13",
    )
    .await;
    assert_maps(
        pool,
        "chain_dag",
        mapper(
            "airflow.partition_mappers.chain.ChainMapper",
            json!({"mappers": [
                mapper("airflow.partition_mappers.temporal.StartOfDayMapper", json!({})),
                mapper("airflow.partition_mappers.temporal.StartOfMonthMapper",
                       json!({"input_format": "%Y-%m-%d"})),
            ]}),
        ),
        "2026-03-13T10:42:15",
        "2026-03",
    )
    .await;
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn partition_date_is_carried_only_by_the_identity_mapper() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    consumer(pool, "carry_dag", timetable(identity(), false)).await;
    consumer(
        pool,
        "derive_dag",
        timetable(
            mapper(
                "airflow.partition_mappers.temporal.StartOfDayMapper",
                json!({}),
            ),
            false,
        ),
    )
    .await;
    let date = DateTime::parse_from_rfc3339("2026-03-13T00:00:00Z")
        .expect("date")
        .with_timezone(&Utc);

    emit(pool, Some("2026-03-13T10:42:15"), Some(date)).await;

    let rows = pending(pool).await;
    assert_eq!(
        rows[0],
        (
            "carry_dag".to_string(),
            "2026-03-13T10:42:15".to_string(),
            Some(date)
        )
    );
    assert_eq!(
        rows[1],
        ("derive_dag".to_string(), "2026-03-13".to_string(), None)
    );
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn a_fan_out_above_the_cap_queues_nothing_for_that_dag() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    // Seven keys from the week window, capped at three by the mapper itself.
    consumer(pool, "capped_dag", timetable(fan_out_week(Some(3)), true)).await;
    consumer(pool, "uncapped_dag", timetable(fan_out_week(None), true)).await;

    emit(pool, Some("2026-03-13T10:42:15"), None).await;

    let rows = pending(pool).await;
    assert_eq!(rows.len(), 7, "only the uncapped consumer is queued");
    assert!(rows.iter().all(|(dag_id, _, _)| dag_id == "uncapped_dag"));
    let logs = log_rows(pool).await;
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].0, "partition fan-out exceeded");
    assert!(logs[0].1.contains("max_downstream_keys=3"), "{}", logs[0].1);
    assert!(logs[0].1.contains("capped_dag"));
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn a_bad_key_writes_the_mapping_failed_row_and_no_pending_row() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    consumer(
        pool,
        "allowed_dag",
        timetable(
            mapper(
                "airflow.partition_mappers.allowed_key.AllowedKeyMapper",
                json!({"allowed_keys": ["a"]}),
            ),
            true,
        ),
    )
    .await;

    emit(pool, Some("b"), None).await;

    assert!(pending(pool).await.is_empty());
    assert!(key_log(pool).await.is_empty());
    let logs = log_rows(pool).await;
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].0, "failed to map partition_key");
    assert!(logs[0].1.contains("not in allowed keys"), "{}", logs[0].1);
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn an_unsupported_mapper_is_logged_once_and_the_good_consumer_is_queued() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    consumer(pool, "good_dag", timetable(identity(), false)).await;
    consumer(
        pool,
        "custom_dag",
        timetable(mapper("plugins.custom.MyMapper", json!({})), false),
    )
    .await;
    consumer(
        pool,
        "directive_dag",
        timetable(
            mapper(
                "airflow.partition_mappers.temporal.StartOfDayMapper",
                json!({"output_format": "%Y-%b-%d"}),
            ),
            false,
        ),
    )
    .await;

    emit(pool, Some("2026-03-13T10:42:15"), None).await;

    assert_eq!(
        pending(pool).await,
        vec![(
            "good_dag".to_string(),
            "2026-03-13T10:42:15".to_string(),
            None
        )]
    );
    assert_eq!(
        key_log(pool).await,
        vec![("good_dag".to_string(), "2026-03-13T10:42:15".to_string())]
    );
    let logs = log_rows(pool).await;
    assert_eq!(logs.len(), 2, "one row per unsupported consumer: {logs:?}");
    assert!(
        logs.iter()
            .all(|(event, _)| event == "unsupported partition mapper")
    );
    assert!(logs.iter().any(
        |(_, extra)| extra.contains("custom_dag") && extra.contains("plugins.custom.MyMapper")
    ));
    assert!(
        logs.iter()
            .any(|(_, extra)| extra.contains("directive_dag") && extra.contains("%b"))
    );
    assert!(
        logs.iter()
            .all(|(_, extra)| !extra.contains("failed to map"))
    );
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn two_events_for_the_same_keys_do_not_duplicate_pending_rows_or_deadlock() {
    let scratch = scratch().await;
    let pool = scratch.pool().clone();
    seed(&pool).await;
    consumer(&pool, "concurrent_dag", timetable(fan_out_week(None), true)).await;

    let spawn_emit = || {
        let pool = pool.clone();
        tokio::spawn(async move { emit(&pool, Some("2026-03-13T10:42:15"), None).await })
    };
    let (first, second) = (spawn_emit(), spawn_emit());
    tokio::time::timeout(Duration::from_secs(30), async {
        first.await.expect("first event");
        second.await.expect("second event");
    })
    .await
    .expect("two events for the same keys must not deadlock");

    assert_eq!(pending(&pool).await.len(), 7, "one pending row per key");
    assert_eq!(key_log(&pool).await.len(), 14, "each event logs every key");
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn duplicate_downstream_keys_are_not_collapsed() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    // A month window formatted back to its month: 31 days, one downstream key each.
    let collapsing = mapper(
        "airflow.partition_mappers.temporal.FanOutMapper",
        json!({
            "upstream_mapper": mapper("airflow.partition_mappers.temporal.StartOfMonthMapper", json!({})),
            "window": {"__type": "airflow.partition_mappers.window.MonthWindow",
                       "__var": {"direction": "forward"}},
            "downstream_mapper": mapper("airflow.partition_mappers.temporal.StartOfMonthMapper", json!({})),
        }),
    );
    consumer(
        pool,
        "collapsing_batched",
        timetable(collapsing.clone(), true),
    )
    .await;
    consumer(pool, "collapsing_per_event", timetable(collapsing, false)).await;

    emit(pool, Some("2026-03-13T10:42:15"), None).await;

    let rows = pending(pool).await;
    // 3.4.1 keeps every occurrence: batched reuses one APDR per key, per-event creates one each.
    assert_eq!(
        rows.iter()
            .filter(|(dag, _, _)| dag == "collapsing_batched")
            .count(),
        1
    );
    assert_eq!(
        rows.iter()
            .filter(|(dag, _, _)| dag == "collapsing_per_event")
            .count(),
        31
    );
    assert_eq!(key_log(pool).await.len(), 62);
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn key_log_rows_point_at_the_ids_this_event_inserted() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    consumer(pool, "own_ids_dag", timetable(identity(), false)).await;
    // A pending row of the same key with a higher id: to a read-back after the insert, a
    // transaction committing one between those two statements looks exactly like this.
    let newer: i32 = sqlx::query_scalar(
        "insert into asset_partition_dag_run
             (id, target_dag_id, created_dag_run_id, partition_key, pending_partition_key,
              partition_date, rollup_fingerprint, created_at, updated_at)
         values (2147483000, 'own_ids_dag', null, '2026-01-05', null, null, '{}', now(), now())
         returning id",
    )
    .fetch_one(pool)
    .await
    .expect("newer pending row");

    emit(pool, Some("2026-01-05"), None).await;

    let logged: Vec<i32> =
        sqlx::query_scalar("select asset_partition_dag_run_id from partitioned_asset_key_log")
            .fetch_all(pool)
            .await
            .expect("key log");
    let own: i32 = sqlx::query_scalar("select id from asset_partition_dag_run where id <> $1")
        .bind(newer)
        .fetch_one(pool)
        .await
        .expect("own row");
    assert_eq!(
        logged,
        vec![own],
        "the key log points at the row this event inserted, never at a newer one"
    );
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn a_reused_pending_row_reconciles_its_partition_date() {
    let scratch = scratch().await;
    let pool = scratch.pool().clone();
    seed(&pool).await;
    consumer(&pool, "date_dag", timetable(identity(), true)).await;
    let date = |value: &str| {
        DateTime::parse_from_rfc3339(value)
            .expect("date")
            .with_timezone(&Utc)
    };
    let key = "2026-01-05";
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let spawn = |value: &'static str| {
        let pool = pool.clone();
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            emit(&pool, Some(key), Some(date(value))).await;
        })
    };
    let (first, second) = (spawn("2026-01-01T00:00:00Z"), spawn("2026-02-01T00:00:00Z"));
    first.await.expect("first event");
    second.await.expect("second event");
    let rows = pending(&pool).await;
    assert_eq!(rows.len(), 1, "both events share the pending row");
    assert_eq!(
        rows[0].2, None,
        "two different carried dates suppress the stored one"
    );

    // The sequential states, which need no race: an empty date is adopted, an agreeing one
    // kept, a disagreeing one suppressed.
    let third = date("2026-03-01T00:00:00Z");
    emit(&pool, Some(key), Some(third)).await;
    assert_eq!(pending(&pool).await[0].2, Some(third));
    emit(&pool, Some(key), Some(third)).await;
    assert_eq!(pending(&pool).await[0].2, Some(third));
    emit(&pool, Some(key), Some(date("2026-04-01T00:00:00Z"))).await;
    assert_eq!(pending(&pool).await[0].2, None);
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_ASSETS_DSN"]
async fn a_thousand_key_fan_out_is_one_batch() {
    let scratch = scratch().await;
    let pool = scratch.pool();
    seed(pool).await;
    let segments: Vec<String> = (0..1000).map(|index| format!("s{index:04}")).collect();
    let fan_out = mapper(
        "airflow.partition_mappers.temporal.FanOutMapper",
        json!({
            "upstream_mapper": identity(),
            "window": {"__type": "airflow.partition_mappers.window.SegmentWindow",
                       "__var": {"segments": segments}},
            "downstream_mapper": identity(),
        }),
    );
    consumer(pool, "wide_dag", timetable(fan_out, true)).await;

    tokio::time::timeout(Duration::from_secs(60), emit(pool, Some("anything"), None))
        .await
        .expect("a 1000-key fan-out completes");

    assert_eq!(pending(pool).await.len(), 1000);
    assert_eq!(key_log(pool).await.len(), 1000);
}
