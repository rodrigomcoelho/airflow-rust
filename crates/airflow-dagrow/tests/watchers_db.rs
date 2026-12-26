//! `assets::sync` watcher trigger writes against a scratch PostgreSQL database.
//!
//! Run with `AIRFLOW_DAGROW_DSN=postgres://airflow:airflow@localhost:PORT/scratch` and `--ignored`.

use airflow_dagrow::assets;
use serde_json::{Value, json};
use sqlx::PgPool;

const FERNET_KEY: &str = "LZaaFd1p1G6jnPLo8wcHUL83XNEd278L8gg_F-wo0p4=";

fn use_fernet_key() {
    // SAFETY: every test sets the same value; the process environment is only read.
    unsafe { std::env::set_var("AIRFLOW__CORE__FERNET_KEY", FERNET_KEY) };
}

/// Counts the statements sqlx emits, to prove a sync does not query once per asset.
mod statements {
    use std::sync::Once;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tracing::field::{Field, Visit};
    use tracing::{Event, Metadata, Subscriber};

    static WATCHER_STATEMENTS: AtomicUsize = AtomicUsize::new(0);

    struct Counter;

    impl Subscriber for Counter {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target().starts_with("sqlx::query")
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &Event<'_>) {
            let mut statement = Sql::default();
            event.record(&mut statement);
            if statement
                .sql
                .is_some_and(|sql| sql.contains("asset_watcher"))
            {
                WATCHER_STATEMENTS.fetch_add(1, Ordering::SeqCst);
            }
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[derive(Default)]
    struct Sql {
        sql: Option<String>,
    }

    impl Visit for Sql {
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "db.statement" {
                self.sql = Some(value.to_string());
            }
        }

        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "db.statement" {
                self.sql = Some(format!("{value:?}"));
            }
        }
    }

    /// Runs `work` and returns how many of its statements touched `asset_watcher`. The counter is
    /// process-global: the DB tests run one at a time (`--test-threads=1`).
    pub async fn watcher_statements(work: impl std::future::Future<Output = ()>) -> usize {
        static INSTALL: Once = Once::new();
        INSTALL.call_once(|| {
            tracing::subscriber::set_global_default(Counter).expect("subscriber");
        });
        WATCHER_STATEMENTS.store(0, Ordering::SeqCst);
        work.await;
        WATCHER_STATEMENTS.load(Ordering::SeqCst)
    }
}

fn watcher(name: &str, classpath: &str, kwargs: Value) -> Value {
    json!({"name": name, "trigger": {"classpath": classpath, "kwargs": kwargs}})
}

fn asset(name: &str, watchers: Vec<Value>) -> Value {
    json!({
        "__type": "asset",
        "name": name,
        "uri": format!("s3://{name}"),
        "group": "asset",
        "extra": {},
        "watchers": watchers,
    })
}

fn dag(dag_id: &str, assets: Vec<Value>) -> Value {
    json!({
        "__version__": 3,
        "dag": {
            "dag_id": dag_id,
            "is_paused_upon_creation": false,
            "tasks": [],
            "timetable": {
                "__type": "airflow.timetables.simple.AssetTriggeredTimetable",
                "__var": {"asset_condition": {"__type": "asset_all", "objects": assets}},
            },
            "tags": [],
        }
    })
}

async fn insert_dag(pool: &PgPool, dag_id: &str, paused: bool, stale: bool) {
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_stale, timetable_type, partition_mapper_info,
                         max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits, bundle_name)
        values ($1, $2, $3, 't', '{}'::json, 16, 0, false, 'b')
        on conflict (dag_id) do update
           set is_paused = excluded.is_paused, is_stale = excluded.is_stale
        "#,
    )
    .bind(dag_id)
    .bind(paused)
    .bind(stale)
    .execute(pool)
    .await
    .expect("dag row");
}

async fn sync(pool: &PgPool, documents: &[(&str, &Value)]) {
    let collected = assets::collect(documents).expect("collect");
    let mut tx = pool.begin().await.expect("begin");
    assets::sync(&mut tx, &collected, "b").await.expect("sync");
    tx.commit().await.expect("commit");
}

/// `(id, classpath, kwargs, queue, team_name)`, oldest first.
async fn triggers(pool: &PgPool) -> Vec<(i32, String, String, Option<String>, Option<String>)> {
    sqlx::query_as("select id, classpath, kwargs, queue, team_name from trigger order by id")
        .fetch_all(pool)
        .await
        .expect("triggers")
}

/// `(asset, watcher name, trigger id)`, by asset then trigger.
async fn watchers(pool: &PgPool) -> Vec<(String, String, i32)> {
    sqlx::query_as(
        "select a.name || '|' || a.uri, aw.name, aw.trigger_id
           from asset_watcher aw join asset a on a.id = aw.asset_id
          order by 1, 3",
    )
    .fetch_all(pool)
    .await
    .expect("watchers")
}

fn decrypt(stored: &str) -> Value {
    let plaintext = airflow_fernet::decrypt(stored, FERNET_KEY).expect("decrypt");
    serde_json::from_slice(&plaintext).expect("kwargs json")
}

async fn scratch() -> (airflow_db::scratch::ScratchDatabase, PgPool) {
    let dsn = std::env::var("AIRFLOW_DAGROW_DSN").expect("AIRFLOW_DAGROW_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool().clone();
    sqlx::query("insert into dag_bundle (name, active) values ('b', true)")
        .execute(&pool)
        .await
        .expect("bundle");
    use_fernet_key();
    (scratch, pool)
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn an_active_asset_writes_its_watcher_trigger() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let document = dag(
        "watch",
        vec![asset(
            "a",
            vec![watcher("w", "t.Watch", json!({"path": "/tmp/x"}))],
        )],
    );
    sync(&pool, &[("watch", &document)]).await;

    let triggers = triggers(&pool).await;
    assert_eq!(triggers.len(), 1);
    assert_eq!(triggers[0].1, "t.Watch");
    assert_eq!(decrypt(&triggers[0].2), json!({"path": "/tmp/x"}));
    assert_eq!(triggers[0].3, None, "no queue");
    assert_eq!(triggers[0].4, None, "no team");
    assert_eq!(
        watchers(&pool).await,
        vec![("a|s3://a".to_string(), "w".to_string(), triggers[0].0)]
    );
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn a_paused_or_stale_dag_has_no_watcher() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "paused", true, false).await;
    insert_dag(&pool, "stale", false, true).await;
    let paused = dag(
        "paused",
        vec![asset("a", vec![watcher("w", "t.T", json!({}))])],
    );
    let stale = dag(
        "stale",
        vec![asset("b", vec![watcher("w", "t.T", json!({}))])],
    );
    sync(&pool, &[("paused", &paused), ("stale", &stale)]).await;

    assert!(triggers(&pool).await.is_empty());
    assert!(watchers(&pool).await.is_empty());
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn a_second_parse_without_changes_writes_nothing() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let document = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({"path": "/x"}))])],
    );
    sync(&pool, &[("watch", &document)]).await;
    let first = triggers(&pool).await;
    let first_watchers = watchers(&pool).await;

    sync(&pool, &[("watch", &document)]).await;
    assert_eq!(triggers(&pool).await, first, "no trigger row is touched");
    assert_eq!(watchers(&pool).await, first_watchers);
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn changed_kwargs_replace_the_watcher_and_create_a_new_trigger() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let before = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({"path": "/a"}))])],
    );
    sync(&pool, &[("watch", &before)]).await;
    let old = triggers(&pool).await[0].0;

    let after = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({"path": "/b"}))])],
    );
    sync(&pool, &[("watch", &after)]).await;
    let rows = triggers(&pool).await;
    // The reference never deletes the old trigger row itself: the triggerer's clean_unused does.
    assert_eq!(rows.len(), 2);
    let new = rows[1].0;
    assert_eq!(decrypt(&rows[1].2), json!({"path": "/b"}));
    assert_eq!(
        watchers(&pool).await,
        vec![("a|s3://a".to_string(), "w".to_string(), new)]
    );
    assert_ne!(old, new);
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn a_watcher_rename_updates_the_row_in_place() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let before = dag(
        "watch",
        vec![asset(
            "a",
            vec![watcher("old", "t.T", json!({"path": "/x"}))],
        )],
    );
    sync(&pool, &[("watch", &before)]).await;
    let trigger_id = triggers(&pool).await[0].0;

    let after = dag(
        "watch",
        vec![asset(
            "a",
            vec![watcher("new", "t.T", json!({"path": "/x"}))],
        )],
    );
    sync(&pool, &[("watch", &after)]).await;
    assert_eq!(triggers(&pool).await.len(), 1, "same trigger identity");
    assert_eq!(
        watchers(&pool).await,
        vec![("a|s3://a".to_string(), "new".to_string(), trigger_id)]
    );
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn two_assets_sharing_a_trigger_in_one_sync_get_one_row() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let shared = watcher("shared", "t.T", json!({"path": "/x"}));
    let document = dag(
        "watch",
        vec![asset("a", vec![shared.clone()]), asset("b", vec![shared])],
    );
    sync(&pool, &[("watch", &document)]).await;
    assert_eq!(triggers(&pool).await.len(), 1);
    assert_eq!(watchers(&pool).await.len(), 2);
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn two_files_sharing_a_trigger_get_one_row_each() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "first", false, false).await;
    insert_dag(&pool, "second", false, false).await;
    let shared = watcher("shared", "t.T", json!({"path": "/x"}));
    let first = dag("first", vec![asset("a", vec![shared.clone()])]);
    let second = dag("second", vec![asset("b", vec![shared])]);
    sync(&pool, &[("first", &first)]).await;
    sync(&pool, &[("second", &second)]).await;
    // The reference looks a trigger up by its encrypted kwargs; Fernet is randomized, so the
    // second sync cannot find the first row and creates its own.
    assert_eq!(triggers(&pool).await.len(), 2);
    assert_eq!(watchers(&pool).await.len(), 2);
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn a_file_without_the_watcher_removes_it() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "first", false, false).await;
    insert_dag(&pool, "second", false, false).await;
    let with_watcher = dag(
        "first",
        vec![asset("a", vec![watcher("w", "t.T", json!({}))])],
    );
    sync(&pool, &[("first", &with_watcher)]).await;
    assert_eq!(watchers(&pool).await.len(), 1);

    // The same asset in another file, without a watcher: that file's asset definition wins.
    let without = dag("second", vec![asset("a", vec![])]);
    sync(&pool, &[("second", &without)]).await;
    assert!(watchers(&pool).await.is_empty());
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn a_queue_change_alone_does_not_touch_the_trigger() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let before = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({"path": "/x"}))])],
    );
    sync(&pool, &[("watch", &before)]).await;
    let first = triggers(&pool).await;

    // The queue is not part of `BaseEventTrigger.hash`: the row keeps its queue.
    let after = dag(
        "watch",
        vec![asset(
            "a",
            vec![json!({"name": "w", "trigger": {
                "classpath": "t.T", "kwargs": {"path": "/x"}, "queue": "q"}})],
        )],
    );
    sync(&pool, &[("watch", &after)]).await;
    assert_eq!(triggers(&pool).await, first);
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn an_orphan_asset_loses_its_watchers() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let document = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({}))])],
    );
    sync(&pool, &[("watch", &document)]).await;
    assert_eq!(watchers(&pool).await.len(), 1);

    // The Dag stops scheduling the asset: its reference is deleted and the asset is no longer
    // part of the file, so the watcher of the now orphaned asset is dropped. The file still has
    // an asset, or the reference sync is skipped entirely.
    let other = dag("watch", vec![asset("c", vec![])]);
    sync(&pool, &[("watch", &other)]).await;
    assert!(watchers(&pool).await.is_empty());
    let assets: i64 = sqlx::query_scalar("select count(*) from asset")
        .fetch_one(&pool)
        .await
        .expect("assets");
    assert_eq!(assets, 2, "the orphaned asset row stays");
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn a_watcher_queue_is_written_on_the_trigger() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let document = dag(
        "watch",
        vec![asset(
            "a",
            vec![json!({"name": "w", "trigger": {
                "classpath": "t.T", "kwargs": {}, "queue": "my_q"}})],
        )],
    );
    sync(&pool, &[("watch", &document)]).await;
    let rows = triggers(&pool).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].3.as_deref(), Some("my_q"));
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn the_bundle_team_is_copied_onto_the_trigger() {
    let (_scratch, pool) = scratch().await;
    // Only this test turns multi-team on; DB tests run one at a time with --test-threads=1.
    unsafe { std::env::set_var("AIRFLOW__CORE__MULTI_TEAM", "true") };
    sqlx::query("insert into team (name) values ('blue')")
        .execute(&pool)
        .await
        .expect("team");
    sqlx::query("insert into dag_bundle_team (dag_bundle_name, team_name) values ('b', 'blue')")
        .execute(&pool)
        .await
        .expect("bundle team");
    insert_dag(&pool, "watch", false, false).await;
    let document = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({}))])],
    );
    sync(&pool, &[("watch", &document)]).await;
    let rows = triggers(&pool).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].4.as_deref(), Some("blue"));
    unsafe { std::env::remove_var("AIRFLOW__CORE__MULTI_TEAM") };
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn an_inactive_asset_keeps_its_history_but_loses_its_watcher() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let document = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({}))])],
    );
    sync(&pool, &[("watch", &document)]).await;
    assert_eq!(watchers(&pool).await.len(), 1);

    // Pausing the only Dag that schedules the asset removes the watcher on the next parse.
    sqlx::query("update dag set is_paused = true where dag_id = 'watch'")
        .execute(&pool)
        .await
        .expect("pause");
    sync(&pool, &[("watch", &document)]).await;
    assert!(watchers(&pool).await.is_empty());
    let assets: i64 = sqlx::query_scalar("select count(*) from asset")
        .fetch_one(&pool)
        .await
        .expect("assets");
    assert_eq!(assets, 1, "the asset row stays");
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn an_unreadable_stored_watcher_is_replaced() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let document = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({"path": "/x"}))])],
    );
    sync(&pool, &[("watch", &document)]).await;

    // A rotated Fernet key: the stored trigger kwargs no longer decrypt. The row must not be
    // compared against a partial set and kept forever next to the new one.
    sqlx::query("update trigger set kwargs = 'gAAAAABnot-a-token'")
        .execute(&pool)
        .await
        .expect("rotate the stored kwargs");
    sync(&pool, &[("watch", &document)]).await;

    let rows = triggers(&pool).await;
    assert_eq!(rows.len(), 2, "the unreadable trigger row is history");
    let watchers = watchers(&pool).await;
    assert_eq!(watchers.len(), 1, "the unreadable watcher is gone");
    assert_eq!(watchers[0].2, rows[1].0, "the watcher moved to the new row");
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn an_unreadable_stored_watcher_is_removed_when_the_dag_drops_it() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let with_watcher = dag(
        "watch",
        vec![asset("a", vec![watcher("w", "t.T", json!({"path": "/x"}))])],
    );
    sync(&pool, &[("watch", &with_watcher)]).await;
    sqlx::query("update trigger set kwargs = 'gAAAAABnot-a-token'")
        .execute(&pool)
        .await
        .expect("rotate the stored kwargs");

    let without = dag("watch", vec![asset("a", vec![])]);
    sync(&pool, &[("watch", &without)]).await;
    assert!(watchers(&pool).await.is_empty());
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGROW_DSN"]
async fn the_watcher_read_is_one_statement_for_every_asset() {
    let (_scratch, pool) = scratch().await;
    insert_dag(&pool, "watch", false, false).await;
    let assets: Vec<Value> = (0..10)
        .map(|index| {
            asset(
                &format!("a{index}"),
                vec![watcher("w", "t.T", json!({"path": "/x"}))],
            )
        })
        .collect();
    let document = dag("watch", assets);
    // The first parse writes the rows; the second one must only read them.
    sync(&pool, &[("watch", &document)]).await;
    let counted = statements::watcher_statements(async {
        sync(&pool, &[("watch", &document)]).await;
    })
    .await;
    // One query for the stored watchers of all assets, one for the orphans: ten assets cost
    // the same as one.
    assert_eq!(counted, 2);

    // A file without assets runs at most the orphan query.
    let empty = dag("watch", vec![]);
    sync(&pool, &[("watch", &empty)]).await;
    let counted = statements::watcher_statements(async {
        sync(&pool, &[("watch", &empty)]).await;
    })
    .await;
    assert_eq!(counted, 1);
}
