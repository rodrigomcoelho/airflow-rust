//! DB-backed tests for the routes ported in this PR.

use airflow_db::scratch::ScratchDatabase;
use airflow_execution::ExecutionError;
use airflow_execution::callback;
use airflow_execution::connection_tests;
use sqlx::PgPool;
use sqlx::Row;

const CB: &str = "00000000-0000-4000-8000-0000000000c1";
const CT: &str = "00000000-0000-4000-8000-0000000000c2";

async fn seed(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into callback (id, type, fetch_method, data, state, priority_weight, created_at, bundle_name)
        values ('{CB}'::uuid, 'executor', 'import_path', '{{}}'::jsonb, 'queued', 1, now(), null)
        on conflict (id) do nothing;
        insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at,
                                            commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted)
        values ('{CT}'::uuid, 'tok', 'conn_x', 'pending', 'generic', now(), now(), true, false, false, false)
        on conflict (id) do nothing;
        insert into connection (conn_id, conn_type, is_encrypted, is_extra_encrypted)
        values ('conn_x', 'generic', false, false) on conflict do nothing;
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn callback_exchange_is_single_use() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN").expect("AIRFLOW_EXECUTION_DSN");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    seed(pool).await;

    // refresh None gives an error AND the row stays queued
    let err = callback::run(pool, None, CB).await.unwrap_err();
    assert!(matches!(err, ExecutionError::Internal(_)));
    let state: String = sqlx::query_scalar("select state from callback where id = $1::uuid")
        .bind(CB)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(state, "queued");

    let refresh = airflow_execution::Refresh {
        secret: "test-secret".to_string(),
        issuer: Some("airflow".to_string()),
        audience: "urn:airflow.apache.org:task".to_string(),
        ttl_secs: 600,
    };
    let token = callback::run(pool, Some(&refresh), CB)
        .await
        .expect("first exchange");
    assert!(!token.is_empty());

    let second = callback::run(pool, Some(&refresh), CB).await.unwrap_err();
    match second {
        ExecutionError::Conflict(v) => {
            assert_eq!(v["reason"], "invalid_state");
            assert_eq!(v["previous_state"], "running");
        }
        other => panic!("expected conflict, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn callback_concurrent_exchange_one_wins() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN").expect("AIRFLOW_EXECUTION_DSN");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"insert into callback (id, type, fetch_method, data, state, priority_weight, created_at, bundle_name)
           values ('{CB}'::uuid, 'executor', 'import_path', '{{}}'::jsonb, 'queued', 1, now(), null)
           on conflict (id) do update set state='queued'"#
    )))
    .execute(pool)
    .await
    .expect("seed");
    let refresh = std::sync::Arc::new(airflow_execution::Refresh {
        secret: "test-secret".to_string(),
        issuer: Some("airflow".to_string()),
        audience: "urn:airflow.apache.org:task".to_string(),
        ttl_secs: 600,
    });
    let pool1 = pool.clone();
    let pool2 = pool.clone();
    let refresh1 = refresh.clone();
    let refresh2 = refresh.clone();
    let h1 = tokio::spawn(async move { callback::run(&pool1, Some(refresh1.as_ref()), CB).await });
    let h2 = tokio::spawn(async move { callback::run(&pool2, Some(refresh2.as_ref()), CB).await });
    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    let mut ok = 0;
    let mut conflict = 0;
    for r in [r1, r2] {
        match r {
            Ok(_) => ok += 1,
            Err(ExecutionError::Conflict(v)) => {
                assert_eq!(v["reason"], "invalid_state");
                conflict += 1;
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert_eq!(ok, 1);
    assert_eq!(conflict, 1);
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn commit_update_does_not_change_team_name() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN").expect("AIRFLOW_EXECUTION_DSN");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    let id = "00000000-0000-4000-8000-0000000000c3";
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into team (name) values ('team_a'), ('team_b') on conflict do nothing;
        insert into connection (conn_id, conn_type, team_name, is_encrypted, is_extra_encrypted)
        values ('conn_team', 'generic', 'team_a', false, false)
        on conflict do nothing;
        insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at,
                                            commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted, team_name)
        values ('{id}'::uuid, 'tok', 'conn_team', 'running', 'snowflake', now(), now(), true, true, false, false, 'team_b')
        on conflict (id) do nothing;
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");

    connection_tests::patch(pool, id, "success", None)
        .await
        .expect("patch");
    let team: Option<String> =
        sqlx::query_scalar("select team_name from connection where conn_id = 'conn_team'")
            .fetch_one(pool)
            .await
            .unwrap();
    // 3.4.1 commit_to_connection_table() does not update team_name on an existing connection.
    assert_eq!(team.as_deref(), Some("team_a"));
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn commit_on_success_with_existing_connection_ends_failed() {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN").expect("AIRFLOW_EXECUTION_DSN");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    let pool = scratch.pool();
    seed(pool).await;

    let _ = connection_tests::get_connection(pool, CT)
        .await
        .expect("get connection");
    connection_tests::patch(pool, CT, "success", None)
        .await
        .expect("patch");
    let row = sqlx::query(
        "select state, result_message, active_connection_id::text \
           from connection_test_request where id = $1::uuid",
    )
    .bind(CT)
    .fetch_one(pool)
    .await
    .unwrap();
    let state: String = row.try_get("state").unwrap();
    let msg: Option<String> = row.try_get("result_message").unwrap();
    let active: Option<String> = row.try_get("active_connection_id").unwrap();
    assert_eq!(state, "failed");
    assert!(
        msg.unwrap_or_default()
            .contains("was created by another request")
    );
    // terminal state must release the active-connection unique slot (3.4.1 _sync_active_connection_id).
    assert_eq!(active, None);
}
