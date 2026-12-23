//! `airflow db migrate` on an existing database against a scratch PostgreSQL database.
//!
//! Run with `AIRFLOW_UPGRADE_DSN=postgres://airflow:airflow@localhost:PORT/scratch` and
//! `--ignored`.

use sqlx::{Connection, PgConnection};

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_UPGRADE_DSN"]
async fn upgrade_reaches_head_and_reports_the_outcome() {
    let dsn = std::env::var("AIRFLOW_UPGRADE_DSN").expect("AIRFLOW_UPGRADE_DSN");
    let mut conn = PgConnection::connect(&dsn).await.expect("connect");
    let before: String = sqlx::query_scalar("select version_num from alembic_version")
        .fetch_one(&mut conn)
        .await
        .expect("stamped database");
    let outcome = airflow_db::migrate(&dsn).await.expect("migrate");
    if before == airflow_db::upgrade::CORE_MIGRATION_HEAD {
        assert_eq!(outcome, airflow_db::Migrate::AlreadyDone);
    } else {
        assert_eq!(outcome, airflow_db::Migrate::Upgraded);
    }
    let head: String = sqlx::query_scalar("select version_num from alembic_version")
        .fetch_one(&mut conn)
        .await
        .expect("head");
    assert_eq!(head, airflow_db::upgrade::CORE_MIGRATION_HEAD);
    // Second run is a no-op.
    let outcome = airflow_db::migrate(&dsn).await.expect("second migrate");
    assert_eq!(outcome, airflow_db::Migrate::AlreadyDone);
    let _ = conn.close().await;
}

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_UPGRADE_DSN"]
async fn unknown_revision_is_an_error() {
    let dsn = std::env::var("AIRFLOW_UPGRADE_DSN").expect("AIRFLOW_UPGRADE_DSN");
    let mut conn = PgConnection::connect(&dsn).await.expect("connect");
    sqlx::query("update alembic_version set version_num = 'deadbeefdead'")
        .execute(&mut conn)
        .await
        .expect("stamp");
    let err = airflow_db::migrate(&dsn)
        .await
        .expect_err("unknown revision");
    assert!(
        err.to_string()
            .contains("Can't locate revision identified by 'deadbeefdead'"),
        "{err}"
    );
    let _ = conn.close().await;
}
