//! Syncs the child's bundle specs into a migrated scratch database.
//!
//! `harness/dagproc/bundles.sh` migrates the database, hands the specs through `BUNDLE_SPECS`, runs
//! this test and then diffs `dag_bundle` with the recorded rows.

use airflow_bundle::{parse_specs, sync};

#[tokio::test]
#[ignore = "needs a migrated scratch database in DAGBUNDLE_DSN and the specs in BUNDLE_SPECS"]
async fn syncs_and_deactivates() {
    let dsn = std::env::var("DAGBUNDLE_DSN").expect("DAGBUNDLE_DSN");
    let specs_path = std::env::var("BUNDLE_SPECS").expect("BUNDLE_SPECS");
    let specs = parse_specs(&std::fs::read_to_string(specs_path).expect("specs")).expect("parse");
    let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");

    // A bundle that left the config, with an import error that must go with it.
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('gone', true, '{}')",
    )
    .execute(&pool)
    .await
    .expect("stale bundle");
    sqlx::query("insert into import_error (bundle_name, filename) values ('gone', 'gone.py')")
        .execute(&pool)
        .await
        .expect("stale error");

    let deactivated = sync(&pool, &specs, true).await.expect("sync");
    assert_eq!(deactivated, 1);

    let active: Vec<(String, bool)> =
        sqlx::query_as("select name, active from dag_bundle order by name")
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(active.len(), specs.len() + 1);
    assert!(
        active
            .iter()
            .all(|(name, active)| *active || name == "gone")
    );
    let remaining: i64 = sqlx::query_scalar("select count(*) from import_error")
        .fetch_one(&pool)
        .await
        .expect("errors");
    assert_eq!(
        remaining, 0,
        "the deactivated bundle kept its import errors"
    );
}
