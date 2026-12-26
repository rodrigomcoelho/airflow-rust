//! The batched per-file writes against a scratch PostgreSQL database.
//!
//! Run with `AIRFLOW_DAGPROC_DSN=postgres://airflow:airflow@localhost:PORT/scratch` and `--ignored`.

use airflow_dagproc::store::{import_errors, replace_warnings};
use airflow_dagrow::write::sync_tags_many;
use sqlx::PgPool;

#[tokio::test]
#[ignore = "needs a scratch PostgreSQL database in AIRFLOW_DAGPROC_DSN"]
async fn one_file_writes_its_tags_errors_and_warnings_in_one_transaction() {
    let dsn = std::env::var("AIRFLOW_DAGPROC_DSN").expect("AIRFLOW_DAGPROC_DSN");
    let pool = PgPool::connect(&dsn).await.expect("connect");
    sqlx::raw_sql(
        r#"
        drop table if exists dag, import_error, dag_warning, dag_tag cascade;
        create table dag (
            dag_id varchar(250) primary key,
            bundle_name varchar(250),
            relative_fileloc varchar(2000),
            has_import_errors boolean not null default false,
            is_stale boolean not null default false
        );
        create table import_error (
            timestamp timestamptz,
            filename varchar(255),
            source_reference varchar(255),
            bundle_name varchar(250),
            stacktrace text
        );
        create table dag_warning (
            dag_id varchar(250),
            warning_type varchar(250),
            message text,
            timestamp timestamptz,
            primary key (dag_id, warning_type)
        );
        create table dag_tag (
            name varchar(250),
            dag_id varchar(250),
            primary key (name, dag_id)
        );
        insert into dag (dag_id, bundle_name, relative_fileloc)
        values ('first', 'b', 'f1.py'), ('second', 'b', 'f2.py');
        insert into dag_tag values ('old', 'first'), ('keep', 'first'), ('old', 'second');
        insert into dag_warning values
            ('first', 'duplicate dag id', 'stale', now()),
            ('first', 'asset conflict', 'unmanaged', now()),
            ('second', 'duplicate dag id', 'stale', now());
        insert into import_error values (now(), 'f1.py', 'f1.py', 'b', 'old trace');
        "#,
    )
    .execute(&pool)
    .await
    .expect("schema");

    let mut tx = pool.begin().await.expect("transaction");
    sync_tags_many(
        &mut tx,
        &[
            (
                "first".to_string(),
                vec!["keep".to_string(), "new".to_string()],
            ),
            ("second".to_string(), Vec::new()),
        ],
    )
    .await
    .expect("tags");
    // The same filename twice keeps one row, the last traceback.
    import_errors(
        &mut tx,
        "b",
        &["f1.py".to_string(), "f2.py".to_string()],
        &[
            ("f2.py".to_string(), "new trace".to_string()),
            ("f2.py".to_string(), "last trace".to_string()),
        ],
    )
    .await
    .expect("import errors");
    // (dag_id, warning_type) twice in one file: the last message wins instead of the upsert
    // failing with "cannot affect row a second time".
    replace_warnings(
        &mut tx,
        &[
            (
                "first".to_string(),
                vec![
                    ("duplicate dag id".to_string(), "fresh".to_string()),
                    ("duplicate dag id".to_string(), "fresh2".to_string()),
                ],
            ),
            (
                "first".to_string(),
                vec![("duplicate dag id".to_string(), "fresh3".to_string())],
            ),
            (
                "second".to_string(),
                vec![("non-existent pool".to_string(), "pool".to_string())],
            ),
        ],
    )
    .await
    .expect("warnings");
    tx.commit().await.expect("commit");

    let tags: Vec<(String, String)> =
        sqlx::query_as("select dag_id, name from dag_tag order by dag_id, name")
            .fetch_all(&pool)
            .await
            .expect("tags");
    assert_eq!(
        tags,
        [
            ("first".to_string(), "keep".to_string()),
            ("first".to_string(), "new".to_string()),
        ]
    );
    let errors: Vec<(String, String)> =
        sqlx::query_as("select filename, stacktrace from import_error order by filename")
            .fetch_all(&pool)
            .await
            .expect("errors");
    assert_eq!(errors, [("f2.py".to_string(), "last trace".to_string())]);
    let stale: Vec<String> =
        sqlx::query_scalar("select dag_id from dag where is_stale order by dag_id")
            .fetch_all(&pool)
            .await
            .expect("stale");
    assert_eq!(stale, ["second"]);
    let warnings: Vec<(String, String, String)> = sqlx::query_as(
        "select dag_id, warning_type, message from dag_warning order by dag_id, warning_type",
    )
    .fetch_all(&pool)
    .await
    .expect("warnings");
    assert_eq!(
        warnings,
        [
            (
                "first".to_string(),
                "asset conflict".to_string(),
                "unmanaged".to_string()
            ),
            (
                "first".to_string(),
                "duplicate dag id".to_string(),
                "fresh3".to_string()
            ),
            (
                "second".to_string(),
                "non-existent pool".to_string(),
                "pool".to_string()
            ),
        ]
    );

    // All or nothing: a failure after the tags rolls back the tags of that file too.
    let mut tx = pool.begin().await.expect("transaction");
    sync_tags_many(
        &mut tx,
        &[("first".to_string(), vec!["rollback".to_string()])],
    )
    .await
    .expect("tags");
    sqlx::query("drop table dag_warning")
        .execute(&mut *tx)
        .await
        .expect("drop");
    replace_warnings(
        &mut tx,
        &[(
            "first".to_string(),
            vec![("duplicate dag id".to_string(), "x".to_string())],
        )],
    )
    .await
    .expect_err("the warning write cannot succeed");
    tx.rollback().await.expect("rollback");
    let tags: Vec<String> =
        sqlx::query_scalar("select name from dag_tag where dag_id = 'first' order by 1")
            .fetch_all(&pool)
            .await
            .expect("tags after rollback");
    assert_eq!(tags, ["keep", "new"]);
    let warnings: i64 = sqlx::query_scalar("select count(*) from dag_warning")
        .fetch_one(&pool)
        .await
        .expect("warnings after rollback");
    assert_eq!(warnings, 3);
}
