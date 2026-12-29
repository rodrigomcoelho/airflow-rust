//! The UI's variables bulk is one transaction. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`;
//! the test creates and drops its own scratch database.

use airflow_api_core::admin::{
    BulkOnExistence, BulkVariableAction, BulkVariableInput, bulk_variables,
};
use airflow_db::scratch::ScratchDatabase;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn a_database_failure_leaves_no_variable_of_the_request() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let pool = scratch.pool().clone();
    for sql in [
        "create function boom() returns trigger language plpgsql as \
             $$ begin raise exception 'boom'; end $$",
        "create trigger boom before insert on variable for each row when (new.key = 'b') \
             execute function boom()",
        // What the loser of two concurrent inserts of one key gets.
        "create function taken() returns trigger language plpgsql as \
             $$ begin raise unique_violation; end $$",
        "create trigger taken before insert on variable for each row when (new.key = 'c') \
             execute function taken()",
    ] {
        sqlx::query(sql).execute(&pool).await.expect(sql);
    }
    let create = |key: &str| BulkVariableAction::Create {
        entities: vec![BulkVariableInput {
            key: key.to_string(),
            value: "1".to_string(),
            description: None,
        }],
        on_existence: BulkOnExistence::Fail,
    };

    for (key, status) in [("b", 500), ("c", 409)] {
        let error = bulk_variables(&[create("a"), create(key)])
            .await
            .expect_err(key);
        assert_eq!(error.status(), status, "{key}");
    }

    let rows: i64 = sqlx::query_scalar("select count(*) from variable")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(rows, 0);
}
