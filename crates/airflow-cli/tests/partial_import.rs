//! A write that fails after others were saved ends the command with an error. It must not be
//! reported as not ported, which runs the whole command a second time in the original CLI. Needs a
//! PostgreSQL server in `AIRFLOW_CLI_DSN`; the test creates and drops its own scratch database.

use airflow_db::scratch::ScratchDatabase;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_CLI_DSN"]
async fn a_failed_write_does_not_fall_back_after_earlier_writes() {
    let server = std::env::var("AIRFLOW_CLI_DSN")
        .expect("AIRFLOW_CLI_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let dir = std::env::temp_dir().join(format!("partial_import_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let long = "x".repeat(600); // `host` is a bounded column.
    let run = async |group: &str, file: &str, text: String| {
        let path = dir.join(file);
        std::fs::write(&path, text).expect("file");
        let args = [group, "import", path.to_str().expect("path")].map(str::to_string);
        airflow_cli::dispatch(&args).await
    };

    let connections = format!(
        r#"{{"first": {{"conn_type": "http", "host": "a"}}, "second": {{"conn_type": "http", "host": "{long}"}}}}"#
    );
    assert_eq!(run("connections", "c.json", connections).await, Some(1));

    let pools =
        r#"{"first": {"slots": 1, "description": ""}, "second": {"slots": 1, "description": ""}}"#
            .to_string();
    // The columns are wide enough for every pool the CLI accepts, so the database refuses one.
    sqlx::raw_sql(
        "create function refuse() returns trigger language plpgsql as \
             $$ begin raise exception 'refused'; end $$; \
         create trigger refuse before insert on slot_pool for each row \
             when (new.pool = 'second') execute function refuse()",
    )
    .execute(scratch.pool())
    .await
    .expect("trigger");
    assert_eq!(run("pools", "p.json", pools).await, Some(1));
    std::fs::remove_dir_all(&dir).expect("cleanup");

    let saved: Vec<String> = sqlx::query_scalar(
        "select conn_id from connection union all select pool from slot_pool where pool = 'first'",
    )
    .fetch_all(scratch.pool())
    .await
    .expect("rows");
    assert_eq!(saved, ["first", "first"]);
}
