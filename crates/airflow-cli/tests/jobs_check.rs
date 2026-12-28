//! `jobs check` judges each job by the threshold of its own type, with or without `--job-type`.
//! Needs a PostgreSQL server in `AIRFLOW_CLI_DSN`; the test creates and drops its own scratch
//! database.

use airflow_db::scratch::ScratchDatabase;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_CLI_DSN"]
async fn each_job_is_judged_by_the_threshold_of_its_type() {
    let server = std::env::var("AIRFLOW_CLI_DSN")
        .expect("AIRFLOW_CLI_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test reads both settings from the environment.
    unsafe {
        std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
        std::env::set_var(
            "AIRFLOW__SCHEDULER__SCHEDULER_HEALTH_CHECK_THRESHOLD",
            "120",
        );
    }
    sqlx::query(
        "insert into job (job_type, state, latest_heartbeat) \
         values ('SchedulerJob', 'running', now() - interval '60 seconds')",
    )
    .execute(scratch.pool())
    .await
    .expect("job");

    let run = async |args: &[&str]| {
        let args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
        airflow_cli::dispatch(&args).await
    };
    assert_eq!(
        run(&["jobs", "check", "--job-type", "SchedulerJob"]).await,
        Some(0)
    );
    assert_eq!(run(&["jobs", "check"]).await, Some(0));
}
