//! `airflow triggerer`.

use std::process::exit;

pub(crate) async fn run(rest: &[String]) -> Option<i32> {
    let config = match airflow_triggerer::TriggererConfig::from_cli(rest) {
        Ok(Some(config)) => config,
        Ok(None) => {
            println!("{}", airflow_triggerer::TRIGGERER_USAGE);
            return Some(0);
        }
        Err(message) => {
            eprintln!("airflow: triggerer: {message}");
            exit(2);
        }
    };
    let triggerer = match airflow_triggerer::Triggerer::start(config).await {
        Ok(triggerer) => triggerer,
        Err(err) => {
            eprintln!("airflow: triggerer cannot start: {err}");
            exit(1);
        }
    };
    if let Err(err) = triggerer.run().await {
        eprintln!("airflow: triggerer failed: {err}");
        exit(1);
    }
    Some(0)
}
