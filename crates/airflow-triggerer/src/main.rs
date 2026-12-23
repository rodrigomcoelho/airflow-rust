//! `airflow-triggerer`: the native triggerer standalone.

use std::process::exit;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let config = match airflow_triggerer::TriggererConfig::from_cli(&args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            println!("{}", airflow_triggerer::TRIGGERER_USAGE);
            return;
        }
        Err(message) => {
            eprintln!("airflow-triggerer: {message}");
            exit(2);
        }
    };
    let triggerer = match airflow_triggerer::Triggerer::start(config).await {
        Ok(triggerer) => triggerer,
        Err(err) => {
            eprintln!("airflow-triggerer: cannot start: {err}");
            exit(1);
        }
    };
    if let Err(err) = triggerer.run().await {
        eprintln!("airflow-triggerer: failed: {err}");
        exit(1);
    }
}
