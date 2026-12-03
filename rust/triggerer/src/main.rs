//! `airflow-triggerer`: the native triggerer standalone.

use std::process::exit;

#[tokio::main]
async fn main() {
    let mut capacity = None;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--capacity" => {
                capacity = args.get(index + 1).and_then(|value| value.parse().ok());
                index += 2;
            }
            value => {
                if let Some(value) = value.strip_prefix("--capacity=") {
                    capacity = value.parse().ok();
                }
                index += 1;
            }
        }
    }
    let mut config = airflow_triggerer::TriggererConfig::from_config();
    if let Some(capacity) = capacity {
        config.capacity = capacity;
    }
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
