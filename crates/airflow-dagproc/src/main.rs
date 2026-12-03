//! `airflow-dagproc`: the dag-processor manager.

use std::process::exit;

#[tokio::main]
async fn main() {
    let mut max_runs = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--num-runs" => max_runs = args.next().and_then(|value| value.parse().ok()),
            other => {
                if let Some(value) = other.strip_prefix("--num-runs=") {
                    max_runs = value.parse().ok();
                } else {
                    eprintln!("airflow-dagproc: unknown argument {other}");
                    exit(2);
                }
            }
        }
    }
    if let Err(err) = airflow_dagproc::run(max_runs).await {
        eprintln!("airflow-dagproc: {err}");
        exit(1);
    }
}
