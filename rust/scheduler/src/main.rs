//! `airflow-scheduler`: the native scheduler process.
//!
//! Flags: `--num-runs N` stops after N passes; `--only-idle` stops on the first pass that writes
//! nothing (both make the daemon finite for the harness).

use airflow_scheduler::{Scheduler, SchedulerConfig, SchedulerError, run_loop};

fn parse_args() -> (Option<u64>, bool) {
    let mut num_runs = None;
    let mut only_idle = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--only-idle" => only_idle = true,
            "--num-runs" => {
                num_runs = args.next().and_then(|value| value.parse().ok());
            }
            _ => {
                if let Some(value) = arg.strip_prefix("--num-runs=") {
                    num_runs = value.parse().ok();
                }
            }
        }
    }
    (num_runs, only_idle)
}

#[tokio::main]
async fn main() {
    let (num_runs, only_idle) = parse_args();
    let config = SchedulerConfig::from_config();
    let scheduler = match Scheduler::start(config).await {
        Ok(scheduler) => scheduler,
        Err(err) => {
            eprintln!("airflow-scheduler: cannot start: {err}");
            std::process::exit(1);
        }
    };
    if let Err(err) = run_loop(&scheduler, num_runs, only_idle).await {
        report(err);
        std::process::exit(1);
    }
    if let Err(err) = scheduler.complete().await {
        report(err);
        std::process::exit(1);
    }
}

fn report(err: SchedulerError) {
    eprintln!("airflow-scheduler: {err}");
}
