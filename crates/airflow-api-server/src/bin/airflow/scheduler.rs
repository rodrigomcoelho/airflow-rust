//! `airflow scheduler`.

use std::process::exit;

pub(crate) async fn run(rest: &[String]) -> Option<i32> {
    let options = match airflow_scheduler::parse_run_options(rest.iter().cloned()) {
        Ok(options) => options,
        Err(err) => {
            eprintln!("airflow: {err}");
            exit(2);
        }
    };
    let config = match airflow_scheduler::SchedulerConfig::from_config() {
        Ok(config) => config,
        Err(err) => {
            eprintln!("airflow scheduler: {err}");
            exit(2);
        }
    };
    let resolved = match airflow_scheduler::resolve_run_options(&config, options) {
        Ok(resolved) => resolved,
        Err(err) => {
            eprintln!("airflow scheduler: {err}");
            exit(1);
        }
    };
    if let Some(warning) = resolved.warning {
        eprintln!("airflow scheduler: {warning}");
    }
    let scheduler = match airflow_scheduler::Scheduler::start(config).await {
        Ok(scheduler) => scheduler,
        Err(err) => {
            eprintln!("airflow: scheduler cannot start: {err}");
            exit(1);
        }
    };
    if let Err(err) =
        airflow_scheduler::run_loop(&scheduler, resolved.num_runs, resolved.only_idle).await
    {
        eprintln!("airflow: scheduler failed: {err}");
        exit(1);
    }
    if let Err(err) = scheduler.complete().await {
        eprintln!("airflow: scheduler failed: {err}");
        exit(1);
    }
    Some(0)
}
