//! `airflow-scheduler`: the native scheduler process.
//!
//! Flags: `--num-runs N` stops after N passes; `-i`/`--only-idle` counts only idle passes toward
//! `num_runs` and `--no-only-idle` overrides `[scheduler] only_idle`.

use std::process::exit;

use airflow_scheduler::{
    Scheduler, SchedulerConfig, SchedulerError, parse_run_options, resolve_run_options, run_loop,
};

#[tokio::main]
async fn main() {
    if let Err(err) = airflow_dags::ti_mutation::initialize().await {
        eprintln!("airflow-scheduler: task_instance_mutation_hook: {err}");
        exit(1);
    }
    let options = match parse_run_options(std::env::args().skip(1)) {
        Ok(options) => options,
        Err(err) => {
            eprintln!("airflow-scheduler: {err}");
            exit(2);
        }
    };
    if let Err(err) = airflow_executor::RedisTls::install() {
        eprintln!("airflow-scheduler: {err}");
        exit(2);
    }
    airflow_executor::keys::set_prefix(
        airflow_config::get("celery_broker_transport_options", "global_keyprefix")
            .unwrap_or_default()
            .trim(),
    );
    let config = match SchedulerConfig::from_config() {
        Ok(config) => config,
        Err(err) => {
            eprintln!("airflow-scheduler: {err}");
            exit(2);
        }
    };
    let resolved = match resolve_run_options(&config, options) {
        Ok(resolved) => resolved,
        Err(err) => {
            eprintln!("airflow-scheduler: {err}");
            exit(1);
        }
    };
    if let Some(warning) = resolved.warning {
        eprintln!("airflow-scheduler: {warning}");
    }
    let scheduler = match Scheduler::start(config).await {
        Ok(scheduler) => scheduler,
        Err(err) => {
            eprintln!("airflow-scheduler: cannot start: {err}");
            std::process::exit(1);
        }
    };
    if let Err(err) = run_loop(&scheduler, resolved.num_runs, resolved.only_idle).await {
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
