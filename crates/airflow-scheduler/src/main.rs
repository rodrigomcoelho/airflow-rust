//! `airflow-scheduler`: the native scheduler process.
//!
//! Flags: `--num-runs N` stops after N passes; `-i`/`--only-idle` counts only idle passes toward
//! `num_runs` and `--no-only-idle` overrides `[scheduler] only_idle`. SIGTERM and SIGINT stop the
//! loop and wait for the LocalExecutor's running tasks.

use std::process::exit;

use tokio::signal::unix::{Signal, SignalKind, signal};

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
    let config = match SchedulerConfig::from_config() {
        Ok(config) => config,
        Err(err) => {
            eprintln!("airflow-scheduler: {err}");
            exit(2);
        }
    };
    // Only a Celery scheduler has a broker: 3.4.1 does not read `[celery]` for other executors.
    if config.redis_url.is_some() {
        if let Err(err) = airflow_executor::RedisTls::install() {
            eprintln!("airflow-scheduler: {err}");
            exit(2);
        }
        airflow_executor::keys::set_prefix(
            &airflow_config::get("celery_broker_transport_options", "global_keyprefix")
                .unwrap_or_default(),
        );
    }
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
    // As `SchedulerJobRunner.register_signals`: SIGTERM and SIGINT leave the loop and shut the
    // executor down; a second one stops waiting for the running tasks.
    let (mut terminate, mut interrupt) = match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(terminate), Ok(interrupt)) => (terminate, interrupt),
        (Err(err), _) | (_, Err(err)) => {
            eprintln!("airflow-scheduler: cannot handle signals: {err}");
            exit(1);
        }
    };
    tokio::select! {
        result = run_loop(&scheduler, resolved.num_runs, resolved.only_idle) => {
            if let Err(err) = result {
                report(err);
                exit(1);
            }
        }
        () = stop_signal(&mut terminate, &mut interrupt) => {}
    }
    let finished = tokio::select! {
        result = scheduler.complete() => result,
        () = stop_signal(&mut terminate, &mut interrupt) => scheduler.terminate().await,
    };
    if let Err(err) = finished {
        report(err);
        exit(1);
    }
}

async fn stop_signal(terminate: &mut Signal, interrupt: &mut Signal) {
    let name = tokio::select! {
        _ = terminate.recv() => "SIGTERM",
        _ = interrupt.recv() => "SIGINT",
    };
    eprintln!("airflow-scheduler: exiting gracefully upon receiving signal {name}");
}

fn report(err: SchedulerError) {
    eprintln!("airflow-scheduler: {err}");
}
