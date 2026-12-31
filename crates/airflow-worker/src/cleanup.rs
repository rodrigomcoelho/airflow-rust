//! Stale versioned bundle checkouts on a worker. The 3.4.1 Celery worker, and the scheduler of a
//! LocalExecutor, run `BundleUsageTrackingManager` every
//! `[dag_processor] stale_bundle_cleanup_interval` seconds. It is Airflow's own code, so it skips
//! a checkout whose `BundleVersionLock` a task holds.

use std::os::unix::process::CommandExt as _;
use std::process::{Command, Stdio};
use std::time::Duration;

const CLEANUP: &str = "from airflow.dag_processing.bundles.base import BundleUsageTrackingManager\n\
BundleUsageTrackingManager().remove_stale_bundle_versions()";

/// Zero or less turns the cleanup off.
fn interval(configured: Option<&str>) -> Option<Duration> {
    let seconds = configured
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(1800);
    u64::try_from(seconds)
        .ok()
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
}

/// Does nothing without `RUST_WORKER_PYTHON`: a host harness worker has no checkouts of its own.
/// In `local` mode this stands in for the scheduler, which runs as "server" and so reads the
/// bundle's connection from the database too; the Celery worker's cleanup does not.
pub fn start(local: bool) {
    let Ok(python) = std::env::var("RUST_WORKER_PYTHON") else {
        return;
    };
    let configured = airflow_config::get("dag_processor", "stale_bundle_cleanup_interval");
    let Some(interval) = interval(configured.as_deref()) else {
        return;
    };
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(interval);
            // Its own group: a Ctrl-C to the worker must not leave half a checkout behind.
            // Stdout is redirected because in local mode it is not ours to write to.
            let mut command = Command::new(&python);
            if local {
                command.env("_AIRFLOW_PROCESS_CONTEXT", "server");
            }
            let status = command
                .args(["-c", CLEANUP])
                .stdin(Stdio::null())
                .stdout(std::io::stderr())
                .process_group(0)
                .status();
            match status {
                Ok(status) if status.success() => {}
                Ok(status) => eprintln!("airflow-worker: stale bundle cleanup: {status}"),
                // The task reaper waits for any child and may collect this one first.
                Err(err) if err.raw_os_error() == Some(libc::ECHILD) => {}
                Err(err) => eprintln!("airflow-worker: stale bundle cleanup: {err}"),
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_interval_defaults_to_half_an_hour_and_zero_turns_it_off() {
        assert_eq!(interval(None), Some(Duration::from_secs(1800)));
        assert_eq!(interval(Some(" 60 ")), Some(Duration::from_secs(60)));
        assert_eq!(interval(Some("0")), None);
        assert_eq!(interval(Some("-1")), None);
    }
}
