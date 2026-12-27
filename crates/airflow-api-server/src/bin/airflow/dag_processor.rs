//! `airflow dag-processor`.

use std::process::{Command, exit};

pub(crate) fn run(rest: &[String]) -> Option<i32> {
    let binary = std::env::var("AIRFLOW_DAGPROC_BIN").unwrap_or_else(|_| {
        std::env::current_exe()
            .ok()
            .and_then(|exe| exe.parent().map(|dir| dir.join("airflow-dagproc")))
            .filter(|path| path.exists())
            .map(|path| path.to_string_lossy().to_string())
            .unwrap_or_else(|| "airflow-dagproc".to_string())
    });
    match Command::new(&binary).args(rest).status() {
        Ok(status) => exit(status.code().unwrap_or(1)),
        Err(err) => {
            eprintln!("airflow: cannot start {binary}: {err}");
            exit(127);
        }
    }
}
