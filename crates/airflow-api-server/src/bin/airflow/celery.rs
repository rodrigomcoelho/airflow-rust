//! `airflow celery`.

use std::process::{Command, exit};

pub(crate) fn run(args: &[String]) -> Option<i32> {
    match args {
        [command, rest @ ..] if command == "worker" => {
            // `command: celery worker` in the compose reaches this. The flags the deployment uses
            // map onto the worker's environment; anything else is refused loudly rather than run
            // through the original (Python) worker.
            let mut queues: Option<String> = None;
            let mut nodename: Option<String> = None;
            let mut index = 0;
            while index < rest.len() {
                match rest[index].as_str() {
                    "-q" | "--queues" => {
                        queues = rest.get(index + 1).cloned();
                        index += 1;
                    }
                    "-n" | "--hostname" => {
                        nodename = rest.get(index + 1).cloned();
                        index += 1;
                    }
                    flag if flag.starts_with("--queues=") => {
                        queues = Some(flag["--queues=".len()..].to_string());
                    }
                    flag if flag.starts_with("-q") && flag.len() > 2 => {
                        queues = Some(flag[2..].to_string());
                    }
                    flag => {
                        eprintln!("airflow: the native celery worker does not support {flag}");
                        exit(2);
                    }
                }
                index += 1;
            }
            let binary = std::env::var("AIRFLOW_WORKER_BIN").unwrap_or_else(|_| {
                std::env::current_exe()
                    .ok()
                    .and_then(|exe| exe.parent().map(|dir| dir.join("airflow-worker")))
                    .filter(|path| path.exists())
                    .map(|path| path.to_string_lossy().to_string())
                    .unwrap_or_else(|| "airflow-worker".to_string())
            });
            let mut worker = Command::new(&binary);
            if let Some(queues) = queues
                && std::env::var_os("RUST_WORKER_QUEUE").is_none()
            {
                // `-q a,b` is a comma-delimited list of queues, as in the Celery worker.
                worker.env("RUST_WORKER_QUEUE", queues);
            }
            if let Some(nodename) = nodename
                && std::env::var_os("RUST_WORKER_NODENAME").is_none()
            {
                worker.env(
                    "RUST_WORKER_NODENAME",
                    if nodename.starts_with("celery@") {
                        nodename
                    } else {
                        format!("celery@{nodename}")
                    },
                );
            }
            match worker.status() {
                Ok(status) => exit(status.code().unwrap_or(1)),
                Err(err) => {
                    eprintln!("airflow: cannot start {binary}: {err}");
                    exit(127);
                }
            }
        }
        _ => None,
    }
}
