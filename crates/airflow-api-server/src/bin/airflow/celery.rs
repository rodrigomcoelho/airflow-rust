//! `airflow celery`.

use std::process::exit;

pub(crate) fn run(args: &[String]) -> Option<i32> {
    match args {
        [command, rest @ ..] if command == "worker" => {
            // `command: celery worker` in the compose reaches this. The flags the deployment uses
            // map onto the worker's environment; anything else is refused loudly rather than run
            // through the original (Python) worker.
            let mut queues: Option<String> = None;
            let mut nodename: Option<String> = None;
            let mut concurrency: Option<String> = None;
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
                    "-c" | "--concurrency" => {
                        concurrency = rest.get(index + 1).cloned();
                        index += 1;
                    }
                    flag if flag.starts_with("--concurrency=") => {
                        concurrency = Some(flag["--concurrency=".len()..].to_string());
                    }
                    flag if flag.starts_with("-c") && flag.len() > 2 => {
                        concurrency = Some(flag[2..].to_string());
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
            crate::exec_native("AIRFLOW_WORKER_BIN", "airflow-worker", |worker| {
                if let Some(queues) = queues
                    && std::env::var_os("RUST_WORKER_QUEUE").is_none()
                {
                    // `-q a,b` is a comma-delimited list of queues, as in the Celery worker.
                    worker.env("RUST_WORKER_QUEUE", queues);
                }
                if let Some(concurrency) = concurrency
                    && std::env::var_os("RUST_WORKER_CONCURRENCY").is_none()
                {
                    worker.env("RUST_WORKER_CONCURRENCY", concurrency);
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
            })
        }
        _ => None,
    }
}
