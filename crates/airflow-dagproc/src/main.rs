//! `airflow-dagproc`: the dag-processor manager.

use std::process::exit;

#[tokio::main]
async fn main() {
    let mut max_runs = None;
    let mut bundle_names: Vec<String> = Vec::new();
    let mut ignored: Vec<String> = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag.to_string(), Some(value.to_string())),
            None => (arg.clone(), None),
        };
        let mut value = || inline.clone().or_else(|| args.next());
        match flag.as_str() {
            "--num-runs" => max_runs = value().and_then(|value| value.parse().ok()),
            "-B" | "--bundle-name" => match value() {
                Some(name) if !name.is_empty() => bundle_names.push(name),
                _ => {
                    eprintln!("airflow-dagproc: --bundle-name needs a value");
                    exit(2);
                }
            },
            // Daemon and logging flags are accepted by the reference CLI; this process is
            // supervised and logs to stdout/stderr, so they are reported and ignored.
            "--verbose" | "--daemon" | "--dev" => ignored.push(flag),
            "--pid" | "--stdout" | "--stderr" | "--log-file" => {
                ignored.push(format!("{flag} {}", value().unwrap_or_default()));
            }
            other => {
                eprintln!("airflow-dagproc: unknown argument {other}");
                exit(2);
            }
        }
    }
    for flag in ignored {
        eprintln!("airflow-dagproc: warning: {flag} is not supported and is ignored");
    }
    if let Err(err) = airflow_dagproc::run(max_runs, bundle_names).await {
        eprintln!("airflow-dagproc: {err}");
        exit(1);
    }
}
