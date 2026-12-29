//! The `airflow` command. `version` is ported; everything else runs the original CLI until its
//! unit is wired, with arguments, environment, stdout, stderr and the exit code passed through.

mod celery;
mod config;
mod dag_processor;
mod dags;
mod db;
mod scheduler;
mod teams;
mod triggerer;
mod users;

use std::io::Write;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, exit};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const FALLBACK_LOG: &str = "RUST_FALLBACK_LOG";

fn fallback_log() -> Option<std::fs::File> {
    let path = std::env::var_os(FALLBACK_LOG)?;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .ok()
}

/// Tells the replay harness this build counts its fallbacks, even when it makes none.
fn report_fallbacks() {
    let _ = fallback_log();
}

fn log_fallback(args: &[String]) {
    if let Some(mut file) = fallback_log() {
        let _ = writeln!(file, "{}", args.join(" "));
    }
}

/// `write_default_airflow_configuration_if_needed`: every CLI command except `version` (and
/// `lazy_loaded`, and argparse help/usage errors) creates `airflow.cfg` when it is missing.
fn seed_config() {
    if let Err(err) = airflow_config::seed_default_config() {
        eprintln!("airflow: cannot create the default configuration: {err}");
        exit(1);
    }
}

#[tokio::main]
async fn main() {
    report_fallbacks();
    let args: Vec<String> = std::env::args().skip(1).collect();

    let seeds_config = args.first().is_some_and(|first| !first.starts_with('-'))
        && !matches!(
            args.first().map(String::as_str),
            Some("version" | "lazy_loaded")
        )
        && !args.iter().any(|arg| arg == "-h" || arg == "--help");
    if seeds_config {
        seed_config();
    }

    if let Some(code) = airflow_cli::dispatch(&args).await {
        exit(code);
    }

    let rest = args.get(1..).unwrap_or_default();
    let code = match args.first().map(String::as_str) {
        Some("version") if rest.is_empty() => {
            print!("{}", airflow_version::cli_line());
            Some(0)
        }
        Some("celery") => celery::run(rest),
        Some("config") => config::run(rest),
        Some("dag-processor") => dag_processor::run(rest),
        Some("dags") => dags::run(rest).await,
        Some("db") => db::run(rest).await,
        Some("scheduler") => scheduler::run(rest),
        Some("teams") => teams::run(rest).await,
        Some("triggerer") => triggerer::run(rest).await,
        Some("users") => users::run(rest).await,
        _ => None,
    };
    match code {
        // Returning, not `exit`, so that stdout is flushed.
        Some(0) => return,
        Some(code) => exit(code),
        None => {}
    }

    log_fallback(&args);
    let script = Path::new(ROOT).join("scripts/run-original-cli.sh");
    let python = std::env::var("AIRFLOW_PYTHON")
        .ok()
        .filter(|value| !value.is_empty());
    let (command, label) = original_cli_command(&script, python, &args);
    exec(command, &format!("the original CLI ({label})"));
}

/// Replaces this process with `command`, so that signals from the container or the service
/// manager reach the daemon itself; a waiting parent would take them and leave it unaware.
fn exec(mut command: Command, label: &str) -> ! {
    let err = command.exec();
    eprintln!("airflow: cannot start {label}: {err}");
    exit(127);
}

/// `exec` of a native binary: `env_override`, else the one next to this executable, else `PATH`.
fn exec_native(env_override: &str, name: &str, configure: impl FnOnce(&mut Command)) -> ! {
    let binary = std::env::var(env_override).unwrap_or_else(|_| {
        std::env::current_exe()
            .ok()
            .and_then(|exe| exe.parent().map(|dir| dir.join(name)))
            .filter(|path| path.exists())
            .map(|path| path.to_string_lossy().to_string())
            .unwrap_or_else(|| name.to_string())
    });
    let mut command = Command::new(&binary);
    configure(&mut command);
    exec(command, &binary)
}

/// The host checkout delegates to `scripts/run-original-cli.sh`. The packaged image does not copy
/// that script, so it runs the image's own Python CLI instead.
fn original_cli_command(
    script: &Path,
    python: Option<String>,
    args: &[String],
) -> (Command, String) {
    if script.is_file() {
        let mut command = Command::new("bash");
        command.arg(script).args(args);
        return (command, format!("bash {}", script.display()));
    }
    let python = python.unwrap_or_else(|| "python3.13".to_string());
    let mut command = Command::new(&python);
    command.args(["-m", "airflow"]).args(args);
    (command, format!("{python} -m airflow"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_cli_command_picks_the_host_script_or_the_image_python() {
        let args = vec!["providers".to_string(), "list".to_string()];
        let script = Path::new(ROOT).join("scripts/run-original-cli.sh");
        let (command, label) = original_cli_command(&script, None, &args);
        assert_eq!(command.get_program(), "bash");
        assert_eq!(label, format!("bash {}", script.display()));

        let missing = Path::new("/nonexistent/run-original-cli.sh");
        let (command, label) = original_cli_command(missing, None, &args);
        assert_eq!(command.get_program(), "python3.13");
        let argv: Vec<&str> = command
            .get_args()
            .map(|arg| arg.to_str().unwrap())
            .collect();
        assert_eq!(argv, ["-m", "airflow", "providers", "list"]);
        assert_eq!(label, "python3.13 -m airflow");

        let (command, _) = original_cli_command(missing, Some("python3".to_string()), &args);
        assert_eq!(command.get_program(), "python3");
    }
}
