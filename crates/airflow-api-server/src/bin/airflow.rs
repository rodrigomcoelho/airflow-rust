//! The `airflow` command. `version` is ported; everything else runs the original CLI until its
//! unit is wired, with arguments, environment, stdout, stderr and the exit code passed through.

use std::io::Write;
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

/// `airflow jobs check`. `None` means the reference CLI should answer (an unknown `--job-type`
/// prints argparse's help, and `--local` compares a hostname this process does not share).
async fn jobs_check(args: &[String]) -> Option<i32> {
    let mut job_type: Option<String> = None;
    let mut hostname: Option<String> = None;
    let mut limit = 1_i64;
    let mut allow_multiple = false;
    let mut local = false;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--job-type" => {
                job_type = args.get(index + 1).cloned();
                index += 1;
            }
            "--hostname" => {
                hostname = args.get(index + 1).cloned();
                index += 1;
            }
            "--limit" => {
                limit = match args.get(index + 1).and_then(|value| value.parse().ok()) {
                    Some(limit) => limit,
                    None => return None,
                };
                index += 1;
            }
            "--allow-multiple" => allow_multiple = true,
            "--local" => local = true,
            "-v" | "--verbose" => {}
            value if value.starts_with('-') => return None,
            _ => {}
        }
        index += 1;
    }
    if job_type
        .as_deref()
        .is_some_and(|value| !matches!(value, "SchedulerJob" | "TriggererJob" | "DagProcessorJob"))
    {
        return None;
    }
    if local {
        return None;
    }
    if allow_multiple && limit == 1 {
        eprintln!(
            "To use option --allow-multiple, you must set the limit to a value greater than 1 or 0 to disable it."
        );
        return Some(1);
    }
    if hostname.is_some() && local {
        eprintln!("You can't use --hostname and --local at the same time");
        return Some(1);
    }
    let job_type = job_type.unwrap_or_default();
    let count = match airflow_ops::alive_job_count(&job_type, hostname.as_deref(), limit).await {
        Ok(count) => count,
        Err(err) => {
            eprintln!("airflow: cannot check jobs: {err}");
            return Some(1);
        }
    };
    match count {
        0 => {
            eprintln!("No alive jobs found.");
            Some(1)
        }
        1 => {
            println!("Found one alive job.");
            Some(0)
        }
        count if count > 1 && !allow_multiple => {
            eprintln!("Found {count} alive jobs. Expected only one.");
            Some(1)
        }
        count => {
            println!("Found {count} alive jobs.");
            Some(0)
        }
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

    if args.first().map(String::as_str) == Some("jobs")
        && args.get(1).map(String::as_str) == Some("check")
        && let Some(code) = jobs_check(&args[2..]).await
    {
        exit(code);
    }

    match args.as_slice() {
        [one] if one == "version" => {
            print!("{}", airflow_version::cli_line());
            return;
        }
        [group, command] if group == "config" && command == "list" => {
            print!("{}", airflow_config::list_output());
            eprintln!("{}", airflow_config::LIST_STDERR_HINT);
            return;
        }
        [group, command] if group == "pools" && command == "list" => {
            match airflow_conn::pools().await {
                Ok(collection) => {
                    let rows: Vec<Vec<String>> = collection
                        .pools
                        .iter()
                        .map(|pool| {
                            vec![
                                pool.name.clone(),
                                pool.slots.to_string(),
                                pool.description
                                    .clone()
                                    .unwrap_or_else(|| "None".to_string()),
                                if pool.include_deferred {
                                    "True"
                                } else {
                                    "False"
                                }
                                .to_string(),
                                pool.team_name.clone().unwrap_or_else(|| "None".to_string()),
                            ]
                        })
                        .collect();
                    print!(
                        "{}",
                        airflow_cli_dags::render(
                            &[
                                "pool",
                                "slots",
                                "description",
                                "include_deferred",
                                "team_name"
                            ],
                            &rows,
                        )
                    );
                    return;
                }
                Err(err) => {
                    eprintln!("airflow: cannot list pools: {err}");
                    exit(1);
                }
            }
        }
        [group, command] if group == "variables" && command == "list" => {
            match airflow_conn::variable_keys().await {
                Ok(keys) => {
                    let rows: Vec<Vec<String>> = keys.into_iter().map(|key| vec![key]).collect();
                    print!("{}", airflow_cli_dags::render(&["key"], &rows));
                    return;
                }
                Err(err) => {
                    eprintln!("airflow: cannot list variables: {err}");
                    exit(1);
                }
            }
        }
        [group, command] if group == "connections" && command == "list" => {
            match airflow_conn::connections().await {
                Ok(collection) => {
                    let rows: Vec<Vec<String>> = collection
                        .connections
                        .iter()
                        .map(|connection| {
                            vec![
                                connection.connection_id.clone(),
                                connection.conn_type.clone(),
                            ]
                        })
                        .collect();
                    print!(
                        "{}",
                        airflow_cli_dags::render(&["conn_id", "conn_type"], &rows)
                    );
                    return;
                }
                Err(err) => {
                    eprintln!("airflow: cannot list connections: {err}");
                    exit(1);
                }
            }
        }
        [group, command] if group == "dags" && command == "list" => {
            match airflow_cli_dags::load_rows().await {
                Ok(rows) => {
                    print!("{}", airflow_cli_dags::table(&rows));
                    return;
                }
                Err(err) => {
                    eprintln!("airflow: cannot list Dags: {err}");
                    exit(1);
                }
            }
        }
        [group, rest @ ..] if group == "scheduler" => {
            let options = match airflow_scheduler::parse_run_options(rest.iter().cloned()) {
                Ok(options) => options,
                Err(err) => {
                    eprintln!("airflow: {err}");
                    exit(2);
                }
            };
            let config = airflow_scheduler::SchedulerConfig::from_config();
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
            return;
        }
        [group, command, rest @ ..] if group == "celery" && command == "worker" => {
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
                // `-q a,b` consumes the first queue; the native worker runs one queue.
                let first = queues.split(',').next().unwrap_or("default");
                worker.env("RUST_WORKER_QUEUE", first);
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
        [group, command, rest @ ..] if group == "users" && command == "create" => {
            if let Some((username, firstname, lastname, email, role, password)) =
                parse_users_create(rest)
            {
                match airflow_fab::create_user(
                    &username, &firstname, &lastname, &email, &role, &password,
                )
                .await
                {
                    Ok(airflow_fab::CreateUserOutcome::Created) => {
                        println!(r#"User "{username}" created with role "{role}""#);
                        return;
                    }
                    Ok(airflow_fab::CreateUserOutcome::Exists) => {
                        println!("{username} already exists in the db");
                        return;
                    }
                    // The reference prints the role list through `SystemExit`; let it answer.
                    Ok(airflow_fab::CreateUserOutcome::InvalidRole(_)) => {}
                    Err(err) => {
                        eprintln!("airflow: cannot create user: {err}");
                        exit(1);
                    }
                }
            }
        }
        [group, rest @ ..] if group == "triggerer" => {
            let mut capacity = None;
            let mut index = 0;
            while index < rest.len() {
                match rest[index].as_str() {
                    "--capacity" => {
                        capacity = rest.get(index + 1).and_then(|value| value.parse().ok());
                        index += 2;
                    }
                    value => {
                        if let Some(value) = value.strip_prefix("--capacity=") {
                            capacity = value.parse().ok();
                        }
                        index += 1;
                    }
                }
            }
            let mut config = airflow_triggerer::TriggererConfig::from_config();
            if let Some(capacity) = capacity {
                config.capacity = capacity;
            }
            let triggerer = match airflow_triggerer::Triggerer::start(config).await {
                Ok(triggerer) => triggerer,
                Err(err) => {
                    eprintln!("airflow: triggerer cannot start: {err}");
                    exit(1);
                }
            };
            if let Err(err) = triggerer.run().await {
                eprintln!("airflow: triggerer failed: {err}");
                exit(1);
            }
            return;
        }
        [group, rest @ ..] if group == "dag-processor" => {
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
        [group, command] if group == "db" && command == "migrate" => {
            let dsn = airflow_db::configured_dsn();
            print!("{}", airflow_db::migrate_banner(&dsn));
            match airflow_db::migrate(&airflow_db::database_url()).await {
                Ok(_) => {
                    print!("{}", airflow_db::migrate_done_line());
                    return;
                }
                Err(err) => {
                    eprintln!("airflow: database migration failed: {err}");
                    exit(1);
                }
            }
        }
        [group, command, section, key] if group == "config" && command == "get-value" => {
            match airflow_config::get(section, key) {
                Some(value) => println!("{value}"),
                // The original logs the miss to stdout and still exits 0.
                None => print!("{}", airflow_config::missing_line(section, key)),
            }
            return;
        }
        _ => {}
    }

    log_fallback(&args);
    let script = Path::new(ROOT).join("scripts/run-original-cli.sh");
    let python = std::env::var("AIRFLOW_PYTHON")
        .ok()
        .filter(|value| !value.is_empty());
    let (mut command, label) = original_cli_command(&script, python, &args);
    match command.status() {
        Ok(status) => exit(status.code().unwrap_or(1)),
        Err(err) => {
            eprintln!("airflow: cannot run the original CLI ({label}): {err}");
            exit(127);
        }
    }
}

/// The host checkout delegates to `scripts/run-original-cli.sh`. The packaged image does not copy
/// that script, so it runs the image's own Python CLI instead.
fn original_cli_command(
    script: &Path,
    python: Option<String>,
    args: &[String],
) -> (Command, String) {
    if script.is_file() {
        let mut command = Command::new("sh");
        command.arg(script).args(args);
        return (command, format!("sh {}", script.display()));
    }
    let python = python.unwrap_or_else(|| "python3.13".to_string());
    let mut command = Command::new(&python);
    command.args(["-m", "airflow"]).args(args);
    (command, format!("{python} -m airflow"))
}

/// `airflow users create` long/short options (`--flag value` or `--flag=value`). `None` means the
/// reference CLI should answer (prompt, random password or an unknown flag).
fn parse_users_create(args: &[String]) -> Option<(String, String, String, String, String, String)> {
    let mut username = None;
    let mut firstname = None;
    let mut lastname = None;
    let mut email = None;
    let mut role = None;
    let mut password = None;
    let mut index = 0;
    while index < args.len() {
        let (flag, inline) = match args[index].split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_string())),
            None => (args[index].as_str(), None),
        };
        let slot = match flag {
            "--username" | "-u" => &mut username,
            "--firstname" | "-f" => &mut firstname,
            "--lastname" | "-l" => &mut lastname,
            "--email" | "-e" => &mut email,
            "--role" | "-r" => &mut role,
            "--password" | "-p" => &mut password,
            _ => return None,
        };
        let value = match inline {
            Some(value) => {
                index += 1;
                value
            }
            None => {
                let value = args.get(index + 1)?.clone();
                index += 2;
                value
            }
        };
        *slot = Some(value);
    }
    Some((username?, firstname?, lastname?, email?, role?, password?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_cli_command_picks_the_host_script_or_the_image_python() {
        let args = vec!["providers".to_string(), "list".to_string()];
        let script = Path::new(ROOT).join("scripts/run-original-cli.sh");
        let (command, label) = original_cli_command(&script, None, &args);
        assert_eq!(command.get_program(), "sh");
        assert_eq!(label, format!("sh {}", script.display()));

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
