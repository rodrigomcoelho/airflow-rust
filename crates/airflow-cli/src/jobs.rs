//! `airflow jobs check` (edge flags included), matching Airflow 3.4.1.

use std::process::Command;

use crate::exit_message;

pub async fn dispatch(args: &[String]) -> Option<i32> {
    match args.first().map(String::as_str) {
        Some("check") => check(&args[1..]).await,
        _ => None,
    }
}

fn split_flag(arg: &str) -> (&str, bool) {
    match arg.split_once('=') {
        Some((flag, _)) => (flag, true),
        None => (arg, false),
    }
}

fn take_value(args: &[String], index: &mut usize) -> Option<String> {
    let arg = &args[*index];
    if let Some((_, value)) = arg.split_once('=') {
        *index += 1;
        return Some(value.to_string());
    }
    let value = args.get(*index + 1)?.clone();
    *index += 2;
    Some(value)
}

fn is_flag(arg: &str) -> bool {
    arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
}

fn hostname_command(flag: Option<&str>) -> Option<String> {
    let mut command = Command::new("hostname");
    if let Some(flag) = flag {
        command.arg(flag);
    }
    let output = command.output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim().to_string();
    (!trimmed.is_empty()).then_some(trimmed)
}

/// `socket.gethostname()` without spawning a binary the packaged image does not ship.
fn hostname_short() -> Option<String> {
    for path in ["/proc/sys/kernel/hostname", "/etc/hostname"] {
        if let Ok(text) = std::fs::read_to_string(path) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    if let Some(name) = hostname_command(None) {
        return Some(name);
    }
    std::env::var("HOSTNAME")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// `airflow.utils.net.get_hostname()` for the default callables.
fn local_hostname() -> Option<String> {
    match airflow_config::get("core", "hostname_callable").as_deref() {
        None | Some("airflow.utils.net.getfqdn") => {
            let short = hostname_short()?;
            Some(hostname_command(Some("-f")).unwrap_or(short))
        }
        Some("socket.gethostname") => hostname_short(),
        _ => None,
    }
}

async fn check(args: &[String]) -> Option<i32> {
    let mut job_type: Option<String> = None;
    let mut hostname: Option<String> = None;
    let mut limit = 1_i64;
    let mut allow_multiple = false;
    let mut local = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if !is_flag(arg) {
            return None;
        }
        match split_flag(arg).0 {
            "--job-type" => job_type = Some(take_value(args, &mut index)?),
            "--hostname" => hostname = Some(take_value(args, &mut index)?),
            "--limit" => {
                let value = take_value(args, &mut index)?;
                let trimmed = value.trim();
                let digits = trimmed.strip_prefix('+').unwrap_or(trimmed);
                if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
                    return None;
                }
                limit = digits.parse().ok()?;
            }
            "--allow-multiple" => {
                if arg.contains('=') {
                    return None;
                }
                allow_multiple = true;
                index += 1;
            }
            "--local" => {
                if arg.contains('=') {
                    return None;
                }
                local = true;
                index += 1;
            }
            "-v" | "--verbose" => {
                if arg.contains('=') {
                    return None;
                }
                index += 1;
            }
            _ => return None,
        }
    }
    if let Some(value) = &job_type
        && !matches!(
            value.as_str(),
            "SchedulerJob" | "TriggererJob" | "DagProcessorJob"
        )
    {
        // argparse's choices error (help + exit 2) stays on the reference CLI.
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
    if local {
        match local_hostname() {
            Some(value) => hostname = Some(value),
            None => return None,
        }
    }
    let job_type = job_type.unwrap_or_default();
    let count = match airflow_ops::alive_job_count(&job_type, hostname.as_deref(), limit).await {
        Ok(count) => count,
        Err(_) => return None,
    };
    match count {
        0 => exit_message("No alive jobs found."),
        1 => {
            println!("Found one alive job.");
            Some(0)
        }
        count if count > 1 && !allow_multiple => {
            exit_message(&format!("Found {count} alive jobs. Expected only one."))
        }
        count => {
            println!("Found {count} alive jobs.");
            Some(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_hostname_reads_the_machine_name() {
        let name = hostname_short().expect("hostname");
        assert!(!name.is_empty());
    }
}
