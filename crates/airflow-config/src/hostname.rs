//! `[core] hostname_callable`: the machine name the reference writes into job rows
//! (`Job.hostname`), Celery node names and kombu origins (`airflow.utils.net.get_hostname`).

use std::process::Command;

/// Run `hostname`, optionally with a flag (`-f` for the fully qualified name).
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
///
/// The environment comes first so a deployment (or the harness) can hand the process a name
/// that its peers resolve; Docker sets `HOSTNAME` to the container hostname anyway.
fn hostname_short() -> Option<String> {
    if let Ok(value) = std::env::var("HOSTNAME") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    for path in ["/proc/sys/kernel/hostname", "/etc/hostname"] {
        if let Ok(text) = std::fs::read_to_string(path) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    hostname_command(None)
}

/// `airflow.utils.net.get_hostname()`: the value of `[core] hostname_callable`, for the
/// callables the native binaries know. An unknown callable is a Python import we cannot run:
/// the environment's name is the best effort then.
pub fn get_hostname() -> Option<String> {
    match crate::get("core", "hostname_callable").as_deref() {
        None | Some("airflow.utils.net.getfqdn") => {
            let short = hostname_short()?;
            Some(hostname_command(Some("-f")).unwrap_or(short))
        }
        _ => hostname_short(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hostname_is_read_from_the_machine() {
        let name = hostname_short().expect("hostname");
        assert!(!name.is_empty());
    }
}
