//! Queue selection for the native worker.
//!
//! `airflow celery worker -q a,b` overrides `[operators] default_queue`; the native
//! `RUST_WORKER_QUEUE` override stays accepted (and may list several queues) for existing
//! deployments and harnesses.

/// `[operators] default_queue` default (`config_templates/config.yml`).
pub const DEFAULT_QUEUE: &str = "default";

/// Split a Celery queue list (`-q a,b`, `RUST_WORKER_QUEUE`, or `[operators] default_queue`).
pub fn parse_queues(raw: &str) -> Vec<String> {
    let mut queues = Vec::new();
    for queue in raw
        .split(',')
        .map(str::trim)
        .filter(|queue| !queue.is_empty())
    {
        if !queues.iter().any(|known| known == queue) {
            queues.push(queue.to_string());
        }
    }
    queues
}

/// Parse `-q`/`--queues` from worker arguments, like the Airflow worker CLI. Unknown flags are
/// left to the caller (the worker only owns queue selection).
pub fn queues_from_args(args: &[String]) -> Result<Option<String>, String> {
    let mut queues = None;
    let mut index = 0;
    while index < args.len() {
        let argument = args[index].as_str();
        match argument {
            "-q" | "--queues" => {
                let value = args
                    .get(index + 1)
                    .ok_or_else(|| format!("argument {argument}: expected one argument"))?;
                queues = Some(value.clone());
                index += 1;
            }
            _ => {
                if let Some(value) = argument.strip_prefix("--queues=") {
                    queues = Some(value.to_string());
                } else if let Some(value) = argument
                    .strip_prefix("-q")
                    .filter(|value| !value.is_empty())
                {
                    queues = Some(value.to_string());
                }
            }
        }
        index += 1;
    }
    Ok(queues)
}

/// Resolve the queues one worker consumes: `RUST_WORKER_QUEUE` (legacy override), then the CLI
/// flag, then `[operators] default_queue`, then `default`.
pub fn resolve_queues(
    env_override: Option<&str>,
    cli: Option<&str>,
    configured_default: Option<&str>,
) -> Vec<String> {
    for source in [env_override, cli, configured_default]
        .into_iter()
        .flatten()
    {
        let queues = parse_queues(source);
        if !queues.is_empty() {
            return queues;
        }
    }
    vec![DEFAULT_QUEUE.to_string()]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    #[test]
    fn queue_lists_split_trim_and_dedupe() {
        assert_eq!(parse_queues(" a , b,a ,, "), ["a", "b"]);
        assert!(parse_queues(" , ").is_empty());
    }

    #[test]
    fn worker_flags_match_the_celery_cli() {
        assert_eq!(
            queues_from_args(&args(&["-q", "a,b"])).unwrap().as_deref(),
            Some("a,b")
        );
        assert_eq!(
            queues_from_args(&args(&["--queues", "x"]))
                .unwrap()
                .as_deref(),
            Some("x")
        );
        assert_eq!(
            queues_from_args(&args(&["--queues=a,b"]))
                .unwrap()
                .as_deref(),
            Some("a,b")
        );
        assert_eq!(
            queues_from_args(&args(&["-qa,b"])).unwrap().as_deref(),
            Some("a,b")
        );
        assert_eq!(queues_from_args(&args(&["--healthcheck"])).unwrap(), None);
        assert!(queues_from_args(&args(&["-q"])).is_err());
        assert_eq!(
            queues_from_args(&args(&["-q", "first", "-q", "second"]))
                .unwrap()
                .as_deref(),
            Some("second")
        );
    }

    #[test]
    fn queue_precedence_is_env_then_cli_then_config_then_default() {
        assert_eq!(
            resolve_queues(Some("env_a,env_b"), Some("cli"), Some("cfg")),
            ["env_a", "env_b"]
        );
        assert_eq!(
            resolve_queues(None, Some("cli_a,cli_b"), Some("cfg")),
            ["cli_a", "cli_b"]
        );
        assert_eq!(resolve_queues(None, None, Some("cfg_a")), ["cfg_a"]);
        assert_eq!(resolve_queues(None, None, None), [DEFAULT_QUEUE]);
        assert_eq!(resolve_queues(Some(" "), None, Some("cfg")), ["cfg"]);
    }
}
