//! Native implementations of the Airflow admin CLI families (`pools`, `variables`,
//! `connections`, `dags`, `db`, `jobs`, `users`), matching Apache Airflow 3.4.1 stdout, stderr and exit
//! codes.

pub mod json;

mod connections;
mod console;
mod dag_writes;
mod dags;
mod db;
mod jobs;
mod pools;
mod users;
mod variables;

use std::io::Write;

/// `SystemExit("message")` writes the message to stderr and exits with status 1.
pub(crate) fn exit_message(message: &str) -> Option<i32> {
    eprintln!("{message}");
    Some(1)
}

/// Dispatch the ported family commands. `None` leaves the invocation to the P0 Python fallback.
pub async fn dispatch(args: &[String]) -> Option<i32> {
    match args.first().map(String::as_str) {
        Some("dags") => match dags::dispatch(&args[1..]).await {
            None => dag_writes::dispatch(&args[1..]).await,
            code => code,
        },
        Some("pools") => pools::dispatch(&args[1..]).await,
        Some("variables") => variables::dispatch(&args[1..]).await,
        Some("connections") => connections::dispatch(&args[1..]).await,
        Some("db") => db::dispatch(&args[1..]).await,
        Some("jobs") => jobs::dispatch(&args[1..]).await,
        Some("users") => users::dispatch(&args[1..]).await,
        _ => None,
    }
}

/// A write that failed in an import. Earlier entries are already saved, so this is an error and
/// not "not ported", which would run the whole command again.
pub(crate) fn write_failed(name: &str, err: impl std::fmt::Display) -> i32 {
    eprintln!("Could not save {name}: {err}");
    1
}

/// Render an Airflow rich table. Cell text goes through Rich markup parsing, as `Console.print` does.
pub(crate) fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let headers: Vec<String> = headers
        .iter()
        .map(|header| rich_markup_plain(header))
        .collect();
    let header_refs: Vec<&str> = headers.iter().map(String::as_str).collect();
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(|cell| rich_markup_plain(cell)).collect())
        .collect();
    airflow_cli_dags::render(&header_refs, &rows)
}

/// `rich.text.Text.from_markup(text).plain` for the tags `RE_TAGS` recognizes (`[a]`, `[/a]`,
/// `[@]`, `[#]`). Rich strips them from table cells, which mangles strings such as JSON arrays.
///
/// shortcut: Rich's `:shortcode:` emoji substitution is not emulated; upgrade if a cell uses one.
fn rich_markup_plain(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut plain = String::new();
    let tag_start = |c: Option<&char>| {
        c.is_some_and(|c| c.is_ascii_lowercase() || matches!(c, '#' | '@' | '/'))
    };
    let mut index = 0;
    while index < chars.len() {
        let backslash_start = index;
        while index < chars.len() && chars[index] == '\\' {
            index += 1;
        }
        let backslashes = index - backslash_start;
        if index < chars.len() && chars[index] == '[' && tag_start(chars.get(index + 1)) {
            let mut end = index + 2;
            while end < chars.len() && chars[end] != ']' && chars[end] != '[' {
                end += 1;
            }
            if end < chars.len() && chars[end] == ']' {
                out.push_str(&plain.replace("\\[", "["));
                plain.clear();
                for _ in 0..(backslashes / 2) {
                    out.push('\\');
                }
                if backslashes % 2 == 1 {
                    out.extend(&chars[index..=end]);
                }
                index = end + 1;
                continue;
            }
        }
        for &c in &chars[backslash_start..index] {
            plain.push(c);
        }
        if index < chars.len() {
            plain.push(chars[index]);
            index += 1;
        }
    }
    out.push_str(&plain.replace("\\[", "["));
    out
}

/// `CUSTOM_BACKEND_CONFIG_KEYS` (`parser.py`): a configured custom secrets backend needs the
/// Python provider implementation, so those invocations stay on the fallback.
pub(crate) fn custom_secrets_backend() -> bool {
    airflow_config::get("secrets", "backend").is_some_and(|value| !value.is_empty())
        || airflow_config::get("workers", "secrets_backend").is_some_and(|value| !value.is_empty())
}

pub(crate) fn hidden_entries_warning(entity: &str, env_prefix: &str) -> Option<String> {
    let has_env = std::env::vars().any(|(key, _)| key.starts_with(env_prefix));
    let has_backend = custom_secrets_backend();
    if !has_env && !has_backend {
        return None;
    }
    let mut sources = Vec::new();
    if has_env {
        sources.push(format!("`{env_prefix}*` environment variables"));
    }
    if has_backend {
        sources.push("a configured secrets backend".to_string());
    }
    Some(format!(
        "This list only includes {entity} stored in the metadata database. {} may also define {entity} -- including ones that override a database entry with the same ID -- that will not appear here.",
        sources.join(" and ")
    ))
}

/// `AirflowConsole(stderr=True).print(f"[bold yellow]Warning:[/bold yellow] {warning}\n")`.
pub(crate) fn print_warning(warning: &str) {
    let text = format!("Warning: {warning}");
    // Rich wraps at the console width (200 when stdout is not a tty) and the trailing `\n` in the
    // message produces the blank line after it.
    for line in wrap_text(&text, 200) {
        let _ = writeln!(std::io::stderr(), "{line}");
    }
    let _ = writeln!(std::io::stderr());
}

fn wrap_text(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();
    for word in text.split(' ') {
        if current.is_empty() {
            current.push_str(word);
        } else if current.chars().count() + 1 + word.chars().count() <= width {
            current.push(' ');
            current.push_str(word);
        } else {
            if current.chars().count() < width {
                current.push(' ');
            }
            lines.push(std::mem::take(&mut current));
            current.push_str(word);
        }
    }
    if !current.is_empty() {
        lines.push(current);
    }
    lines
}

/// Print bytes to stdout without panicking on a closed pipe.
pub(crate) fn write_stdout(text: &str) {
    let _ = std::io::stdout().write_all(text.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warning_wraps_like_rich() {
        let text = "Warning: This list only includes variables stored in the metadata database. `AIRFLOW_VAR_*` environment variables may also define variables -- including ones that override a database entry with the same ID -- that will not appear here.";
        assert_eq!(
            wrap_text(text, 200),
            [
                "Warning: This list only includes variables stored in the metadata database. `AIRFLOW_VAR_*` environment variables may also define variables -- including ones that override a database entry with the ",
                "same ID -- that will not appear here."
            ]
        );
    }

    #[test]
    fn rich_markup_strips_tags_like_rich() {
        assert_eq!(
            rich_markup_plain(r#"{"a": 1, "b": [true, null]}"#),
            r#"{"a": 1, "b": }"#
        );
        assert_eq!(rich_markup_plain(r#"{"x": [1, 2]}"#), r#"{"x": [1, 2]}"#);
        assert_eq!(rich_markup_plain("[bold]hi[/bold]"), "hi");
        assert_eq!(rich_markup_plain("a\\[b]c"), "a[b]c");
        assert_eq!(rich_markup_plain("\\\\[x]"), "\\");
    }
}
