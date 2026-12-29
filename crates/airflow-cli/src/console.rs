//! What the commands with rich console output share: the argument subset, `print_as` for tables
//! and JSON, and the audit row of `@action_cli`.

use std::collections::HashMap;

use serde_json::{Map, Value};
use sqlx::postgres::PgPool;

use crate::json::{dumps, repr, str_value};
use crate::table;

/// The argparse subset these commands need: `--flag value`, `--flag=value` and the short forms.
/// Anything else (`-v`, abbreviations, unknown flags) is left to the original.
pub(crate) struct Parsed {
    pub(crate) positionals: Vec<String>,
    values: HashMap<&'static str, String>,
    switches: Vec<String>,
}

impl Parsed {
    pub(crate) fn new(args: &[String], value_flags: &[&str], bool_flags: &[&str]) -> Option<Self> {
        let mut parsed = Parsed {
            positionals: Vec::new(),
            values: HashMap::new(),
            switches: Vec::new(),
        };
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            if !arg.starts_with('-') || arg == "-" {
                parsed.positionals.push(arg.clone());
                continue;
            }
            let (flag, inline) = match arg.split_once('=') {
                Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_string())),
                _ => (arg.as_str(), None),
            };
            let long: &'static str = match flag {
                "-o" | "--output" => "--output",
                "--state" => "--state",
                "--limit" => "--limit",
                "-s" | "--start-date" => "--start-date",
                "-e" | "--end-date" => "--end-date",
                "-d" | "--dag-id" => "--dag-id",
                "--no-backfill" => "--no-backfill",
                "-c" | "--conf" => "--conf",
                "-r" | "--run-id" => "--run-id",
                "-y" | "--yes" => "--yes",
                "--treat-dag-id-as-regex" => "--treat-dag-id-as-regex",
                _ => return None,
            };
            if bool_flags.contains(&long) && inline.is_none() {
                parsed.switches.push(long.to_string());
            } else if value_flags.contains(&long) {
                let value = match inline {
                    Some(value) => value,
                    None => args.next().filter(|value| !value.starts_with('-'))?.clone(),
                };
                parsed.values.insert(long, value);
            } else {
                return None;
            }
        }
        Some(parsed)
    }

    pub(crate) fn value(&self, flag: &str) -> Option<&str> {
        self.values.get(flag).map(String::as_str)
    }

    pub(crate) fn output(&self) -> &str {
        self.value("--output").unwrap_or("table")
    }

    pub(crate) fn switch(&self, flag: &str) -> bool {
        self.switches.iter().any(|switch| switch == flag)
    }
}

/// `AirflowConsole._normalize_data`: everything but `None` and containers becomes `str(value)`.
fn normalize(value: &Value, as_table: bool) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::Array(items) if as_table => Value::String(
            items
                .iter()
                .map(|item| str_value(&normalize(item, true)))
                .collect::<Vec<_>>()
                .join(","),
        ),
        Value::Array(items) => {
            Value::Array(items.iter().map(|item| normalize(item, false)).collect())
        }
        // A table keeps a mapping inside a list as its `str()`, values untouched.
        Value::Object(_) if as_table => Value::String(repr(value)),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| (key.clone(), normalize(item, false)))
                .collect(),
        ),
        other => Value::String(str_value(other)),
    }
}

/// `AirflowConsole.print_as` for `table` and `json`.
pub(crate) fn render(rows: &[Map<String, Value>], output: &str) -> String {
    let as_table = output == "table";
    let rows: Vec<Map<String, Value>> = rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|(key, value)| (key.clone(), normalize(value, as_table)))
                .collect()
        })
        .collect();
    if !as_table {
        let rows = rows.into_iter().map(Value::Object).collect();
        return format!("{}\n", dumps(&Value::Array(rows), None, false));
    }
    let headers: Vec<&str> = rows
        .first()
        .map(|row| row.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let cells: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.values().map(str_value).collect())
        .collect();
    table(&headers, &cells)
}

pub(crate) fn row<const N: usize>(fields: [(&str, Value); N]) -> Map<String, Value> {
    fields
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

/// `default_action_log`: the audit row `@action_cli` writes before the command runs. The caller
/// masks any secret in `command_line` first.
pub(crate) async fn log_action(
    pool: &PgPool,
    event: &str,
    dag_id: Option<&str>,
    command_line: Vec<String>,
) {
    let command = Value::Array(command_line.into_iter().map(Value::String).collect());
    let extra = serde_json::json!({
        "host_name": airflow_config::hostname::gethostname(),
        "full_command": repr(&command),
    });
    let written = sqlx::query(
        "insert into log (dttm, dag_id, event, owner, extra) values (now(), $1, $2, $3, $4)",
    )
    .bind(dag_id)
    .bind(event)
    .bind(airflow_config::port::getuser())
    .bind(dumps(&extra, None, false))
    .execute(pool)
    .await;
    if let Err(err) = written {
        eprintln!("Failed to log action {err}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split(' ').map(str::to_string).collect()
    }

    #[test]
    fn arguments_outside_the_subset_are_refused() {
        let flags = ["--output", "--limit"];
        let parsed = Parsed::new(&words("a -o json --limit=2"), &flags, &[]).unwrap();
        assert_eq!(parsed.positionals, ["a"]);
        assert_eq!(
            (parsed.output(), parsed.value("--limit")),
            ("json", Some("2"))
        );
        assert!(Parsed::new(&words("a -v"), &flags, &[]).is_none());
        assert!(Parsed::new(&words("a --state failed"), &flags, &[]).is_none());
        assert!(Parsed::new(&words("a --out json"), &flags, &[]).is_none());
    }

    #[test]
    fn values_print_as_the_console_does() {
        let value = serde_json::json!([{"name": "a", "ok": true}]);
        assert_eq!(
            str_value(&normalize(&value, true)),
            "{'name': 'a', 'ok': True}"
        );
        assert_eq!(
            dumps(&normalize(&value, false), None, false),
            r#"[{"name": "a", "ok": "True"}]"#
        );
    }
}
