//! `airflow dags` write commands (`pause`, `unpause`, `trigger`), matching Airflow
//! 3.4.1 (`cli/commands/dag_command.py`).
//!
//! Only the successful shapes are native. A command that would fail, prompt or need more than the
//! database returns `None` before writing, so the original CLI answers it.

use serde_json::{Map, Value};
use sqlx::Row;
use sqlx::postgres::PgPool;

use crate::console::{Parsed, log_action, render, row};
use crate::json::dumps;
use crate::write_stdout;

/// `MASKED_VALUE` of `utils/cli.py`.
const MASKED: &str = "********";

pub async fn dispatch(args: &[String]) -> Option<i32> {
    let (command, rest) = args.split_first()?;
    let (value_flags, bool_flags): (&[&str], &[&str]) = match command.as_str() {
        "pause" | "unpause" => (&["--output"], &["--yes", "--treat-dag-id-as-regex"]),
        "trigger" => (&["--output", "--conf", "--run-id"], &[]),
        _ => return None,
    };
    let parsed = Parsed::new(rest, value_flags, bool_flags)?;
    if parsed.positionals.len() != 1
        || !matches!(parsed.output(), "table" | "json")
        // The team a row belongs to, and who may see it, are the original's to decide.
        || airflow_config::multi_team()
    {
        return None;
    }
    let pool = airflow_db::pool().await?;
    match command.as_str() {
        "trigger" => trigger(pool, &parsed).await,
        _ => set_is_paused(pool, &parsed, command == "pause").await,
    }
}

/// The write is done (or failed half way): log, print and never fall back.
async fn finish(
    pool: &PgPool,
    event: &str,
    dag_id: &str,
    command_line: Vec<String>,
    result: Result<String, String>,
) -> Option<i32> {
    log_action(pool, event, Some(dag_id), command_line).await;
    match result {
        Ok(stdout) => {
            write_stdout(&stdout);
            Some(0)
        }
        Err(err) => {
            eprintln!("airflow: {err}");
            Some(1)
        }
    }
}

async fn set_is_paused(pool: &PgPool, parsed: &Parsed, is_paused: bool) -> Option<i32> {
    let dag_id = parsed.positionals[0].as_str();
    let regex = parsed.switch("--treat-dag-id-as-regex");
    let filter = if regex { "dag_id ~ $1" } else { "dag_id = $1" };
    let mut tx = pool.begin().await.ok()?;
    let found: Vec<(String, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "select dag_id, is_paused from dag where {filter} and (is_paused <> $2 or is_draining) \
         for update"
    )))
    .bind(dag_id)
    .bind(is_paused)
    .fetch_all(&mut *tx)
    .await
    .ok()?;
    // The original asks before it touches the matches of a pattern.
    if regex && !found.is_empty() && !parsed.switch("--yes") {
        return None;
    }
    let dag_ids: Vec<&str> = found.iter().map(|(dag_id, _)| dag_id.as_str()).collect();
    sqlx::query("update dag set is_paused = $2, is_draining = false where dag_id = any($1)")
        .bind(&dag_ids)
        .bind(is_paused)
        .execute(&mut *tx)
        .await
        .ok()?;
    tx.commit().await.ok()?;

    let stdout = if found.is_empty() && parsed.output() == "table" {
        format!(
            "No {}paused DAGs were found\n",
            if is_paused { "un" } else { "" }
        )
    } else {
        let rows: Vec<Map<String, Value>> = found
            .into_iter()
            .map(|(dag_id, old)| {
                row([
                    ("dag_id", Value::String(dag_id)),
                    ("is_paused", Value::Bool(old)),
                ])
            })
            .collect();
        render(&rows, parsed.output())
    };
    let event = if is_paused {
        "cli_dag_pause"
    } else {
        "cli_dag_unpause"
    };
    let command_line = std::env::args().collect();
    finish(pool, event, dag_id, command_line, Ok(stdout)).await
}

async fn trigger(pool: &PgPool, parsed: &Parsed) -> Option<i32> {
    let dag_id = parsed.positionals[0].as_str();
    let conf: Option<Value> = match parsed.value("--conf") {
        Some(text) => Some(serde_json::from_str(text).ok().filter(Value::is_object)?),
        None => None,
    };
    // A user timetable may name the run itself; only the built-in ones are known here.
    let serialized = sqlx::query(
        "select s.data, s.data_compressed from dag_version v \
         join serialized_dag s on s.dag_version_id = v.id \
         where v.dag_id = $1 order by v.version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .ok()??;
    let data = match serialized
        .try_get::<Option<Vec<u8>>, _>("data_compressed")
        .ok()?
    {
        // The run is created from `data`; a compressed document is the original's.
        Some(_) => return None,
        None => serialized.try_get::<Option<Value>, _>("data").ok()??,
    };
    if !data
        .pointer("/dag/timetable/__type")?
        .as_str()?
        .starts_with("airflow.")
    {
        return None;
    }

    // The create path does not validate `conf` against the params.
    if params_can_refuse(&data) {
        return None;
    }

    let mut body = serde_json::json!({ "logical_date": null });
    if let Some(conf) = &conf {
        body["conf"] = conf.clone();
    }
    if let Some(run_id) = parsed.value("--run-id") {
        body["dag_run_id"] = run_id.into();
    }
    let user = airflow_config::port::getuser();
    // An `Err` wrote nothing, so the original can run the command and word the error.
    let (run_id, committed) = airflow_dags::dags_write::insert_run(
        pool,
        dag_id,
        &serde_json::to_vec(&body).ok()?,
        airflow_dags::TriggeredBy::Cli,
        airflow_dags::RunKind::Manual,
        Some(&user),
    )
    .await
    .ok()?;
    // A failed commit may have created the run: running the original could create a second one.
    let result = committed.map_err(|err| err.to_string()).map(|()| {
        let null = || Value::Null;
        let text = |value: &str| Value::String(value.to_string());
        let fields = row([
            ("conf", conf.unwrap_or_else(|| serde_json::json!({}))),
            ("dag_id", text(dag_id)),
            ("dag_run_id", text(&run_id)),
            ("data_interval_start", null()),
            ("data_interval_end", null()),
            ("end_date", null()),
            ("last_scheduling_decision", null()),
            ("logical_date", null()),
            ("run_type", text("manual")),
            ("start_date", null()),
            ("state", text("queued")),
            ("triggering_user_name", text(&user)),
        ]);
        render(&[fields], parsed.output())
    });
    let command_line = masked_command_line(std::env::args().collect());
    finish(pool, "cli_dag_trigger", dag_id, command_line, result).await
}

/// Whether a param of the serialized Dag has a schema or no default, so a `conf` can be refused.
fn params_can_refuse(data: &Value) -> bool {
    let Some(params) = data.pointer("/dag/params").and_then(Value::as_array) else {
        return false;
    };
    params.iter().any(|pair| {
        let schema = pair.pointer("/1/schema/__var").and_then(Value::as_object);
        schema.is_some_and(|schema| !schema.is_empty())
            || pair.pointer("/1/default/__type").and_then(Value::as_str) == Some("arg_not_set")
    })
}

/// `_mask_full_command` for `--conf`: the JSON is re-serialized with sensitive keys masked.
fn masked_command_line(mut args: Vec<String>) -> Vec<String> {
    let mut is_value = false;
    for arg in &mut args {
        let (prefix, value) = if is_value {
            ("", arg.as_str())
        } else if let Some(value) = arg.strip_prefix("--conf=") {
            ("--conf=", value)
        } else {
            is_value = arg == "-c" || arg == "--conf";
            continue;
        };
        is_value = false;
        let masked = serde_json::from_str::<Value>(value).map_or_else(
            |_| MASKED.to_string(),
            |value| dumps(&redact(&value), None, false),
        );
        *arg = format!("{prefix}{masked}");
    }
    args
}

/// `_redact_structure`: values under sensitive keys, at any depth, also inside JSON strings.
fn redact(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| {
                    let item = if airflow_conn::should_hide_value_for_key(key) {
                        Value::String(MASKED.to_string())
                    } else {
                        redact(item)
                    };
                    (key.clone(), item)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(redact).collect()),
        Value::String(text) if text.trim_start().starts_with(['{', '[']) => {
            match serde_json::from_str::<Value>(text) {
                Ok(parsed) => {
                    let redacted = redact(&parsed);
                    if redacted == parsed {
                        value.clone()
                    } else {
                        Value::String(dumps(&redacted, None, false))
                    }
                }
                Err(_) => value.clone(),
            }
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dag_whose_params_can_refuse_stays_on_the_original() {
        let dag = |default: Value, schema: Value| {
            serde_json::json!({"dag": {"params": [["n", {
                "__class": "airflow.sdk.definitions.param.Param",
                "default": default,
                "schema": {"__type": "dict", "__var": schema},
            }]]}})
        };
        let one = serde_json::json!(1);
        let unset = serde_json::json!({"__type": "arg_not_set", "__var": null});
        assert!(!params_can_refuse(&serde_json::json!({"dag": {}})));
        assert!(!params_can_refuse(&dag(one.clone(), serde_json::json!({}))));
        assert!(params_can_refuse(&dag(
            one,
            serde_json::json!({"type": "integer"})
        )));
        assert!(params_can_refuse(&dag(unset, serde_json::json!({}))));
    }

    #[test]
    fn conf_secrets_never_reach_the_audit_row() {
        let conf = r#"{"password": "hunter2", "a": {"token": "t"}, "n": 1}"#;
        let expected = r#"{"password": "********", "a": {"token": "********"}, "n": 1}"#;
        for args in [vec!["-c", conf], vec!["--conf", conf]] {
            let masked = masked_command_line(args.iter().map(|a| a.to_string()).collect());
            assert_eq!(masked[1], expected);
        }
        let masked = masked_command_line(vec![format!("--conf={conf}"), "dag".into()]);
        assert_eq!(masked, [format!("--conf={expected}"), "dag".into()]);
        assert_eq!(
            masked_command_line(vec!["-c".into(), "{".into()])[1],
            MASKED
        );
    }
}
