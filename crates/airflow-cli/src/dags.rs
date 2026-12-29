//! `airflow dags` read commands, matching Airflow 3.4.1 (`cli/commands/dag_command.py`).
//!
//! Every command decides from the database alone whether it can answer exactly; anything else
//! returns `None` before writing, so the original CLI runs it.

use std::collections::HashMap;

use serde_json::{Map, Value};
use sqlx::Row;
use sqlx::postgres::{PgPool, PgRow};
use sqlx::types::chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};

use crate::json::{dumps, repr, str_value};
use crate::{table, write_stdout};

/// What a command prints, once it is known to be native.
struct Outcome {
    event: &'static str,
    dag_id: Option<String>,
    stdout: String,
    stderr: String,
    code: i32,
}

impl Outcome {
    fn new(event: &'static str, dag_id: Option<&str>, stdout: String) -> Self {
        Outcome {
            event,
            dag_id: dag_id.map(str::to_string),
            stdout,
            stderr: String::new(),
            code: 0,
        }
    }

    /// `raise SystemExit("message")`.
    fn exit(event: &'static str, dag_id: &str, message: String) -> Self {
        Outcome {
            stderr: format!("{message}\n"),
            code: 1,
            ..Outcome::new(event, Some(dag_id), String::new())
        }
    }
}

pub async fn dispatch(args: &[String]) -> Option<i32> {
    let (command, rest) = args.split_first()?;
    let (value_flags, positionals): (&[&str], usize) = match command.as_str() {
        "details" => (&["--output"], 1),
        "list-runs" => (
            &[
                "--output",
                "--state",
                "--limit",
                "--start-date",
                "--end-date",
            ],
            1,
        ),
        "list-jobs" => (&["--output", "--state", "--limit", "--dag-id"], 0),
        "list-import-errors" => (&["--output"], 0),
        "state" => (&[], 2),
        "next-execution" => (&[], 1),
        _ => return None,
    };
    let bool_flags: &[&str] = if command == "list-runs" {
        &["--no-backfill"]
    } else {
        &[]
    };
    let parsed = Parsed::new(rest, value_flags, bool_flags)?;
    if parsed.positionals.len() != positionals
        || !matches!(parsed.output(), "table" | "json")
        // The team a row belongs to, and who may see it, are the original's to decide.
        || airflow_config::multi_team()
    {
        return None;
    }
    let pool = airflow_db::pool().await?;
    let outcome = match command.as_str() {
        "details" => details(pool, &parsed).await,
        "list-runs" => list_runs(pool, &parsed).await,
        "list-jobs" => list_jobs(pool, &parsed).await,
        "list-import-errors" => list_import_errors(pool, &parsed).await,
        "state" => state(pool, &parsed).await,
        _ => next_execution(pool, &parsed).await,
    }?;
    log_action(pool, outcome.event, outcome.dag_id.as_deref()).await;
    eprint!("{}", outcome.stderr);
    write_stdout(&outcome.stdout);
    Some(outcome.code)
}

/// The argparse subset these commands need: `--flag value`, `--flag=value` and the short forms.
/// Anything else (`-v`, abbreviations, unknown flags) is left to the original.
struct Parsed {
    positionals: Vec<String>,
    values: HashMap<&'static str, String>,
    switches: Vec<String>,
}

impl Parsed {
    fn new(args: &[String], value_flags: &[&str], bool_flags: &[&str]) -> Option<Self> {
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

    fn value(&self, flag: &str) -> Option<&str> {
        self.values.get(flag).map(String::as_str)
    }

    fn output(&self) -> &str {
        self.value("--output").unwrap_or("table")
    }

    fn switch(&self, flag: &str) -> bool {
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
fn render(rows: &[Map<String, Value>], output: &str) -> String {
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

fn row<const N: usize>(fields: [(&str, Value); N]) -> Map<String, Value> {
    fields
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn text(row: &PgRow, column: &str) -> Option<Option<String>> {
    row.try_get(column).ok()
}

fn time(row: &PgRow, column: &str) -> Option<Option<DateTime<Utc>>> {
    row.try_get(column).ok()
}

/// `datetime.isoformat()` of a UTC value; `separator` is `' '` for `str(datetime)`.
fn python_time(value: DateTime<Utc>, separator: char) -> String {
    let micros = value.timestamp_subsec_micros();
    let fraction = if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}")
    };
    format!(
        "{}{separator}{}{fraction}+00:00",
        value.format("%Y-%m-%d"),
        value.format("%H:%M:%S")
    )
}

async fn dag_exists(pool: &PgPool, dag_id: &str) -> Option<bool> {
    sqlx::query_scalar("select exists(select 1 from dag where dag_id = $1)")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .ok()
}

fn unknown_dag(event: &'static str, dag_id: &str) -> Outcome {
    Outcome::exit(
        event,
        dag_id,
        format!("DAG: {dag_id} does not exist in 'dag' table"),
    )
}

/// The `DAGResponse` fields holding a datetime, which `model_dump` leaves as `datetime` objects.
const DAG_TIMES: [&str; 6] = [
    "last_parsed_time",
    "last_expired",
    "next_dagrun_logical_date",
    "next_dagrun_data_interval_start",
    "next_dagrun_data_interval_end",
    "next_dagrun_run_after",
];

async fn details(pool: &PgPool, parsed: &Parsed) -> Option<Outcome> {
    const EVENT: &str = "cli_dag_details";
    let dag_id = parsed.positionals[0].as_str();
    // An error here includes an unset `[api] secret_key`, which signs `file_token`.
    let Some(dag) = airflow_dags::dag_list::get(pool, dag_id).await.ok()? else {
        return Some(unknown_dag(EVENT, dag_id));
    };
    let Value::Object(mut fields) = serde_json::to_value(dag).ok()? else {
        return None;
    };
    for name in DAG_TIMES {
        if let Some(Value::String(value)) = fields.get_mut(name) {
            *value = value.replace('T', " ").replace('Z', "+00:00");
        }
    }
    let rows = if parsed.output() == "table" {
        fields
            .into_iter()
            .map(|(name, value)| {
                row([
                    ("property_name", Value::String(name)),
                    ("property_value", value),
                ])
            })
            .collect()
    } else {
        vec![fields]
    };
    Some(Outcome::new(
        EVENT,
        Some(dag_id),
        render(&rows, parsed.output()),
    ))
}

/// The explicit forms of `pendulum.parse` that are unambiguous; naive ones only under UTC.
fn parse_time(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(value) {
        return Some(parsed.with_timezone(&Utc));
    }
    let zone = airflow_config::get("core", "default_timezone").unwrap_or_else(|| "utc".into());
    if !zone.eq_ignore_ascii_case("utc") {
        return None;
    }
    NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
        .ok()
        .or_else(|| {
            NaiveDate::parse_from_str(value, "%Y-%m-%d")
                .ok()?
                .and_hms_opt(0, 0, 0)
        })
        .map(|naive| naive.and_utc())
}

async fn list_runs(pool: &PgPool, parsed: &Parsed) -> Option<Outcome> {
    const EVENT: &str = "cli_dag_list_dag_runs";
    let dag_id = parsed.positionals[0].as_str();
    let state = parsed.value("--state");
    if state.is_some_and(|state| !["queued", "running", "success", "failed"].contains(&state)) {
        return None;
    }
    let limit: Option<i64> = match parsed.value("--limit") {
        Some(limit) => Some(limit.parse().ok().filter(|limit| *limit > 0)?),
        None => None,
    };
    let date = |flag: &str| match parsed.value(flag) {
        Some(value) => parse_time(value).map(Some),
        None => Some(None),
    };
    let (start, end) = (date("--start-date")?, date("--end-date")?);
    if !dag_exists(pool, dag_id).await? {
        return Some(unknown_dag(EVENT, dag_id));
    }
    let found = sqlx::query(
        "select run_id, state, run_after, logical_date, start_date, end_date from dag_run \
         where dag_id = $1 \
           and ($2::text is null or state = $2) \
           and (not $3 or run_type <> 'backfill_job') \
           and ($4::timestamptz is null or logical_date >= $4) \
           and ($5::timestamptz is null or logical_date <= $5) \
         order by run_after desc, logical_date limit $6",
    )
    .bind(dag_id)
    .bind(state)
    .bind(parsed.switch("--no-backfill"))
    .bind(start)
    .bind(end)
    .bind(limit)
    .fetch_all(pool)
    .await
    .ok()?;
    let optional = |value: Option<DateTime<Utc>>| {
        Value::String(value.map_or_else(String::new, |value| python_time(value, 'T')))
    };
    let rows = found
        .iter()
        .map(|found| {
            Some(row([
                ("dag_id", Value::String(dag_id.to_string())),
                ("run_id", Value::String(text(found, "run_id")??)),
                ("state", text(found, "state")?.into()),
                ("run_after", optional(time(found, "run_after")?)),
                ("logical_date", optional(time(found, "logical_date")?)),
                ("start_date", optional(time(found, "start_date")?)),
                ("end_date", optional(time(found, "end_date")?)),
            ]))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Outcome::new(
        EVENT,
        Some(dag_id),
        render(&rows, parsed.output()),
    ))
}

async fn list_jobs(pool: &PgPool, parsed: &Parsed) -> Option<Outcome> {
    const EVENT: &str = "cli_dag_list_jobs";
    let dag_id = parsed.value("--dag-id");
    let state = parsed.value("--state");
    if state.is_some_and(|state| !["running", "success", "restarting", "failed"].contains(&state)) {
        return None;
    }
    let limit: Option<i64> = match parsed.value("--limit") {
        Some(limit) => Some(limit.parse().ok().filter(|limit| *limit >= 0)?),
        None => None,
    };
    let filter = dag_id.filter(|dag_id| !dag_id.is_empty());
    if let Some(dag_id) = filter
        && !dag_exists(pool, dag_id).await?
    {
        return Some(unknown_dag(EVENT, dag_id));
    }
    let found = sqlx::query(
        "select dag_id, state, job_type, start_date, end_date from job \
         where ($1::text is null or dag_id = $1) and ($2::text is null or state = $2) \
         order by start_date desc limit $3",
    )
    .bind(filter)
    .bind(state)
    .bind(limit)
    .fetch_all(pool)
    .await
    .ok()?;
    // Every field is `str()`-ed by the command, so a NULL reads `None` in JSON too.
    let word = |value: Option<String>| Value::String(value.unwrap_or_else(|| "None".into()));
    let moment = |value: Option<DateTime<Utc>>| word(value.map(|value| python_time(value, ' ')));
    let rows = found
        .iter()
        .map(|found| {
            Some(row([
                ("dag_id", word(text(found, "dag_id")?)),
                ("state", word(text(found, "state")?)),
                ("job_type", word(text(found, "job_type")?)),
                ("start_date", moment(time(found, "start_date")?)),
                ("end_date", moment(time(found, "end_date")?)),
            ]))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Outcome::new(EVENT, dag_id, render(&rows, parsed.output())))
}

async fn list_import_errors(pool: &PgPool, parsed: &Parsed) -> Option<Outcome> {
    let found = sqlx::query("select bundle_name, filename, stacktrace from import_error")
        .fetch_all(pool)
        .await
        .ok()?;
    let word = |value: Option<String>| Value::String(value.unwrap_or_default());
    let rows = found
        .iter()
        .map(|found| {
            Some(row([
                ("bundle_name", word(text(found, "bundle_name")?)),
                ("filepath", word(text(found, "filename")?)),
                ("error", word(text(found, "stacktrace")?)),
            ]))
        })
        .collect::<Option<Vec<_>>>()?;
    let mut outcome = Outcome::new(
        "cli_dag_list_import_errors",
        None,
        render(&rows, parsed.output()),
    );
    outcome.code = i32::from(!rows.is_empty());
    Some(outcome)
}

async fn state(pool: &PgPool, parsed: &Parsed) -> Option<Outcome> {
    const EVENT: &str = "cli_dag_state";
    let (dag_id, value) = (
        parsed.positionals[0].as_str(),
        parsed.positionals[1].as_str(),
    );
    if !dag_exists(pool, dag_id).await? {
        return Some(unknown_dag(EVENT, dag_id));
    }
    let mut run = sqlx::query("select state, conf from dag_run where dag_id = $1 and run_id = $2")
        .bind(dag_id)
        .bind(value)
        .fetch_optional(pool)
        .await
        .ok()?;
    if run.is_none() {
        match parse_time(value) {
            Some(logical_date) => {
                run = sqlx::query(
                    "select state, conf from dag_run where dag_id = $1 and logical_date = $2 \
                     order by id desc limit 1",
                )
                .bind(dag_id)
                .bind(logical_date)
                .fetch_optional(pool)
                .await
                .ok()?;
            }
            // Without a digit no date is found by either parser; other spellings are pendulum's.
            None if value.bytes().any(|byte| byte.is_ascii_digit()) => return None,
            None => {}
        }
    }
    let line = match run {
        None => "None".to_string(),
        Some(run) => {
            let state = text(&run, "state")?.unwrap_or_else(|| "None".into());
            match run.try_get::<Option<Value>, _>("conf").ok()? {
                Some(conf) if truthy(&conf) => format!("{state}, {}", dumps(&conf, None, false)),
                _ => state,
            }
        }
    };
    Some(Outcome::new(EVENT, Some(dag_id), format!("{line}\n")))
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64() != Some(0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

/// Timetables that answer the first next run from the `dag` row (`Timetable.
/// next_run_info_from_dag_model`); partitioned and user timetables stay on the original.
const ROW_TIMETABLES: [&str; 7] = [
    "airflow.timetables.simple.NullTimetable",
    "airflow.timetables.simple.OnceTimetable",
    "airflow.timetables.simple.ContinuousTimetable",
    "airflow.timetables.interval.CronDataIntervalTimetable",
    "airflow.timetables.interval.DeltaDataIntervalTimetable",
    "airflow.timetables.trigger.CronTriggerTimetable",
    "airflow.timetables.trigger.DeltaTriggerTimetable",
];

async fn next_execution(pool: &PgPool, parsed: &Parsed) -> Option<Outcome> {
    const EVENT: &str = "cli_dag_next_execution";
    let dag_id = parsed.positionals[0].as_str();
    let found = sqlx::query(
        "select d.is_paused, d.timetable_partitioned, d.next_dagrun_create_after, \
                d.next_dagrun_data_interval_start, s.data, s.data_compressed \
         from dag d \
         join dag_version v on v.dag_id = d.dag_id \
         join serialized_dag s on s.dag_version_id = v.id \
         where d.dag_id = $1 order by v.version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .ok()?;
    let Some(found) = found else {
        return Some(Outcome::exit(
            EVENT,
            dag_id,
            format!("DAG: {dag_id} does not exist in the database"),
        ));
    };
    let data = match found
        .try_get::<Option<Vec<u8>>, _>("data_compressed")
        .ok()?
    {
        Some(blob) => airflow_db::decode_compressed_payload(&blob).ok()?,
        None => found.try_get::<Option<Value>, _>("data").ok()??,
    };
    let timetable = data.pointer("/dag/timetable/__type")?.as_str()?;
    if found.try_get::<bool, _>("timetable_partitioned").ok()?
        || !ROW_TIMETABLES.contains(&timetable)
    {
        return None;
    }
    let mut stderr = String::new();
    if found.try_get::<bool, _>("is_paused").ok()? {
        stderr.push_str("[INFO] Please be reminded this DAG is PAUSED now.\n");
    }
    let line = if time(&found, "next_dagrun_create_after")?.is_none() {
        stderr.push_str(
            "[WARN] No following schedule can be found. This DAG may have schedule interval \
             '@once' or `None`.\n",
        );
        "None".to_string()
    } else {
        // A row without an interval predates it; the original infers one from the timetable.
        python_time(time(&found, "next_dagrun_data_interval_start")??, 'T')
    };
    let mut outcome = Outcome::new(EVENT, Some(dag_id), format!("{line}\n"));
    outcome.stderr = stderr;
    Some(outcome)
}

/// `default_action_log`: the audit row `@action_cli` writes before the command runs. None of these
/// commands takes a secret, so the command line needs no masking.
async fn log_action(pool: &PgPool, event: &str, dag_id: Option<&str>) {
    let command = Value::Array(std::env::args().map(Value::String).collect());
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
        let moment = parse_time("2026-01-02").unwrap();
        assert_eq!(python_time(moment, ' '), "2026-01-02 00:00:00+00:00");
    }
}
