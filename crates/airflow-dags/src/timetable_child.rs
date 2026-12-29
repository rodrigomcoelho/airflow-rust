//! A plugin timetable is user Python code: its methods run in
//! `scripts/backfill_timetable_child.py`, started with `RUST_API_BACKFILL_CHILD`.

use std::process::Stdio;
use std::time::Duration;

use airflow_db::line_child::{self, LineChild};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

type Interval = (DateTime<Utc>, DateTime<Utc>);

pub fn command() -> Option<String> {
    std::env::var("RUST_API_BACKFILL_CHILD")
        .ok()
        .filter(|command| !command.trim().is_empty())
}

/// Send one request to a new child and read its answer: the last non-empty stdout line.
pub async fn run(command: &str, request: &Value) -> Result<Value, String> {
    let failed = |err: &dyn std::fmt::Display| format!("backfill timetable child: {err}");
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| failed(&err))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(request.to_string().as_bytes())
            .await
            .map_err(|err| failed(&err))?;
    }
    let output = tokio::time::timeout(Duration::from_secs(120), child.wait_with_output())
        .await
        .map_err(|_| "backfill timetable child timed out".to_string())?
        .map_err(|err| failed(&err))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    serde_json::from_str(line).map_err(|_| failed(&String::from_utf8_lossy(&output.stderr).trim()))
}

/// One request to the scheduler's long-lived child (`--serve`), started at the first use: a
/// scheduled run would otherwise pay an interpreter and Airflow import each time.
pub async fn serve(command: &str, request: &Value) -> Result<Value, String> {
    static HOST: Mutex<Option<LineChild>> = Mutex::const_new(None);
    let line = line_child::call(&HOST, &format!("{command} --serve"), request)
        .await
        .map_err(|err| format!("timetable child: {err}"))?;
    let answer: Value =
        serde_json::from_str(&line).map_err(|err| format!("timetable child: {err}"))?;
    match answer.get("detail").and_then(Value::as_str) {
        Some(detail) => Err(detail.to_string()),
        None => Ok(answer),
    }
}

/// The data interval of a manual run at `at`. `Ok(None)`: a plugin timetable and no child
/// configured to ask.
pub async fn manual_interval(
    timetable: &Value,
    at: DateTime<Utc>,
) -> Result<Option<Interval>, String> {
    if let Some(interval) = airflow_timetable::manual_data_interval(timetable, at) {
        return Ok(Some(interval));
    }
    match command() {
        Some(command) => plugin_interval(&command, timetable, at).await.map(Some),
        None => Ok(None),
    }
}

async fn plugin_interval(
    command: &str,
    timetable: &Value,
    at: DateTime<Utc>,
) -> Result<Interval, String> {
    let request =
        json!({"mode": "manual_interval", "timetable": timetable, "run_after": at.to_rfc3339()});
    let answer = run(command, &request).await?;
    let read = |key: &str| {
        answer
            .get(key)
            .and_then(Value::as_str)
            .and_then(|text| text.parse::<DateTime<Utc>>().ok())
    };
    match (read("data_interval_start"), read("data_interval_end")) {
        (Some(start), Some(end)) => Ok((start, end)),
        _ => Err(answer
            .get("detail")
            .and_then(Value::as_str)
            .unwrap_or("backfill timetable child returned no data interval")
            .to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_child_answer_is_the_interval() {
        let at = "2026-11-19T00:00:00Z".parse().unwrap();
        let answer = r#"cat >/dev/null; echo '{"data_interval_start":"2026-11-18T00:00:00+00:00","data_interval_end":"2026-11-19T00:00:00+00:00"}'"#;
        let (start, end) = plugin_interval(answer, &json!({}), at).await.unwrap();
        assert_eq!(
            (start.to_rfc3339(), end),
            ("2026-11-18T00:00:00+00:00".into(), at)
        );
        let failure = r#"cat >/dev/null; echo '{"status":500,"detail":"ValueError: boom"}'"#;
        assert_eq!(
            plugin_interval(failure, &json!({}), at).await.unwrap_err(),
            "ValueError: boom"
        );
    }
}
