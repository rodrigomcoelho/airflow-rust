//! The scheduler's deadline sweep: a missed deadline queues its callback.
//!
//! Sources: `jobs/scheduler_job_runner.py:2099-2119` (the expired-deadline query),
//! `models/deadline.py:160-330` (`handle_miss`, the context and the callback queues) and
//! `models/callback.py:241-296` (the triggerer/executor split).

use std::sync::PoisonError;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};

/// The `ExtendedJSON` encoding of a plain mapping: every mapping becomes a dict envelope.
fn encode_data(value: &Value) -> Value {
    match value {
        Value::Object(map) if map.contains_key("__type") && map.contains_key("__var") => {
            value.clone()
        }
        Value::Object(map) => {
            let encoded = map
                .iter()
                .map(|(key, value)| (key.clone(), encode_data(value)))
                .collect::<Map<_, _>>();
            json!({"__var": encoded, "__type": "dict"})
        }
        Value::Array(items) => Value::Array(items.iter().map(encode_data).collect()),
        other => other.clone(),
    }
}

fn seconds(value: DateTime<Utc>) -> f64 {
    value.timestamp() as f64 + f64::from(value.timestamp_subsec_micros()) / 1_000_000.0
}

/// The `ExtendedJSON` datetime leaf: `{"__var": <timestamp>, "__type": "datetime"}`.
fn encode_datetime(value: DateTime<Utc>) -> Value {
    json!({"__var": seconds(value), "__type": "datetime"})
}

/// The callback data column's context: `{"dag_run": <dict envelope>, "deadline": ...}`.
fn encoded_context(run_json: &Value, deadline_id: &str, deadline_time: DateTime<Utc>) -> Value {
    json!({
        "__var": {
            "dag_run": encode_data(run_json),
            "deadline": {
                "__var": {"id": deadline_id, "deadline_time": encode_datetime(deadline_time)},
                "__type": "dict",
            },
        },
        "__type": "dict",
    })
}

/// The SDK serde datetime (`pendulum.datetime.DateTime` version 2, UTC).
fn sdk_datetime(value: DateTime<Utc>) -> Value {
    json!({
        "__classname__": "datetime.datetime",
        "__version__": 2,
        "__data__": {
            "timestamp": seconds(value),
            "tz": {
                "__classname__": "builtins.tuple",
                "__version__": 1,
                "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, true],
            },
        },
    })
}

/// Undo the `ExtendedJSON` dict envelopes of the stored callback kwargs.
fn unwrap_data(value: &Value) -> Value {
    match value {
        Value::Object(map) if map.get("__type").and_then(Value::as_str) == Some("dict") => {
            map.get("__var").map(unwrap_data).unwrap_or(Value::Null)
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), unwrap_data(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(unwrap_data).collect()),
        other => other.clone(),
    }
}

/// `handle_miss` on one expired deadline. `data` is the stored ExtendedJSON envelope.
async fn handle_miss(
    tx: &mut Transaction<'_, Postgres>,
    deadline_id: &str,
    deadline_time: DateTime<Utc>,
    run_pk: i32,
    callback_id: &str,
    callback_type: &str,
    data: &Value,
) -> Result<(), sqlx::Error> {
    let run = sqlx::query("select dag_id, run_id from dag_run where id = $1")
        .bind(run_pk)
        .fetch_one(&mut **tx)
        .await?;
    let dag_id: String = run.try_get("dag_id")?;
    let run_id: String = run.try_get("run_id")?;
    let run_json = match airflow_dags::dag_runs::run_in_tx(tx, &dag_id, &run_id).await? {
        Some(run) => serde_json::to_value(&run).unwrap_or(Value::Null),
        None => return Ok(()),
    };
    let context = encoded_context(&run_json, deadline_id, deadline_time);

    let mut data = data.clone();
    let Some(inner) = data.get_mut("__var").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    let path = inner
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let queue = inner.get("queue").cloned().unwrap_or(Value::Null);
    {
        let Some(kwargs) = inner.get_mut("kwargs").and_then(Value::as_object_mut) else {
            return Ok(());
        };
        let kwargs_var = kwargs
            .entry("__var".to_string())
            .or_insert_with(|| json!({}));
        let Some(kwargs_map) = kwargs_var.as_object_mut() else {
            return Ok(());
        };
        kwargs_map.insert("context".to_string(), context.clone());
    }
    let stored_kwargs = inner
        .get("kwargs")
        .and_then(|kwargs| kwargs.get("__var"))
        .map(unwrap_data)
        .unwrap_or_else(|| json!({}));
    let sdk_context = json!({
        "dag_run": run_json,
        "deadline": {"id": deadline_id, "deadline_time": sdk_datetime(deadline_time)},
    });

    if callback_type == "triggerer" {
        let mut callback_kwargs = stored_kwargs.as_object().cloned().unwrap_or_default();
        callback_kwargs.insert("context".to_string(), sdk_context);
        let trigger_kwargs = json!({
            "callback_path": path,
            "callback_kwargs": callback_kwargs,
        });
        let text = trigger_kwargs.to_string();
        let stored = match airflow_config::get("core", "fernet_key")
            .filter(|keys| !keys.trim().is_empty())
        {
            Some(keys) => airflow_fernet::encrypt_new(text.as_bytes(), &keys)
                .map_err(|err| sqlx::Error::Protocol(format!("{err:?}")))?,
            None => text,
        };
        let trigger_id: i32 = sqlx::query_scalar(
            "insert into trigger (classpath, kwargs, queue, created_date) \
             values ('airflow.triggers.callback.CallbackTrigger', $1, $2, now()) \
             returning id",
        )
        .bind(&stored)
        .bind(queue.as_str())
        .fetch_one(&mut **tx)
        .await?;
        sqlx::query(
            "update callback set state = 'queued', data = $2, trigger_id = $3 where id = $1::uuid",
        )
        .bind(callback_id)
        .bind(sqlx::types::Json(&data))
        .bind(trigger_id)
        .execute(&mut **tx)
        .await?;
    } else if callback_type == "executor" {
        inner.insert("deadline_id".to_string(), json!(deadline_id));
        inner.insert("dag_run_id".to_string(), json!(run_pk.to_string()));
        inner.insert("dag_id".to_string(), json!(dag_id));
        sqlx::query("update callback set state = 'pending', data = $2 where id = $1::uuid")
            .bind(callback_id)
            .bind(sqlx::types::Json(&data))
            .execute(&mut **tx)
            .await?;
    } else {
        return Ok(());
    }
    sqlx::query("update deadline set missed = true, last_updated_at = now() where id = $1::uuid")
        .bind(deadline_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Mark every expired deadline missed and queue its callback (`SJR:2099-2119`). One transaction,
/// as in 3.4.1: the row locks keep another scheduler away and an error undoes every write.
pub async fn process(pool: &PgPool) -> Result<usize, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let rows = sqlx::query(
        r#"
        select d.id::text as id, d.deadline_time, d.dagrun_id, c.id::text as callback_id,
               c.type as callback_type, c.data as data
          from deadline d
          join callback c on c.id = d.callback_id
         where d.missed = false and d.deadline_time < now()
         order by d.deadline_time
         limit 100
         for update of d skip locked
        "#,
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut processed = 0;
    for row in &rows {
        let id: String = row.try_get("id")?;
        let deadline_time: DateTime<Utc> = row.try_get("deadline_time")?;
        let run_pk: i32 = row.try_get("dagrun_id")?;
        let callback_id: String = row.try_get("callback_id")?;
        let callback_type: String = row.try_get("callback_type")?;
        let data: Value = row
            .try_get::<sqlx::types::Json<Value>, _>("data")
            .map(|value| value.0)
            .unwrap_or(Value::Null);
        handle_miss(
            &mut tx,
            &id,
            deadline_time,
            run_pk,
            &callback_id,
            &callback_type,
            &data,
        )
        .await?;
        processed += 1;
    }
    tx.commit().await?;
    Ok(processed)
}

/// `[callbacks] callback_execution_timeout`: positive seconds, 0/None disabled (3.4.1 default).
fn callback_execution_timeout() -> Option<Duration> {
    timeout_from_value(airflow_config::get("callbacks", "callback_execution_timeout").as_deref())
}

fn timeout_from_value(value: Option<&str>) -> Option<Duration> {
    value
        .and_then(|value| value.trim().parse::<i64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(|seconds| Duration::from_secs(seconds as u64))
}

const RESPONSE_PREFIX: &str = "\u{1e}";
const NO_ANSWER: &str = "callback child produced no answer";
const CALLBACK_TIMEOUT: &str = "Callback execution timeout exceeded";
const SPAWN_FAILED: &str = "callback child failed to spawn";

type ChildLines = tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>;

fn callback_mode(signature: &Value) -> &'static str {
    if crate::callback::accepts_context(signature) {
        "callback_context"
    } else {
        "callback_no_context"
    }
}

/// Callable-result adaptation chosen by Rust from the child's raw signature metadata.
fn factory_mode(signature: &Value) -> &'static str {
    if !crate::callback::accepts_keyword_args(signature) {
        "result_positional_context"
    } else if crate::callback::accepts_context(signature) {
        "result_keyword_context"
    } else {
        "result_no_args"
    }
}

fn error_output(answer: &Value) -> Option<String> {
    let error = answer.get("error")?;
    let kind = error.get("type")?.as_str()?;
    let message = error.get("message")?.as_str()?;
    Some(crate::callback::callback_failure(kind, message))
}

/// Send one JSON command and read the next marker-framed response; user stdout is ignored.
async fn exchange(
    stdin: &mut tokio::process::ChildStdin,
    lines: &mut ChildLines,
    request: &Value,
) -> Result<Value, String> {
    use tokio::io::AsyncWriteExt;

    let mut payload = request.to_string();
    payload.push('\n');
    if stdin.write_all(payload.as_bytes()).await.is_err() || stdin.flush().await.is_err() {
        return Err(NO_ANSWER.to_string());
    }
    loop {
        match lines.next_line().await {
            Ok(Some(line)) => {
                let Some(body) = line.strip_prefix(RESPONSE_PREFIX) else {
                    continue;
                };
                return serde_json::from_str(body).map_err(|_| NO_ANSWER.to_string());
            }
            _ => return Err(NO_ANSWER.to_string()),
        }
    }
}

async fn drive_protocol(
    stdin: &mut tokio::process::ChildStdin,
    lines: &mut ChildLines,
    request: &Value,
) -> Result<(), String> {
    let module_path = request
        .get("module_path")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let loaded = exchange(stdin, lines, request).await?;
    if let Some(output) = error_output(&loaded) {
        return Err(output);
    }
    if let Some(status) = loaded.get("status").and_then(Value::as_str) {
        return Err(crate::callback::loader_failure(status, &module_path)
            .unwrap_or_else(|| NO_ANSWER.to_string()));
    }
    if loaded.get("ok") != Some(&Value::Bool(true)) {
        return Err(NO_ANSWER.to_string());
    }
    let signature = loaded.get("signature").cloned().unwrap_or(Value::Null);
    let invoked = exchange(
        stdin,
        lines,
        &json!({"op": "call", "mode": callback_mode(&signature)}),
    )
    .await?;
    if let Some(output) = error_output(&invoked) {
        return Err(output);
    }
    match invoked.get("result").and_then(Value::as_str) {
        Some("done") => Ok(()),
        Some("callable") => {
            let result_signature = invoked.get("signature").cloned().unwrap_or(Value::Null);
            let finished = exchange(
                stdin,
                lines,
                &json!({"op": "call", "mode": factory_mode(&result_signature)}),
            )
            .await?;
            if let Some(output) = error_output(&finished) {
                return Err(output);
            }
            match finished.get("result").and_then(Value::as_str) {
                Some("done") => Ok(()),
                _ => Err(NO_ANSWER.to_string()),
            }
        }
        _ => Err(NO_ANSWER.to_string()),
    }
}

async fn drive_child(child: &mut tokio::process::Child, request: &Value) -> Result<(), String> {
    use tokio::io::AsyncBufReadExt;

    let Some(mut stdin) = child.stdin.take() else {
        return Err(NO_ANSWER.to_string());
    };
    let Some(stdout) = child.stdout.take() else {
        return Err(NO_ANSWER.to_string());
    };
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    let outcome = drive_protocol(&mut stdin, &mut lines, request).await;
    drop(stdin);
    drop(lines);
    let _ = child.wait().await;
    outcome
}

/// Run the child protocol under the configured timeout, killing the whole child mid-RPC.
async fn drive_with_timeout(
    child: &mut tokio::process::Child,
    request: &Value,
    timeout: Option<Duration>,
) -> Result<(), String> {
    let Some(timeout) = timeout else {
        return drive_child(child, request).await;
    };
    match tokio::time::timeout(timeout, drive_child(child, request)).await {
        Ok(outcome) => outcome,
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(CALLBACK_TIMEOUT.to_string())
        }
    }
}

/// Run one pending executor callback in a Python child and record its result
/// (`jobs/scheduler_job_runner.py:1356-1420`, `callback_supervisor.py:120-207`).
async fn run_executor_callback(pool: PgPool, callback_id: String, raw: Value, dag_id: String) {
    let row = match crate::callback::decode_row(&raw) {
        Ok(row) => row,
        Err(output) => {
            record_callback_failure(&pool, &callback_id, &output).await;
            return;
        }
    };
    let dags_folder = airflow_config::get("core", "dags_folder").unwrap_or_default();
    let relative: Option<String> =
        sqlx::query_scalar("select relative_fileloc from dag where dag_id = $1")
            .bind(&dag_id)
            .fetch_optional(&pool)
            .await
            .ok()
            .flatten();
    let request = match row.into_request(&dags_folder, &relative.unwrap_or_default()) {
        Ok(request) => request,
        Err(output) => {
            record_callback_failure(&pool, &callback_id, &output).await;
            return;
        }
    };
    let python =
        std::env::var("RUST_SCHEDULER_PYTHON").unwrap_or_else(|_| "python3.13".to_string());
    let child = tokio::process::Command::new(python)
        .args(["-c", EXECUTOR_CALLBACK_CHILD])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true)
        // A Ctrl-C to the terminal's group must not interrupt a callback the stop waits for.
        .process_group(0)
        .spawn();
    let Ok(mut child) = child else {
        record_callback_failure(&pool, &callback_id, SPAWN_FAILED).await;
        return;
    };
    let outcome = drive_with_timeout(&mut child, &request, callback_execution_timeout()).await;
    let (state, output) = match outcome {
        Ok(()) => ("success".to_string(), Value::Null),
        Err(output) => ("failed".to_string(), Value::String(output)),
    };
    let _ = sqlx::query("update callback set state = $2, output = $3 where id = $1::uuid")
        .bind(&callback_id)
        .bind(state)
        .bind(output.as_str())
        .execute(&pool)
        .await;
}

async fn record_callback_failure(pool: &PgPool, callback_id: &str, output: &str) {
    let _ = sqlx::query("update callback set state = 'failed', output = $2 where id = $1::uuid")
        .bind(callback_id)
        .bind(output)
        .execute(pool)
        .await;
}

const EXECUTOR_CALLBACK_CHILD: &str = include_str!("../../../scripts/executor_callback_child.py");

/// The executor callbacks running in this scheduler. Dropping the set kills their children.
pub type RunningCallbacks = std::sync::Mutex<tokio::task::JoinSet<()>>;

/// How many callbacks still run; each holds one `[core] parallelism` slot.
pub fn running(callbacks: &RunningCallbacks) -> i64 {
    let mut tasks = callbacks.lock().unwrap_or_else(PoisonError::into_inner);
    while tasks.try_join_next().is_some() {}
    i64::try_from(tasks.len()).unwrap_or(i64::MAX)
}

/// Queue the pending executor callbacks that fit in `free_slots` (`_enqueue_executor_callbacks`).
pub async fn process_executor_callbacks(
    pool: &PgPool,
    callbacks: &RunningCallbacks,
    free_slots: i64,
) -> Result<usize, sqlx::Error> {
    let rows = sqlx::query(
        "select id::text as id, data as data, coalesce(data->'__var'->>'dag_id', data->>'dag_id') as dag_id \
          from callback where type = 'executor' and state = 'pending' order by priority_weight desc limit $1",
    )
    .bind(free_slots.max(0))
    .fetch_all(pool)
    .await?;
    let mut queued = 0;
    for row in &rows {
        let id: String = row.try_get("id")?;
        let data: Value = row
            .try_get::<sqlx::types::Json<Value>, _>("data")
            .map(|value| value.0)
            .unwrap_or(Value::Null);
        let dag_id: Option<String> = row.try_get("dag_id").ok();
        sqlx::query("update callback set state = 'queued' where id = $1::uuid")
            .bind(&id)
            .execute(pool)
            .await?;
        callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spawn(run_executor_callback(
                pool.clone(),
                id,
                data,
                dag_id.unwrap_or_default(),
            ));
        queued += 1;
    }
    Ok(queued)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::process::Command;

    #[test]
    fn timeout_config_uses_reference_semantics() {
        assert_eq!(timeout_from_value(None), None);
        assert_eq!(timeout_from_value(Some("0")), None);
        assert_eq!(timeout_from_value(Some("-5")), None);
        assert_eq!(timeout_from_value(Some("bad")), None);
        assert_eq!(
            timeout_from_value(Some("300")),
            Some(Duration::from_secs(300))
        );
    }

    #[test]
    fn modes_follow_the_reference_signature_predicates() {
        let context = json!([["context", 1]]);
        let no_params = json!([]);
        let var_keyword = json!([["kwargs", 4]]);
        let var_positional = json!([["args", 2]]);
        assert_eq!(callback_mode(&context), "callback_context");
        assert_eq!(callback_mode(&var_keyword), "callback_context");
        assert_eq!(callback_mode(&no_params), "callback_no_context");
        assert_eq!(factory_mode(&context), "result_keyword_context");
        assert_eq!(factory_mode(&no_params), "result_positional_context");
        assert_eq!(factory_mode(&var_keyword), "result_keyword_context");
        assert_eq!(factory_mode(&var_positional), "result_positional_context");
    }

    #[test]
    fn child_error_records_are_formatted_in_rust() {
        let answer = json!({
            "error": {"type": "ValueError", "message": "boom"},
        });
        assert_eq!(
            error_output(&answer),
            Some("Callback execution failed: ValueError: boom".to_string())
        );
        assert_eq!(
            error_output(&json!({"error": {"type": "ValueError"}})),
            None
        );
    }

    #[tokio::test]
    async fn marker_framed_protocol_ignores_user_stdout() {
        let script = "read _; printf 'user log\\n\\036{\"ok\":true,\"signature\":null}\\n'; read _; printf '\\036{\"result\":\"done\"}\\n'";
        let mut child = Command::new("sh")
            .args(["-c", script])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawns");
        let request = json!({"module_path": "mod", "attribute": "fn"});
        let result = drive_with_timeout(&mut child, &request, Some(Duration::from_secs(5))).await;
        assert_eq!(result, Ok(()));
    }

    #[tokio::test]
    async fn a_hung_child_is_killed_at_the_timeout() {
        let mut child = Command::new("sh")
            .args(["-c", "sleep 30"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawns");
        let request = json!({"module_path": "mod", "attribute": "fn"});
        let started = std::time::Instant::now();
        let result =
            drive_with_timeout(&mut child, &request, Some(Duration::from_millis(200))).await;
        assert_eq!(result, Err(CALLBACK_TIMEOUT.to_string()));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(child.try_wait().expect("waits").is_some());
    }
}
