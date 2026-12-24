//! Trigger runner protocol: event records, task-end classification and `CallbackTrigger` input.
//!
//! The runner emits raw event payloads (already in the SDK serde envelope) with the yielded
//! class MRO and, for a task-end event, its state. Classification and state mapping live here.

use serde_json::Value;

pub const CALLBACK_TRIGGER_CLASSPATH: &str = "airflow.triggers.callback.CallbackTrigger";
const BASE_TASK_END_EVENT: &str = "airflow.triggers.base.BaseTaskEndEvent";

#[derive(Debug, Clone, PartialEq)]
pub enum EventPayload {
    Payload(Value),
    TaskEnd {
        state: String,
        xcoms: Value,
        /// The XComs could not be encoded to JSON: end the task, drop them, log this.
        xcoms_error: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallbackError {
    pub mro: Vec<String>,
    pub message: String,
    pub traceback: String,
}

/// One record written by `scripts/triggerer_runner.py`.
#[derive(Debug, Clone, PartialEq)]
pub enum RunnerFrame {
    Heartbeat,
    Event {
        id: i32,
        payload: EventPayload,
        /// The same payload in the pre-serde `BaseSerialization` form, for a stored
        /// `next_kwargs` that still uses it; `legacy_error` says it could not be encoded.
        legacy: Option<Value>,
        legacy_error: Option<String>,
    },
    Callback {
        id: i32,
        result: Result<Value, CallbackError>,
    },
    Failed {
        id: i32,
        traceback: Option<String>,
    },
    Finished {
        id: i32,
    },
    /// An SDK call made by a trigger (`airflow.sdk` through `SUPERVISOR_COMMS`): the parent answers
    /// it from the metadata database and the runner resolves the waiting sync or async call.
    Request {
        id: u64,
        /// None when the call runs outside a trigger (an executor thread, or before one starts).
        trigger_id: Option<i32>,
        body: Value,
    },
    /// The runner could not encode the event payload: the parent fails the task through
    /// `__fail__` with `reason` and `error`.
    EventError {
        id: i32,
        reason: String,
        error: String,
    },
}

fn qualnames(value: &Value) -> Option<Vec<String>> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_string))
        .collect()
}

impl CallbackError {
    fn from_value(value: &Value) -> Option<Self> {
        Some(Self {
            mro: qualnames(value.get("mro")?)?,
            message: value.get("message")?.as_str()?.to_string(),
            traceback: value.get("traceback")?.as_str()?.to_string(),
        })
    }

    fn has_class(&self, name: &str) -> bool {
        self.mro.iter().any(|item| item == name)
    }
}

/// Parse one record line written by `scripts/triggerer_runner.py`.
pub fn parse_runner_frame(line: &str) -> Option<RunnerFrame> {
    let value: Value = serde_json::from_str(line).ok()?;
    let id = || {
        value
            .get("id")
            .and_then(Value::as_i64)
            .and_then(|id| i32::try_from(id).ok())
    };
    match value.get("type")?.as_str()? {
        "heartbeat" => Some(RunnerFrame::Heartbeat),
        "event" => {
            let mro = qualnames(value.get("mro")?)?;
            let payload = if mro.iter().any(|name| name == BASE_TASK_END_EVENT) {
                EventPayload::TaskEnd {
                    state: value
                        .get("state")
                        .and_then(Value::as_str)
                        .unwrap_or("failed")
                        .to_string(),
                    xcoms: value.get("xcoms").cloned().unwrap_or(Value::Null),
                    xcoms_error: value
                        .get("xcoms_error")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                }
            } else {
                EventPayload::Payload(value.get("payload").cloned().unwrap_or(Value::Null))
            };
            Some(RunnerFrame::Event {
                id: id()?,
                payload,
                legacy: value.get("legacy_payload").cloned(),
                legacy_error: value
                    .get("legacy_error")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
        }
        "callback" => {
            let result = if value.get("ok").and_then(Value::as_bool)? {
                Ok(value.get("result").cloned().unwrap_or(Value::Null))
            } else {
                Err(CallbackError::from_value(value.get("error")?)?)
            };
            Some(RunnerFrame::Callback { id: id()?, result })
        }
        "failed" => Some(RunnerFrame::Failed {
            id: id()?,
            traceback: value
                .get("traceback")
                .and_then(Value::as_str)
                .map(str::to_string),
        }),
        "finished" => Some(RunnerFrame::Finished { id: id()? }),
        "request" => Some(RunnerFrame::Request {
            id: value.get("id").and_then(Value::as_u64)?,
            trigger_id: value
                .get("trigger_id")
                .and_then(Value::as_i64)
                .and_then(|id| i32::try_from(id).ok()),
            body: value.get("body").cloned().unwrap_or(Value::Null),
        }),
        "event_error" => Some(RunnerFrame::EventError {
            id: id()?,
            reason: value
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("Could not resume the task")
                .to_string(),
            error: value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("unknown error")
                .to_string(),
        }),
        _ => None,
    }
}

/// `handle_event_submit` for a `BaseTaskEndEvent` (`models/trigger.py:711-770`): a valid
/// `TaskInstanceState` value ends the deferred tasks directly; anything else falls back to failed.
pub fn task_end_state(raw: &str) -> &str {
    match raw {
        "removed" | "scheduled" | "queued" | "running" | "success" | "restarting" | "failed"
        | "up_for_retry" | "up_for_reschedule" | "upstream_failed" | "skipped" | "deferred"
        | "awaiting_input" => raw,
        _ => "failed",
    }
}

/// `CallbackTrigger._validate_callback` / `CallbackTrigger.run` exception classification
/// (`triggers/callback.py:37-111`).
pub fn callback_failure_message(error: &CallbackError) -> &'static str {
    if error.has_class("builtins.ImportError") {
        "Failed to import the callable on the triggerer"
    } else if error.has_class("airflow.triggers.callback.InvalidCallbackPathError") {
        "The callback path does not resolve to a valid callback"
    } else if error.has_class("builtins.TypeError") && error.message.contains("await") {
        "Failed to run the callable because it's not awaitable"
    } else {
        "An error occurred during execution of the callable"
    }
}

/// The failed callback payload body: `f"{message}: {traceback.format_exception(e)}"`.
pub fn callback_failure_body(error: &CallbackError) -> String {
    format!("{}: {}", callback_failure_message(error), error.traceback)
}

/// Build the runner command for a stored `CallbackTrigger` row (the Rust side of the wrapper
/// constructor in `triggers/callback.py:62-73`). The id is the trigger row's: the runner keys
/// its task, its log context and its frames by it.
pub fn callback_command(id: i32, kwargs: &Value) -> Result<Value, String> {
    let map = kwargs
        .as_object()
        .ok_or_else(|| "CallbackTrigger kwargs must be a JSON object".to_string())?;
    let callback_path = map
        .get("callback_path")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            "CallbackTrigger() missing required argument: 'callback_path'".to_string()
        })?;
    let callback_kwargs = match map.get("callback_kwargs") {
        None | Some(Value::Null) => Value::Object(serde_json::Map::new()),
        Some(Value::Object(kwargs)) => Value::Object(kwargs.clone()),
        Some(_) => {
            return Err("CallbackTrigger() argument 'callback_kwargs' must be a dict".to_string());
        }
    };
    if let Some(unknown) = map
        .keys()
        .find(|key| !matches!(key.as_str(), "callback_path" | "callback_kwargs" | "queue"))
    {
        return Err(format!(
            "CallbackTrigger() got an unexpected keyword argument '{unknown}'"
        ));
    }
    Ok(serde_json::json!({
        "type": "create",
        "mode": "callback",
        "id": id,
        "callback_path": callback_path,
        "kwargs": callback_kwargs,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(id: i32, mro: &[&str], payload: Value, state: Option<&str>) -> String {
        let mut record = json!({"type": "event", "id": id, "mro": mro, "payload": payload});
        if let Some(state) = state {
            record["state"] = json!(state);
        }
        record.to_string()
    }

    #[test]
    fn trigger_event_payload_passes_through_unchanged() {
        let payload = json!({"moment": {
            "__classname__": "pendulum.datetime.DateTime",
            "__version__": 2,
            "__data__": {"timestamp": 1767225600.0, "tz": null}
        }});
        let line = event(
            7,
            &[
                "airflow.triggers.base.TriggerEvent",
                "pydantic.main.BaseModel",
                "object",
            ],
            payload.clone(),
            None,
        );
        assert_eq!(
            parse_runner_frame(&line),
            Some(RunnerFrame::Event {
                id: 7,
                payload: EventPayload::Payload(payload),
                legacy: None,
                legacy_error: None,
            })
        );
    }

    #[test]
    fn task_end_subclasses_are_classified_by_mro_and_state() {
        for (classes, state) in [
            (
                vec![
                    "airflow.triggers.base.TaskSuccessEvent",
                    "airflow.triggers.base.BaseTaskEndEvent",
                    "airflow.triggers.base.TriggerEvent",
                ],
                "success",
            ),
            (
                vec![
                    "my_plugin.triggers.CustomEndEvent",
                    "airflow.triggers.base.TaskSkippedEvent",
                    "airflow.triggers.base.BaseTaskEndEvent",
                ],
                "skipped",
            ),
        ] {
            let line = event(1, &classes, json!(state), Some(state));
            assert_eq!(
                parse_runner_frame(&line),
                Some(RunnerFrame::Event {
                    id: 1,
                    payload: EventPayload::TaskEnd {
                        state: state.to_string(),
                        xcoms: Value::Null,
                        xcoms_error: None,
                    },
                    legacy: None,
                    legacy_error: None,
                })
            );
        }
        // A plain TriggerEvent whose payload mentions the state key is still a regular event.
        let line = event(
            1,
            &["airflow.triggers.base.TriggerEvent", "object"],
            json!({"task_instance_state": "success"}),
            Some("success"),
        );
        assert_eq!(
            parse_runner_frame(&line),
            Some(RunnerFrame::Event {
                id: 1,
                payload: EventPayload::Payload(json!({"task_instance_state": "success"})),
                legacy: None,
                legacy_error: None,
            })
        );
    }

    #[test]
    fn task_end_events_carry_their_xcoms() {
        let line = json!({
            "type": "event",
            "id": 3,
            "mro": [
                "airflow.triggers.base.TaskSuccessEvent",
                "airflow.triggers.base.BaseTaskEndEvent",
            ],
            "payload": "success",
            "state": "success",
            "xcoms": {"return_value": {"n": 1}},
        })
        .to_string();
        assert_eq!(
            parse_runner_frame(&line),
            Some(RunnerFrame::Event {
                id: 3,
                payload: EventPayload::TaskEnd {
                    state: "success".to_string(),
                    xcoms: json!({"return_value": {"n": 1}}),
                    xcoms_error: None,
                },
                legacy: None,
                legacy_error: None,
            })
        );
    }

    #[test]
    fn unencodable_xcoms_keep_the_task_end_and_carry_the_error() {
        let line = json!({
            "type": "event",
            "id": 3,
            "mro": [
                "airflow.triggers.base.TaskSuccessEvent",
                "airflow.triggers.base.BaseTaskEndEvent",
            ],
            "payload": "success",
            "state": "success",
            "xcoms_error": "TypeError: Object of type set is not JSON serializable",
        })
        .to_string();
        assert_eq!(
            parse_runner_frame(&line),
            Some(RunnerFrame::Event {
                id: 3,
                payload: EventPayload::TaskEnd {
                    state: "success".to_string(),
                    xcoms: Value::Null,
                    xcoms_error: Some(
                        "TypeError: Object of type set is not JSON serializable".to_string()
                    ),
                },
                legacy: None,
                legacy_error: None,
            })
        );
    }

    #[test]
    fn event_encoding_errors_become_an_event_error_frame() {
        let line = json!({
            "type": "event_error",
            "id": 5,
            "reason": "Could not resume the task: the event payload could not be serialized",
            "error": "TypeError: boom",
        })
        .to_string();
        assert_eq!(
            parse_runner_frame(&line),
            Some(RunnerFrame::EventError {
                id: 5,
                reason: "Could not resume the task: the event payload could not be serialized"
                    .to_string(),
                error: "TypeError: boom".to_string(),
            })
        );
    }

    #[test]
    fn task_end_state_mapping_accepts_enum_states_and_falls_back_to_failed() {
        assert_eq!(task_end_state("success"), "success");
        assert_eq!(task_end_state("failed"), "failed");
        assert_eq!(task_end_state("skipped"), "skipped");
        assert_eq!(task_end_state("upstream_failed"), "upstream_failed");
        assert_eq!(task_end_state("up_for_retry"), "up_for_retry");
        assert_eq!(task_end_state("not-a-state"), "failed");
    }

    #[test]
    fn runner_lifecycle_frames_are_parsed() {
        assert_eq!(
            parse_runner_frame(r#"{"type":"heartbeat"}"#),
            Some(RunnerFrame::Heartbeat)
        );
        assert_eq!(
            parse_runner_frame(r#"{"type":"finished","id":3}"#),
            Some(RunnerFrame::Finished { id: 3 })
        );
        assert_eq!(
            parse_runner_frame(r#"{"type":"failed","id":4,"traceback":"boom"}"#),
            Some(RunnerFrame::Failed {
                id: 4,
                traceback: Some("boom".to_string())
            })
        );
        assert_eq!(
            parse_runner_frame(r#"{"type":"failed","id":4}"#),
            Some(RunnerFrame::Failed {
                id: 4,
                traceback: None
            })
        );
        assert_eq!(parse_runner_frame(r#"{"type":"unknown","id":4}"#), None);
        assert_eq!(parse_runner_frame("not json"), None);
    }

    #[test]
    fn sdk_requests_carry_their_id_trigger_and_body() {
        let line = json!({
            "type": "request",
            "id": 9,
            "trigger_id": 4,
            "body": {"type": "GetVariable", "key": "k"},
        })
        .to_string();
        assert_eq!(
            parse_runner_frame(&line),
            Some(RunnerFrame::Request {
                id: 9,
                trigger_id: Some(4),
                body: json!({"type": "GetVariable", "key": "k"}),
            })
        );
        // A request without an id cannot be answered: drop it instead of guessing.
        assert_eq!(
            parse_runner_frame(r#"{"type":"request","trigger_id":4,"body":{}}"#),
            None
        );
        // Without a trigger id it is still answered (no TI scoping), and a malformed body too.
        assert_eq!(
            parse_runner_frame(r#"{"type":"request","id":10,"body":{"type":"GetVariable"}}"#),
            Some(RunnerFrame::Request {
                id: 10,
                trigger_id: None,
                body: json!({"type": "GetVariable"}),
            })
        );
    }

    #[test]
    fn callback_result_and_error_frames_are_parsed() {
        let ok = json!({"type": "callback", "id": 2, "ok": true, "result": {"return_value": 1}})
            .to_string();
        assert_eq!(
            parse_runner_frame(&ok),
            Some(RunnerFrame::Callback {
                id: 2,
                result: Ok(json!({"return_value": 1}))
            })
        );
        let error = json!({"type": "callback", "id": 2, "ok": false, "error": {
            "mro": ["builtins.ValueError", "builtins.Exception", "builtins.BaseException", "builtins.object"],
            "message": "boom",
            "traceback": "['Traceback (most recent call last):\\n', 'ValueError: boom\\n']",
        }})
        .to_string();
        match parse_runner_frame(&error) {
            Some(RunnerFrame::Callback {
                id,
                result: Err(error),
            }) => {
                assert_eq!(id, 2);
                assert_eq!(error.message, "boom");
                assert_eq!(
                    callback_failure_body(&error),
                    "An error occurred during execution of the callable: ['Traceback (most recent call last):\\n', 'ValueError: boom\\n']"
                );
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn callback_failure_messages_match_reference_classification() {
        let make = |mro: &[&str], message: &str| CallbackError {
            mro: mro.iter().map(|item| item.to_string()).collect(),
            message: message.to_string(),
            traceback: "tb".to_string(),
        };
        assert_eq!(
            callback_failure_message(&make(
                &["builtins.ModuleNotFoundError", "builtins.ImportError"],
                "no module"
            )),
            "Failed to import the callable on the triggerer"
        );
        assert_eq!(
            callback_failure_message(&make(
                &[
                    "airflow.triggers.callback.InvalidCallbackPathError",
                    "builtins.TypeError",
                ],
                "awaitable callable; refusing to run it on the triggerer."
            )),
            "The callback path does not resolve to a valid callback"
        );
        assert_eq!(
            callback_failure_message(&make(&["builtins.TypeError"], "object is not awaitable")),
            "Failed to run the callable because it's not awaitable"
        );
        assert_eq!(
            callback_failure_message(&make(&["builtins.ValueError"], "boom")),
            "An error occurred during execution of the callable"
        );
    }

    #[test]
    fn callback_command_extracts_path_and_kwargs_and_rejects_bad_shapes() {
        let kwargs = json!({
            "callback_path": "scripts.deadline_callback_probe.notify",
            "callback_kwargs": {"context": {"deadline": {"id": "d"}}}
        });
        assert_eq!(
            callback_command(7, &kwargs).unwrap(),
            json!({
                "type": "create",
                "mode": "callback",
                "id": 7,
                "callback_path": "scripts.deadline_callback_probe.notify",
                "kwargs": {"context": {"deadline": {"id": "d"}}}
            })
        );
        assert_eq!(
            callback_command(7, &json!({"callback_path": "x.y"})).unwrap()["kwargs"],
            json!({})
        );
        assert!(callback_command(7, &json!({"callback_kwargs": {}})).is_err());
        assert!(
            callback_command(7, &json!({"callback_path": "x.y", "callback_kwargs": 1})).is_err()
        );
        assert!(callback_command(7, &json!({"callback_path": "x.y", "other": 1})).is_err());
        assert!(callback_command(7, &json!({"callback_path": "x.y", "queue": null})).is_ok());
    }

    /// The real frame through the real runner: the JSON shape alone did not see a missing id.
    #[tokio::test]
    #[ignore = "runs the runner script: needs the Airflow SDK in .venv"]
    async fn a_callback_create_command_runs_in_the_real_runner() {
        use std::process::Stdio;
        use std::time::Duration;
        use tokio::io::AsyncWriteExt;

        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let command = callback_command(
            7,
            &json!({"callback_path": "asyncio.sleep", "callback_kwargs": {"delay": 0}}),
        )
        .expect("command");
        let mut child = tokio::process::Command::new(root.join(".venv/bin/python"))
            .arg(root.join("scripts/triggerer_runner.py"))
            .current_dir(&root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn the runner");
        let mut stdin = child.stdin.take().expect("stdin");
        let start = json!({"type": "start", "job_id": 1, "on_kill_timeout": 30});
        stdin
            .write_all(format!("{start}\n{command}\n").as_bytes())
            .await
            .expect("write commands");
        // Let the callback task run before the end of stdin shuts the runner down.
        tokio::time::sleep(Duration::from_secs(2)).await;
        drop(stdin);
        let output = tokio::time::timeout(Duration::from_secs(60), child.wait_with_output())
            .await
            .expect("the runner ends")
            .expect("wait");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "runner failed: {stderr}");
        assert!(
            stdout.contains(r#""type":"callback""#) && stdout.contains(r#""id":7"#),
            "the callback did not run: stdout {stdout} stderr {stderr}"
        );
        assert!(!stderr.contains("KeyError"), "{stderr}");
    }
}
