//! Task log file creation and the supervisor log pipeline for Airflow 3.4.1 parity.
//!
//! The task-runner child writes structured JSON lines on its log socket and plain text on
//! stdout/stderr. The Rust supervisor renders those into the same JSON log file layout as the
//! Python `ActivitySubprocess` (structured channel re-rendered, stdout/stderr wrapped as
//! `task.stdout`/`task.stderr` events) and masks every line with the shared secret masker.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use chrono::{SecondsFormat, Utc};
use serde_json::{Map, Value};

use crate::mask::Masker;

pub fn iso_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true)
}

pub fn level_name(name: &str) -> Option<&'static str> {
    match name.trim().to_ascii_lowercase().as_str() {
        "debug" => Some("debug"),
        "info" => Some("info"),
        "warn" | "warning" => Some("warning"),
        "error" | "exception" => Some("error"),
        "critical" | "fatal" => Some("critical"),
        "notset" => Some("notset"),
        _ => None,
    }
}

pub struct TaskLog {
    file: Mutex<Option<File>>,
    ti_id: String,
    masker: Arc<Mutex<Masker>>,
}

impl TaskLog {
    pub fn open(
        ti_id: String,
        log_path: Option<&str>,
        masker: Arc<Mutex<Masker>>,
    ) -> Result<Self, std::io::Error> {
        let file = match log_path.filter(|path| !path.is_empty()) {
            Some(relative) => Some(open_log_file(relative)?),
            None => None,
        };
        Ok(Self {
            file: Mutex::new(file),
            ti_id,
            masker,
        })
    }

    pub fn write_line(&self, line: &str) {
        let mut guard = self.file.lock().expect("task log lock");
        let Some(file) = guard.as_mut() else {
            eprintln!("{line}");
            return;
        };
        if let Err(err) = file
            .write_all(line.as_bytes())
            .and_then(|()| file.write_all(b"\n"))
        {
            eprintln!("airflow-worker: cannot write task log: {err}");
        }
    }

    fn emit(&self, value: Value) {
        let masked = self.masker.lock().expect("masker lock").redact(&value);
        match serde_json::to_string(&masked) {
            Ok(line) => self.write_line(&line),
            Err(err) => eprintln!("airflow-worker: cannot encode task log line: {err}"),
        }
    }

    fn render(
        &self,
        timestamp: String,
        level: &str,
        event: &str,
        fields: Map<String, Value>,
    ) -> Value {
        let mut out = Map::new();
        out.insert("timestamp".to_string(), Value::String(timestamp));
        out.insert("level".to_string(), Value::String(level.to_string()));
        out.insert("event".to_string(), Value::String(event.to_string()));
        for (key, value) in fields {
            out.insert(key, value);
        }
        Value::Object(out)
    }

    pub fn write_structured_line(&self, line: &str) {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(trimmed) else {
            eprintln!("airflow-worker: malformed json log line");
            return;
        };
        let timestamp = match map.shift_remove("timestamp") {
            Some(Value::String(stamp)) if chrono::DateTime::parse_from_rfc3339(&stamp).is_ok() => {
                stamp
            }
            Some(other) => {
                map.insert("invalid_timestamp".to_string(), other);
                iso_now()
            }
            None => iso_now(),
        };
        let level = map
            .remove("level")
            .and_then(|value| value.as_str().and_then(level_name).map(str::to_string));
        let Some(level) = level else {
            return;
        };
        let event = match map.shift_remove("event") {
            Some(Value::String(text)) => text,
            Some(other) => other.to_string(),
            None => String::new(),
        };
        if let Some(exception) = map.shift_remove("exception") {
            map.insert("error_detail".to_string(), exception);
        }
        let mut ordered = Map::new();
        let ti_id = map
            .remove("ti_id")
            .unwrap_or_else(|| Value::String(self.ti_id.clone()));
        ordered.insert("ti_id".to_string(), ti_id);
        for (key, value) in map {
            ordered.insert(key, value);
        }
        if !ordered.contains_key("logger") {
            ordered.insert("logger".to_string(), Value::String("task".to_string()));
        }
        self.emit(self.render(timestamp, &level, &event, ordered));
    }

    pub fn write_stream_line(&self, logger: &str, level: &str, line: &str) {
        let mut fields = Map::new();
        fields.insert("ti_id".to_string(), Value::String(self.ti_id.clone()));
        fields.insert("logger".to_string(), Value::String(logger.to_string()));
        self.emit(self.render(iso_now(), level, line.trim_end(), fields));
    }

    pub fn supervisor_event(&self, level: &str, event: &str, fields: &[(&str, Value)]) {
        let mut map = Map::new();
        map.insert("ti_id".to_string(), Value::String(self.ti_id.clone()));
        for (key, value) in fields {
            map.insert((*key).to_string(), value.clone());
        }
        if !map.contains_key("logger") {
            map.insert("logger".to_string(), Value::String("task".to_string()));
        }
        self.emit(self.render(iso_now(), level, event, map));
    }
}

fn open_log_file(relative: &str) -> Result<File, std::io::Error> {
    let container_mode = std::env::var("RUST_WORKER_PYTHON").is_err();
    let base = if container_mode {
        // The container zygote fallback mounts `${AIRFLOW_PROJ_DIR}/logs` at
        // `/opt/airflow/logs`; write the same host folder the UI reads.
        std::env::var("AIRFLOW__LOGGING__BASE_LOG_FOLDER")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| {
                format!(
                    "{}/logs",
                    std::env::var("AIRFLOW_PROJ_DIR").unwrap_or_else(|_| ".".to_string())
                )
            })
    } else {
        airflow_config::get("logging", "base_log_folder")
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "/opt/airflow/logs".to_string())
    };
    let folder_mode =
        mode_from_config("logging", "file_task_handler_new_folder_permissions", 0o775);
    let file_mode = mode_from_config("logging", "file_task_handler_new_file_permissions", 0o664);
    let full = PathBuf::from(base).join(relative);
    if let Some(parent) = full.parent()
        && !parent.exists()
    {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(folder_mode);
        if let Err(err) = builder.create(parent) {
            eprintln!(
                "airflow-worker: could not create log folder {}: {err}",
                parent.display()
            );
        }
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .mode(file_mode)
        .open(&full)
}

fn mode_from_config(section: &str, key: &str, fallback: u32) -> u32 {
    airflow_config::get(section, key)
        .and_then(|value| {
            let value = value.trim();
            let octal = value.strip_prefix("0o").unwrap_or(value);
            u32::from_str_radix(octal, 8).ok()
        })
        .unwrap_or(fallback)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    fn test_log(name: &str) -> (TaskLog, PathBuf) {
        let path = std::env::temp_dir().join(format!(
            "airflow-worker-log-{name}-{}.log",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let masker = Arc::new(Mutex::new(Masker::default()));
        masker
            .lock()
            .expect("lock")
            .add_mask(&json!("top-secret-value"), None);
        let log = TaskLog {
            file: Mutex::new(Some(
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .expect("open"),
            )),
            ti_id: "ti-1".to_string(),
            masker,
        };
        (log, path)
    }

    #[test]
    fn structured_stdout_and_exit_events_match_the_reference_layout() {
        let (log, path) = test_log("layout");
        log.write_structured_line(
            r#"{"timestamp":"2026-01-01T00:00:00.123456Z","level":"info","event":"hello","ti_id":"ti-1","logger":"task_runner.py","filename":"x.py","lineno":1}"#,
        );
        log.write_stream_line("task.stdout", "info", "plain output");
        log.write_stream_line("task.stderr", "error", "bad top-secret-value");
        log.supervisor_event(
            "warning",
            "Process exited abnormally",
            &[("exit_code", json!(1))],
        );
        let content = std::fs::read_to_string(&path).expect("read");
        let lines: Vec<Value> = content
            .lines()
            .map(|line| serde_json::from_str(line).expect("json"))
            .collect();
        assert_eq!(lines.len(), 4);
        for line in &lines {
            let keys: Vec<&str> = line
                .as_object()
                .expect("object")
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(&keys[..3], &["timestamp", "level", "event"]);
        }
        assert_eq!(lines[0]["logger"], "task_runner.py");
        assert_eq!(lines[0]["ti_id"], "ti-1");
        assert_eq!(lines[1]["logger"], "task.stdout");
        assert_eq!(lines[1]["event"], "plain output");
        assert_eq!(lines[2]["level"], "error");
        assert_eq!(lines[2]["event"], "bad ***");
        assert!(!content.contains("top-secret-value"));
        let _ = std::fs::remove_file(path);
    }
}
