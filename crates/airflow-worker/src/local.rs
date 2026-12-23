//! Local executor mode of the worker binary: the scheduler starts one long-lived supervisor
//! process and talks to it over a private pipe pair.
//!
//! Inbound lines carry one workload and the external executor id of its attempt; outbound lines
//! report how that attempt ended. The framing is newline-delimited JSON: a workload is already a
//! JSON value (its strings are escaped), so a line is one message and the reader never needs a
//! length prefix.
//!
//! The process ends by itself when the scheduler closes the pipe: EOF on the input, or a broken
//! pipe on the next result. That is what makes a SIGKILL of the scheduler leak no supervisor.

use std::io::{BufRead, BufReader, Read, Write};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::supervisor::{TaskRunError, WorkerRuntime};

/// Whether the worker was started in the scheduler's local executor mode.
pub fn is_local(args: &[String]) -> bool {
    args.iter().any(|arg| arg == "--local-executor")
}

/// `airflow-worker --local-executor [--slots N]`: the scheduler's private supervisor process.
/// Workloads arrive on stdin and results leave on stdout; stderr stays the log.
pub fn run_local(args: &[String]) -> i32 {
    let slots = slots_from_args(args);
    let runtime = match WorkerRuntime::new(slots) {
        Ok(runtime) => Arc::new(runtime),
        Err(err) => {
            eprintln!("airflow-worker: cannot start the local executor: {err}");
            return 1;
        }
    };
    println!("airflow-worker: local executor with {slots} slot(s)");
    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    let result = run(Arc::clone(&runtime), slots, stdin, stdout);
    runtime.shutdown();
    match result {
        Ok(()) => 0,
        // The scheduler closed the pipe: this process was told to end.
        Err(err) if err.kind() == std::io::ErrorKind::BrokenPipe => 0,
        Err(err) => {
            eprintln!("airflow-worker: local executor: {err}");
            1
        }
    }
}

/// `--slots N` (or `--slots=N`), else `[core] parallelism`, else 32.
fn slots_from_args(args: &[String]) -> usize {
    let mut slots = None;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--slots" => {
                slots = args.get(index + 1).and_then(|value| value.parse().ok());
                index += 1;
            }
            arg => {
                if let Some(value) = arg.strip_prefix("--slots=") {
                    slots = value.parse().ok();
                }
            }
        }
        index += 1;
    }
    slots
        .filter(|slots| *slots > 0)
        .or_else(|| {
            airflow_config::get("core", "parallelism")
                .and_then(|value| value.trim().parse().ok())
                .filter(|slots| *slots > 0)
        })
        .unwrap_or(32)
}

/// One workload to run, with the external executor id stored on its task instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Inbound {
    pub external_id: String,
    pub workload: Value,
}

/// How one attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// The task ran and the supervisor's terminal state update succeeded.
    Ended,
    /// The task ended badly: the scheduler repairs the attempt through its guarded failure.
    Failed,
    /// The attempt is already owned elsewhere: no state is stored.
    Ignored,
    /// The workload never reached the server: the scheduler may queue it again.
    Rejected,
}

/// One result line, matched to the attempt by its external executor id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outbound {
    pub external_id: String,
    pub outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl Outbound {
    fn from_run(external_id: &str, result: Result<i32, TaskRunError>) -> Self {
        let mut out = Self {
            external_id: external_id.to_string(),
            outcome: Outcome::Ended,
            exit_code: None,
            message: None,
        };
        match result {
            Ok(code) => out.exit_code = Some(code),
            Err(TaskRunError::Ignore(message)) => {
                out.outcome = Outcome::Ignored;
                out.message = Some(message);
            }
            Err(TaskRunError::Ack(message)) => {
                out.outcome = Outcome::Failed;
                out.message = Some(message);
            }
            Err(TaskRunError::Requeue(message)) => {
                out.outcome = Outcome::Rejected;
                out.message = Some(message);
            }
        }
        out
    }
}

impl Inbound {
    /// Decode one protocol line.
    pub fn parse(line: &str) -> Result<Self, String> {
        serde_json::from_str(line).map_err(|err| format!("undecodable supervisor frame: {err}"))
    }

    /// Encode one protocol line (without its newline).
    pub fn line(&self) -> String {
        serde_json::to_string(self).expect("a JSON value serializes")
    }
}

impl Outbound {
    pub fn parse(line: &str) -> Result<Self, String> {
        serde_json::from_str(line).map_err(|err| format!("undecodable result frame: {err}"))
    }

    pub fn line(&self) -> String {
        serde_json::to_string(self).expect("a JSON value serializes")
    }
}

/// Run `slots` attempts at a time until the input ends or the result pipe breaks.
///
/// Every slot owns one line at a time, so at most `slots` workloads are in memory. A panic in the
/// task supervisor is caught and reported as a failure: it must never take this process (and the
/// scheduler's executor) down.
pub fn run<R: Read + Send + 'static, W: Write + Send + 'static>(
    runtime: Arc<WorkerRuntime>,
    slots: usize,
    input: R,
    output: W,
) -> std::io::Result<()> {
    let input = Arc::new(Mutex::new(BufReader::new(input)));
    let output = Arc::new(Mutex::new(output));
    let slots = slots.max(1);
    let mut threads = Vec::with_capacity(slots);
    for _ in 0..slots {
        let input = Arc::clone(&input);
        let output = Arc::clone(&output);
        let runtime = Arc::clone(&runtime);
        threads.push(std::thread::spawn(move || slot(&runtime, &input, &output)));
    }
    let mut broken = None;
    for thread in threads {
        match thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => broken = Some(err),
            Err(_) => broken = Some(std::io::Error::other("a supervisor slot panicked")),
        }
    }
    match broken {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn slot(
    runtime: &WorkerRuntime,
    input: &Mutex<BufReader<impl Read>>,
    output: &Mutex<impl Write>,
) -> std::io::Result<()> {
    loop {
        let mut line = String::new();
        let read = {
            let mut input = input.lock().expect("input");
            input.read_line(&mut line)
        };
        match read {
            Ok(0) => return Ok(()),
            Ok(_) => {}
            Err(err) => return Err(err),
        }
        if line.trim().is_empty() {
            continue;
        }
        let inbound = match Inbound::parse(&line) {
            Ok(inbound) => inbound,
            Err(err) => {
                eprintln!("airflow-worker: {err}");
                continue;
            }
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.run_task(&inbound.workload, &mut |_| {})
        }));
        let outbound = match result {
            Ok(result) => Outbound::from_run(&inbound.external_id, result),
            Err(_) => Outbound {
                external_id: inbound.external_id.clone(),
                outcome: Outcome::Failed,
                exit_code: None,
                message: Some("the task supervisor panicked".to_string()),
            },
        };
        let mut line = outbound.line();
        line.push('\n');
        let mut output = output.lock().expect("output");
        output.write_all(line.as_bytes())?;
        output.flush()?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_round_trip_one_line_each() {
        let inbound = Inbound {
            external_id: "ext-1".to_string(),
            workload: serde_json::json!({"ti": {"dag_id": "d", "task_id": "t"}, "token": "a\nb"}),
        };
        let line = inbound.line();
        assert!(!line.contains('\n'));
        assert_eq!(Inbound::parse(&line).unwrap(), inbound);

        let outbound = Outbound {
            external_id: "ext-1".to_string(),
            outcome: Outcome::Rejected,
            exit_code: None,
            message: Some("bridge error".to_string()),
        };
        let line = outbound.line();
        assert_eq!(Outbound::parse(&line).unwrap(), outbound);
    }

    #[test]
    fn a_run_error_maps_to_the_outcome_the_scheduler_acts_on() {
        let ok = Outbound::from_run("e", Ok(0));
        assert_eq!(ok.outcome, Outcome::Ended);
        assert_eq!(ok.exit_code, Some(0));
        let ignored = Outbound::from_run("e", Err(TaskRunError::Ignore("owned".into())));
        assert_eq!(ignored.outcome, Outcome::Ignored);
        let failed = Outbound::from_run("e", Err(TaskRunError::Ack("bad".into())));
        assert_eq!(failed.outcome, Outcome::Failed);
        assert_eq!(failed.message.as_deref(), Some("bad"));
        let rejected = Outbound::from_run("e", Err(TaskRunError::Requeue("restore".into())));
        assert_eq!(rejected.outcome, Outcome::Rejected);
    }

    /// A bad line is skipped, the good lines behind it still parse, and EOF ends the reader.
    #[test]
    fn the_loop_skips_bad_lines_and_stops_at_eof() {
        let input = "not json\n{\"external_id\":\"e\",\"workload\":{}}\n";
        let mut reader = BufReader::new(input.as_bytes());
        let mut seen = Vec::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap() == 0 {
                break;
            }
            if let Ok(inbound) = Inbound::parse(&line) {
                seen.push(inbound.external_id);
            }
        }
        assert_eq!(seen, ["e"]);
    }
}
