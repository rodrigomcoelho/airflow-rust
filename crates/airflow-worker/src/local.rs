//! Local executor mode of the worker binary: the scheduler starts one long-lived supervisor
//! process and talks to it over a private pipe pair.
//!
//! Inbound lines carry one workload and the external executor id of its attempt; outbound lines
//! report how that attempt ended. The framing is newline-delimited JSON: a workload is already a
//! JSON value (its strings are escaped), so a line is one message and the reader needs no length
//! prefix.
//!
//! The protocol owns private descriptors: at start fd 0/1 are duplicated away and stdin/stdout
//! are pointed at /dev/null and stderr, so a log line, the Python child or user code can neither
//! break nor forge a message.
//!
//! The process ends by itself when the scheduler closes the pipe: EOF on the input, or a broken
//! pipe on the next result. Running tasks are allowed to finish first, like `LocalExecutor.end`
//! (`local_executor.py:281-318`); no task is started from a line buffered after that EOF.

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::supervisor::{TaskRunError, WorkerRuntime};

/// Whether the worker was started in the scheduler's local executor mode.
pub fn is_local(args: &[String]) -> bool {
    args.iter().any(|arg| arg == "--local-executor")
}

/// `airflow-worker --local-executor [--slots N]`: the scheduler's private supervisor process.
/// Workloads arrive on the protocol pipe, results leave on it; stderr stays the log.
pub fn run_local(args: &[String]) -> i32 {
    let slots = slots_from_args(args);
    let (input, output) = match crate::sys::private_protocol_pipes() {
        Ok((input, output)) => (input, output),
        Err(err) => {
            eprintln!("airflow-worker: cannot separate the protocol pipes: {err}");
            return 1;
        }
    };
    let runtime = match WorkerRuntime::new(slots) {
        Ok(runtime) => Arc::new(runtime),
        Err(err) => {
            eprintln!("airflow-worker: cannot start the local executor: {err}");
            return 1;
        }
    };
    let _ = crate::sys::set_parent_death_signal();
    if let Err(err) = crate::sys::install_local_sigint() {
        eprintln!("airflow-worker: cannot install the local executor signal handlers: {err}");
    }
    eprintln!("airflow-worker: local executor with {slots} slot(s)");
    let result = run(
        Arc::clone(&runtime),
        slots,
        std::fs::File::from(input),
        std::fs::File::from(output),
    );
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
    let configured = slots.or_else(|| {
        airflow_config::get("core", "parallelism").and_then(|value| value.trim().parse().ok())
    });
    match configured {
        Some(value) if value > 0 => value,
        Some(_) => 0,
        None => 32,
    }
}

/// One workload to run, with the external executor id stored on its task instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Inbound {
    pub external_id: String,
    pub workload: Value,
}

/// The scheduler takes an attempt back (`LocalExecutor.revoke_task`): it is not started.
#[derive(Debug, Serialize, Deserialize)]
pub struct Revoke {
    pub revoke: String,
}

impl Revoke {
    /// Encode one protocol line (without its newline).
    pub fn line(&self) -> String {
        serde_json::to_string(self).expect("a string serializes")
    }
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

    /// The id of a line that does not decode, when the envelope still carries one: that attempt
    /// can be answered instead of staying queued until its timeout.
    fn external_id_of(line: &str) -> Option<String> {
        let value: Value = serde_json::from_str(line).ok()?;
        value
            .get("external_id")
            .and_then(Value::as_str)
            .map(str::to_string)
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

/// What a slot runs; the real supervisor, or a test double.
trait Runner: Send + Sync {
    fn run(&self, workload: &Value, revoked: &dyn Fn() -> bool) -> Result<i32, TaskRunError>;
}

impl Runner for WorkerRuntime {
    fn run(&self, workload: &Value, revoked: &dyn Fn() -> bool) -> Result<i32, TaskRunError> {
        self.run_task(workload, &mut |_| {}, revoked)
    }
}

/// Run `slots` attempts at a time until the input ends or the result pipe breaks.
///
/// Every slot owns one line at a time, so at most `slots` workloads are in memory. A panic in the
/// task supervisor is caught and reported as a failure: it must never take this process (and the
/// scheduler's executor) down.
pub fn run<W: Write + Send + 'static>(
    runtime: Arc<WorkerRuntime>,
    slots: usize,
    input: impl Read + Send + 'static,
    output: W,
) -> std::io::Result<()> {
    run_with(runtime, slots, input, output)
}

fn run_with<R: Runner + 'static, W: Write + Send + 'static>(
    runner: Arc<R>,
    slots: usize,
    input: impl Read + Send + 'static,
    output: W,
) -> std::io::Result<()> {
    // One reader, so a revocation is seen while every slot is busy.
    let (lines, queued) = mpsc::channel();
    let revoked: Arc<Mutex<HashSet<String>>> = Arc::default();
    std::thread::spawn({
        let revoked = Arc::clone(&revoked);
        move || read_lines(BufReader::new(input), &lines, &revoked)
    });
    let input = Arc::new(Mutex::new(queued));
    let output = Arc::new(Mutex::new(output));
    let closed = Arc::new(AtomicBool::new(false));
    let slots = slots.max(1);
    let mut threads = Vec::with_capacity(slots);
    for _ in 0..slots {
        let input = Arc::clone(&input);
        let output = Arc::clone(&output);
        let closed = Arc::clone(&closed);
        let runner = Arc::clone(&runner);
        let revoked = Arc::clone(&revoked);
        threads.push(std::thread::spawn(move || {
            slot(&*runner, &input, &output, &closed, &revoked)
        }));
    }
    // Like `LocalExecutor.end`: wait for every running task, report the first broken pipe.
    let mut broken = None;
    for thread in threads {
        match thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => broken = broken.or(Some(err)),
            Err(_) => broken = broken.or(Some(std::io::Error::other("a supervisor slot panicked"))),
        }
    }
    match broken {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn write_out<W: Write>(output: &Mutex<W>, outbound: &Outbound) -> std::io::Result<()> {
    let mut line = outbound.line();
    line.push('\n');
    let mut output = output.lock().unwrap_or_else(PoisonError::into_inner);
    output.write_all(line.as_bytes())?;
    output.flush()
}

/// Queues workload lines for the slots; revocations apply at once. Ends on EOF or a read error.
fn read_lines(
    mut input: impl BufRead,
    lines: &mpsc::Sender<std::io::Result<String>>,
    revoked: &Mutex<HashSet<String>>,
) {
    loop {
        let mut line = String::new();
        match input.read_line(&mut line) {
            Ok(0) => return,
            Ok(_) => {
                if let Ok(message) = serde_json::from_str::<Revoke>(&line) {
                    revoked
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(message.revoke);
                } else if lines.send(Ok(line)).is_err() {
                    return;
                }
            }
            Err(err) => {
                let _ = lines.send(Err(err));
                return;
            }
        }
    }
}

fn slot<R: Runner, W: Write>(
    runner: &R,
    input: &Mutex<mpsc::Receiver<std::io::Result<String>>>,
    output: &Mutex<W>,
    closed: &AtomicBool,
    revoked: &Mutex<HashSet<String>>,
) -> std::io::Result<()> {
    loop {
        let next = input.lock().unwrap_or_else(PoisonError::into_inner).recv();
        let line = match next {
            Ok(Ok(line)) => line,
            Err(_) => {
                // The scheduler is gone: finish running tasks, start nothing new.
                closed.store(true, Ordering::SeqCst);
                return Ok(());
            }
            Ok(Err(err)) => {
                closed.store(true, Ordering::SeqCst);
                return Err(err);
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        // A line read before a broken pipe or a bad line must not start a task that nobody
        // owns anymore. EOF itself arrives only after every buffered line was taken, so
        // accepted work still runs (like `end()`, whose stop message is queued behind it).
        if closed.load(Ordering::SeqCst) || crate::sys::local_end_requested() {
            return Ok(());
        }
        let inbound = match Inbound::parse(&line) {
            Ok(inbound) => inbound,
            Err(err) => {
                let Some(external_id) = Outbound::external_id_of(&line) else {
                    // Without an id the scheduler could never learn about this attempt.
                    closed.store(true, Ordering::SeqCst);
                    return Err(std::io::Error::other(err));
                };
                let outbound = Outbound {
                    external_id,
                    outcome: Outcome::Rejected,
                    exit_code: None,
                    message: Some(err),
                };
                if let Err(write_err) = write_out(output, &outbound) {
                    closed.store(true, Ordering::SeqCst);
                    return Err(write_err);
                }
                continue;
            }
        };
        let is_revoked = || {
            revoked
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&inbound.external_id)
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if is_revoked() {
                return Err(TaskRunError::Ignore("the task was revoked".to_string()));
            }
            runner.run(&inbound.workload, &is_revoked)
        }));
        revoked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&inbound.external_id);
        let outbound = match result {
            Ok(result) => Outbound::from_run(&inbound.external_id, result),
            Err(_) => Outbound {
                external_id: inbound.external_id.clone(),
                outcome: Outcome::Failed,
                exit_code: None,
                message: Some("the task supervisor panicked".to_string()),
            },
        };
        if let Err(err) = write_out(output, &outbound) {
            closed.store(true, Ordering::SeqCst);
            return Err(err);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct Fake {
        started: Arc<Mutex<Vec<String>>>,
        release: Option<Arc<(Mutex<bool>, std::sync::Condvar)>>,
        panic_on: Option<String>,
    }

    impl Fake {
        fn new() -> Self {
            Self {
                started: Arc::new(Mutex::new(Vec::new())),
                release: None,
                panic_on: None,
            }
        }

        fn waiting() -> Self {
            Self {
                release: Some(Arc::new((Mutex::new(false), std::sync::Condvar::new()))),
                ..Self::new()
            }
        }

        fn started(&self) -> Vec<String> {
            self.started.lock().unwrap().clone()
        }
    }

    impl Runner for Fake {
        fn run(&self, workload: &Value, _: &dyn Fn() -> bool) -> Result<i32, TaskRunError> {
            let id = workload.as_str().unwrap_or_default().to_string();
            if self.panic_on.as_deref() == Some(id.as_str()) {
                panic!("boom");
            }
            self.started.lock().unwrap().push(id);
            if let Some(release) = &self.release {
                let (lock, condvar) = &**release;
                let mut released = lock.lock().unwrap();
                while !*released {
                    released = condvar.wait(released).unwrap();
                }
            }
            Ok(0)
        }
    }

    fn inbound(id: &str) -> String {
        Inbound {
            external_id: format!("ext-{id}"),
            workload: Value::String(id.to_string()),
        }
        .line()
            + "\n"
    }

    fn outbound_lines(output: &[u8]) -> Vec<Outbound> {
        String::from_utf8_lossy(output)
            .lines()
            .map(|line| Outbound::parse(line).unwrap())
            .collect()
    }

    /// An output the test can read after the slots wrote to it.
    #[derive(Clone, Default)]
    struct SharedWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl SharedWriter {
        fn lines(&self) -> Vec<Outbound> {
            outbound_lines(&self.0.lock().unwrap())
        }
    }

    #[test]
    fn a_revoked_workload_waiting_for_a_slot_is_not_started() {
        let runner = Arc::new(Fake::new());
        let output = SharedWriter::default();
        let revoke = Revoke {
            revoke: "ext-b".to_string(),
        }
        .line();
        let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let runner = Arc::new(Fake {
            release: Some(Arc::clone(&release)),
            ..(*runner).clone()
        });
        let (input, mut scheduler) = std::io::pipe().expect("pipe");
        let worker = std::thread::spawn({
            let (runner, output) = (Arc::clone(&runner), output.clone());
            move || run_with(runner, 1, input, output)
        });
        // `a` holds the only slot while `b` is revoked behind it.
        scheduler
            .write_all(format!("{}{}{revoke}\n", inbound("a"), inbound("b")).as_bytes())
            .expect("send");
        drop(scheduler);
        std::thread::sleep(std::time::Duration::from_millis(200));
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
        worker.join().expect("join").expect("run");
        assert_eq!(runner.started(), ["a"]);
        let outcomes: Vec<_> = output.lines().iter().map(|line| line.outcome).collect();
        assert_eq!(outcomes, [Outcome::Ended, Outcome::Ignored]);
    }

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

    /// A harmless line that cannot be decoded is answered when its id is readable, and ends the
    /// process when it is not (the scheduler must see an end, not a silently lost attempt).
    #[test]
    fn bad_lines_with_an_id_are_rejected_and_without_one_end_the_process() {
        let runner = Arc::new(Fake::new());
        let output = SharedWriter::default();
        run_with(
            Arc::clone(&runner),
            1,
            std::io::Cursor::new(b"{\"external_id\":\"ext-x\"}\nnot json\n".to_vec()),
            output.clone(),
        )
        .unwrap_err();
        let lines = output.lines();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].external_id, "ext-x");
        assert_eq!(lines[0].outcome, Outcome::Rejected);
    }

    /// A panic in one attempt is a failed result, not the end of the supervisor.
    #[test]
    fn a_panicking_workload_is_reported_and_the_next_one_runs() {
        let runner = Arc::new(Fake {
            panic_on: Some("panic".to_string()),
            ..Fake::new()
        });
        let output = SharedWriter::default();
        run_with(
            Arc::clone(&runner),
            1,
            std::io::Cursor::new((inbound("panic") + &inbound("after")).into_bytes()),
            output.clone(),
        )
        .unwrap();
        let lines = output.lines();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].outcome, Outcome::Failed);
        assert_eq!(lines[1].outcome, Outcome::Ended);
        assert_eq!(runner.started(), ["after"]);
    }

    /// EOF lets the slots that are running finish (like `LocalExecutor.end`), and run returns
    /// only after them.
    #[test]
    fn running_tasks_finish_after_eof() {
        let runner = Arc::new(Fake::waiting());
        let input = inbound("one");
        let output = SharedWriter::default();
        let (done_tx, done_rx) = mpsc::channel();
        let runner_for_thread = Arc::clone(&runner);
        let output_for_thread = output.clone();
        let handle = std::thread::spawn(move || {
            let result = run_with(
                runner_for_thread,
                1,
                std::io::Cursor::new(input.clone().into_bytes()),
                output_for_thread,
            );
            done_tx.send(()).unwrap();
            result
        });
        // The slot started the task and is blocked in it; EOF is already in the input.
        while runner.started().is_empty() {
            std::thread::yield_now();
        }
        assert!(done_rx.try_recv().is_err(), "run must wait for the task");
        {
            let (lock, condvar) = &*runner.release.clone().unwrap();
            *lock.lock().unwrap() = true;
            condvar.notify_all();
        }
        handle.join().unwrap().unwrap();
        done_rx.recv().unwrap();
        assert_eq!(output.lines().len(), 1);
    }

    /// A closed result pipe stops the process, but not before the running attempts end.
    #[test]
    fn a_broken_result_pipe_is_an_error_after_the_running_tasks() {
        let runner = Arc::new(Fake::waiting());
        let output = BrokenWriter;
        let runner_for_thread = Arc::clone(&runner);
        let handle = std::thread::spawn(move || {
            run_with(
                runner_for_thread,
                2,
                std::io::Cursor::new((inbound("one") + &inbound("two")).into_bytes()),
                output,
            )
        });
        // Both slots took a task and are blocked in it; neither wrote a result yet.
        while runner.started().len() < 2 {
            std::thread::yield_now();
        }
        {
            let (lock, condvar) = &*runner.release.clone().unwrap();
            *lock.lock().unwrap() = true;
            condvar.notify_all();
        }
        let err = handle.join().unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
        let mut started = runner.started();
        started.sort();
        assert_eq!(started, ["one", "two"]);
    }

    struct BrokenWriter;

    impl Write for BrokenWriter {
        fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
