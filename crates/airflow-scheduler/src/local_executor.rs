//! LocalExecutor support for the native scheduler: one long-lived
//! `airflow-worker --local-executor` supervisor process per scheduler, talking over a
//! private pipe pair instead of Redis.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use airflow_worker::local::{Inbound, Outbound, Outcome};

use sqlx::PgPool;

use crate::port::SchedulerError;

const MAX_RESTARTS: u32 = 5;
const QUEUE_CAPACITY: usize = 64;

pub struct LocalExecutorSupervisor {
    parallelism: i64,
    inner: Arc<Mutex<Inner>>,
}

struct Inner {
    running: Option<Running>,
    restarts: u32,
    fatal: bool,
}

struct Running {
    pgid: i32,
    to_child: mpsc::SyncSender<String>,
    result_rx: mpsc::Receiver<Outbound>,
    dead: Arc<AtomicBool>,
    _threads: Vec<JoinHandle<()>>,
    _child: Option<Child>,
}

impl LocalExecutorSupervisor {
    pub fn start(parallelism: i64) -> Result<Self, SchedulerError> {
        let supervisor = Self {
            parallelism,
            inner: Arc::new(Mutex::new(Inner {
                running: None,
                restarts: 0,
                fatal: false,
            })),
        };
        supervisor.ensure_running()?;
        Ok(supervisor)
    }

    pub fn ensure_running(&self) -> Result<(), SchedulerError> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.fatal {
            return Err(SchedulerError::Config(
                "local executor supervisor is not running and its restart limit was reached".into(),
            ));
        }
        if let Some(running) = &inner.running
            && !running.dead.load(Ordering::SeqCst)
        {
            return Ok(());
        }
        if inner.running.is_some() {
            inner.running = None;
        }
        // Restart path (or first spawn).
        if inner.running.is_none() && inner.restarts > 0 {
            inner.restarts += 1;
        }
        if inner.restarts > MAX_RESTARTS {
            inner.fatal = true;
            return Err(SchedulerError::Config(format!(
                "local executor supervisor exceeded {MAX_RESTARTS} restarts; refusing to run without an executor"
            )));
        }
        match spawn(self.parallelism) {
            Ok(running) => {
                inner.running = Some(running);
                Ok(())
            }
            Err(err) => {
                inner.restarts += 1;
                if inner.restarts > MAX_RESTARTS {
                    inner.fatal = true;
                }
                Err(err)
            }
        }
    }

    pub fn send(&self, inbound: &Inbound) -> Result<(), SchedulerError> {
        self.ensure_running()?;
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.fatal {
            return Err(SchedulerError::Config(
                "local executor supervisor is not available".into(),
            ));
        }
        let Some(running) = &inner.running else {
            return Err(SchedulerError::Config(
                "local executor supervisor is not running".into(),
            ));
        };
        let line = inbound.line();
        match running.to_child.try_send(line) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(_)) => Err(SchedulerError::Config(
                "local executor supervisor queue is full; the scheduler will retry next pass"
                    .into(),
            )),
            Err(mpsc::TrySendError::Disconnected(_)) => {
                running.dead.store(true, Ordering::SeqCst);
                Err(SchedulerError::Config(
                    "local executor supervisor pipe closed".into(),
                ))
            }
        }
    }

    pub fn poll_results(&self) -> Vec<Outbound> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut results = Vec::new();
        if let Some(running) = &inner.running {
            while let Ok(result) = running.result_rx.try_recv() {
                results.push(result);
            }
        }
        results
    }

    pub fn is_fatal(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .fatal
    }

    pub fn terminate(&self) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(running) = inner.running.take() {
            kill_group(running.pgid, "-TERM");
            std::thread::sleep(Duration::from_millis(200));
            if !running.dead.load(Ordering::SeqCst) {
                kill_group(running.pgid, "-KILL");
            }
        }
    }
}

impl Drop for LocalExecutorSupervisor {
    fn drop(&mut self) {
        self.terminate();
    }
}

fn spawn(parallelism: i64) -> Result<Running, SchedulerError> {
    let worker_bin = worker_binary();
    let mut command = Command::new(&worker_bin);
    command
        .arg("--local-executor")
        .arg("--slots")
        .arg(parallelism.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
        #[cfg(target_os = "linux")]
        unsafe {
            command.pre_exec(|| {
                extern "C" {
                    fn prctl(option: std::ffi::c_int, arg2: std::ffi::c_ulong) -> std::ffi::c_int;
                }
                const PR_SET_PDEATHSIG: std::ffi::c_int = 1;
                prctl(PR_SET_PDEATHSIG, libc_sigterm());
                Ok(())
            });
        }
    }
    let mut child = command.spawn().map_err(|err| {
        SchedulerError::Config(format!(
            "cannot start the local executor supervisor ({worker_bin}): {err}"
        ))
    })?;
    let pid = child.id() as i32;
    let pgid = pid;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| SchedulerError::Config("local executor supervisor has no stdin".into()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| SchedulerError::Config("local executor supervisor has no stdout".into()))?;

    let (to_child_tx, to_child_rx) = mpsc::sync_channel::<String>(QUEUE_CAPACITY);
    let (from_child_tx, from_child_rx) = mpsc::channel();
    let dead = Arc::new(AtomicBool::new(false));

    let dead_reader = dead.clone();
    let tx_reader = from_child_tx.clone();
    let reader_handle = std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    let trimmed = line.trim();
                    if !trimmed.is_empty()
                        && let Ok(outbound) = Outbound::parse(trimmed)
                    {
                        let _ = tx_reader.send(outbound);
                    }
                }
                Err(_) => break,
            }
        }
        dead_reader.store(true, Ordering::SeqCst);
    });

    let dead_writer = dead.clone();
    let writer_handle = std::thread::spawn(move || {
        let mut stdin = stdin;
        while let Ok(line) = to_child_rx.recv() {
            let mut payload = line.into_bytes();
            payload.push(b'\n');
            if stdin.write_all(&payload).is_err() || stdin.flush().is_err() {
                break;
            }
        }
        dead_writer.store(true, Ordering::SeqCst);
    });

    let dead_monitor = dead.clone();
    let monitor_handle = std::thread::spawn(move || {
        let mut child = child;
        let _ = child.wait();
        dead_monitor.store(true, Ordering::SeqCst);
    });

    Ok(Running {
        pgid,
        to_child: to_child_tx,
        result_rx: from_child_rx,
        dead,
        _threads: vec![reader_handle, writer_handle, monitor_handle],
        _child: None,
    })
}

fn worker_binary() -> String {
    if let Ok(current) = std::env::current_exe()
        && let Some(dir) = current.parent()
    {
        let candidate = dir.join("airflow-worker");
        if candidate.exists() {
            return candidate.to_string_lossy().to_string();
        }
    }
    "airflow-worker".to_string()
}

fn kill_group(pgid: i32, signal: &str) {
    let _ = Command::new("kill")
        .arg(signal)
        .arg(format!("-{pgid}"))
        .status();
}

#[cfg(target_os = "linux")]
fn libc_sigterm() -> std::ffi::c_ulong {
    15
}

pub async fn apply_result(
    pool: &PgPool,
    job_id: i32,
    result: &Outbound,
) -> Result<(), SchedulerError> {
    match result.outcome {
        Outcome::Ended | Outcome::Ignored => Ok(()),
        Outcome::Failed | Outcome::Rejected => {
            let id: Option<String> = sqlx::query_scalar(
                "select id::text from task_instance where external_executor_id = $1 and working_set",
            )
            .bind(&result.external_id)
            .fetch_optional(pool)
            .await
            .map_err(SchedulerError::Database)?;
            let Some(id) = id else {
                return Ok(());
            };
            let message = result
                .message
                .clone()
                .unwrap_or_else(|| "local executor failed".to_string());
            let guard = crate::port::FailureGuard {
                external_executor_id: &result.external_id,
                queued_by_job_id: job_id,
                reject_resumed_success: false,
                log_event: None,
            };
            crate::port::handle_attempt_failure(
                pool,
                &id,
                &["queued", "running"],
                &message,
                None,
                Some(guard),
            )
            .await
            .map_err(SchedulerError::Database)?;
            Ok(())
        }
    }
}
