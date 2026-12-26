//! LocalExecutor support for the native scheduler: one long-lived
//! `airflow-worker --local-executor` supervisor process per scheduler, talking over a
//! private pipe pair instead of Redis.

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Write};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use airflow_worker::local::{Inbound, Outbound, Outcome};

use sqlx::PgPool;

use crate::port::SchedulerError;

const MAX_RESTARTS: u32 = 5;
const HEALTHY_RESET_SECS: u64 = 60;

pub struct LocalExecutorSupervisor {
    parallelism: i64,
    inner: Arc<Mutex<Inner>>,
}

struct Inner {
    running: Option<Running>,
    restarts: u32,
    last_spawn: Option<Instant>,
    fatal: bool,
    in_flight: HashMap<String, String>, // external_id -> ti id
    ready: VecDeque<Outbound>,
}

struct Running {
    pgid: i32,
    to_child: mpsc::SyncSender<String>,
    result_rx: mpsc::Receiver<Outbound>,
    dead: Arc<AtomicBool>,
    _threads: Vec<JoinHandle<()>>,
    reader_handle: Option<JoinHandle<()>>,
}

impl LocalExecutorSupervisor {
    pub fn start(parallelism: i64) -> Result<Self, SchedulerError> {
        let supervisor = Self {
            parallelism,
            inner: Arc::new(Mutex::new(Inner {
                running: None,
                restarts: 0,
                last_spawn: None,
                fatal: false,
                in_flight: HashMap::new(),
                ready: VecDeque::new(),
            })),
        };
        // spawn synchronously for the first attempt; death handling is not needed yet
        supervisor.spawn_sync()?;
        Ok(supervisor)
    }

    fn spawn_sync(&self) -> Result<(), SchedulerError> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.fatal {
            return Err(SchedulerError::Config(
                "local executor supervisor is not available".into(),
            ));
        }
        let was_restart = inner.running.is_some() || inner.last_spawn.is_some();
        if was_restart {
            inner.restarts += 1;
            if inner.restarts > MAX_RESTARTS {
                inner.fatal = true;
                return Err(SchedulerError::Config(format!(
                    "local executor supervisor exceeded {MAX_RESTARTS} restarts; refusing to run without an executor"
                )));
            }
        }
        let worker_bin = worker_binary();
        let capacity = (self.parallelism as usize).max(1);
        let spawned = airflow_worker::sys::spawn_local_supervisor(&worker_bin, self.parallelism)
            .map_err(|err| {
                SchedulerError::Config(format!(
                    "cannot start the local executor supervisor ({worker_bin}): {err}"
                ))
            })?;
        let pgid = spawned.pgid;
        let child = spawned.child;
        let stdin = spawned.stdin;
        let stdout = spawned.stdout;

        let (to_child_tx, to_child_rx) = mpsc::sync_channel::<String>(capacity);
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

        inner.running = Some(Running {
            pgid,
            to_child: to_child_tx,
            result_rx: from_child_rx,
            dead,
            _threads: vec![writer_handle, monitor_handle],
            reader_handle: Some(reader_handle),
        });
        inner.last_spawn = Some(Instant::now());
        if !was_restart {
            inner.restarts = 0;
        }
        Ok(())
    }

    pub async fn ensure_running(&self, pool: &PgPool, job_id: i32) -> Result<(), SchedulerError> {
        // Handle a dead supervisor before (re)spawning.
        let dead_running = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if inner.fatal {
                return Err(SchedulerError::Config(
                    "local executor supervisor is not available".into(),
                ));
            }
            if let Some(running) = &inner.running {
                if running.dead.load(Ordering::SeqCst) {
                    inner.running.take()
                } else {
                    // healthy long enough: reset the restart counter
                    if let Some(spawned) = inner.last_spawn
                        && spawned.elapsed().as_secs() >= HEALTHY_RESET_SECS
                    {
                        inner.restarts = 0;
                    }
                    None
                }
            } else {
                None
            }
        };

        if let Some(running) = dead_running {
            // Wait for the reader to finish (EOF) before deciding which attempts have no result.
            if let Some(handle) = running.reader_handle {
                let (tx, rx) = mpsc::channel();
                std::thread::spawn(move || {
                    let _ = handle.join();
                    let _ = tx.send(());
                });
                let _ = rx.recv_timeout(Duration::from_secs(2));
            }
            // End the process group so no task survives.
            kill_group(running.pgid, "-KILL");
            // Drain whatever results arrived before death, including any deferred ones.
            let mut drained: VecDeque<Outbound> = {
                let mut inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                std::mem::take(&mut inner.ready)
            };
            while let Ok(result) = running.result_rx.try_recv() {
                drained.push_back(result);
            }
            let mut in_flight = {
                let mut inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                std::mem::take(&mut inner.in_flight)
            };
            while let Some(result) = drained.pop_front() {
                match crate::local_executor::apply_result(pool, job_id, &result).await {
                    Ok(()) => {
                        in_flight.remove(&result.external_id);
                    }
                    Err(err) => {
                        drained.push_front(result);
                        let mut inner = self
                            .inner
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        for (external_id, ti_id) in in_flight {
                            inner.in_flight.insert(external_id, ti_id);
                        }
                        while let Some(r) = drained.pop_back() {
                            inner.ready.push_front(r);
                        }
                        return Err(err);
                    }
                }
            }
            // Then fail the rest at once.
            for (external_id, ti_id) in in_flight {
                let guard = crate::port::FailureGuard {
                    external_executor_id: &external_id,
                    queued_by_job_id: job_id,
                    reject_resumed_success: false,
                    log_event: None,
                };
                match crate::port::handle_attempt_failure(
                    pool,
                    &ti_id,
                    &["queued", "running"],
                    "local executor supervisor died",
                    None,
                    Some(guard),
                )
                .await
                {
                    Ok(_) => {}
                    Err(err) => {
                        let mut inner = self
                            .inner
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        inner.in_flight.insert(external_id, ti_id);
                        return Err(SchedulerError::Database(err));
                    }
                }
            }
        }

        // Spawn if needed.
        let needs_spawn = {
            let inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.running.is_none()
        };
        if needs_spawn {
            self.spawn_sync()?;
        }
        Ok(())
    }

    pub async fn send(
        &self,
        pool: &PgPool,
        job_id: i32,
        inbound: &Inbound,
    ) -> Result<(), SchedulerError> {
        self.ensure_running(pool, job_id).await?;
        // extract ti id
        let ti_id = inbound
            .workload
            .get("ti")
            .and_then(|v| v.get("id"))
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        // insert in_flight
        {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.in_flight.insert(inbound.external_id.clone(), ti_id);
        }
        let to_child = {
            let inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let Some(running) = inner.running.as_ref() else {
                self.inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .in_flight
                    .remove(&inbound.external_id);
                return Err(SchedulerError::Config(
                    "local executor supervisor is not running".into(),
                ));
            };
            running.to_child.clone()
        };
        let line = inbound.line();
        match to_child.try_send(line) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(_)) => {
                self.inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .in_flight
                    .remove(&inbound.external_id);
                Err(SchedulerError::Config(
                    "local executor supervisor queue is full; retry next pass".into(),
                ))
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                self.inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .in_flight
                    .remove(&inbound.external_id);
                if let Some(running) = &self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .running
                {
                    running.dead.store(true, Ordering::SeqCst);
                }
                Err(SchedulerError::Config(
                    "local executor supervisor pipe closed".into(),
                ))
            }
        }
    }

    pub fn poll_ready(&self) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut drained = Vec::new();
        if let Some(running) = &inner.running {
            while let Ok(result) = running.result_rx.try_recv() {
                drained.push(result);
            }
        }
        inner.ready.extend(drained);
    }

    pub fn peek_result(&self) -> Option<Outbound> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.ready.front().cloned()
    }

    pub fn pop_result(&self) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.ready.pop_front();
    }

    pub fn remove_in_flight(&self, external_id: &str) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.in_flight.remove(external_id);
    }

    pub fn is_fatal(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .fatal
    }

    pub async fn end(&self, pool: &PgPool, job_id: i32) {
        let running = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.running.take()
        };
        if let Some(running) = running {
            // close stdin -> EOF after running tasks
            drop(running.to_child);
            // read results until disconnected/dead, but do not hang forever on a stuck task
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                match running.result_rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(result) => {
                        if crate::local_executor::apply_result(pool, job_id, &result)
                            .await
                            .is_ok()
                        {
                            self.remove_in_flight(&result.external_id);
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        if running.dead.load(Ordering::SeqCst) || Instant::now() >= deadline {
                            break;
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
            while let Ok(result) = running.result_rx.try_recv() {
                if crate::local_executor::apply_result(pool, job_id, &result)
                    .await
                    .is_ok()
                {
                    self.remove_in_flight(&result.external_id);
                }
            }
            // Drain any deferred results and fail remaining in-flight attempts.
            self.poll_ready();
            while let Some(result) = self.peek_result() {
                if crate::local_executor::apply_result(pool, job_id, &result)
                    .await
                    .is_ok()
                {
                    self.pop_result();
                    self.remove_in_flight(&result.external_id);
                } else {
                    break;
                }
            }
            let remaining: Vec<(String, String)> = {
                let inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                inner
                    .in_flight
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            };
            for (external_id, ti_id) in remaining {
                let guard = crate::port::FailureGuard {
                    external_executor_id: &external_id,
                    queued_by_job_id: job_id,
                    reject_resumed_success: false,
                    log_event: None,
                };
                if crate::port::handle_attempt_failure(
                    pool,
                    &ti_id,
                    &["queued", "running"],
                    "local executor scheduler shutdown",
                    None,
                    Some(guard),
                )
                .await
                .is_ok()
                {
                    self.remove_in_flight(&external_id);
                }
            }
            // kill group if still alive
            if !running.dead.load(Ordering::SeqCst) {
                kill_group(running.pgid, "-TERM");
                std::thread::sleep(Duration::from_millis(200));
                if !running.dead.load(Ordering::SeqCst) {
                    kill_group(running.pgid, "-KILL");
                }
            }
        }
    }

    pub fn terminate(&self) {
        let running = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.running.take()
        };
        if let Some(running) = running {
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

pub async fn apply_result(
    pool: &PgPool,
    job_id: i32,
    result: &Outbound,
) -> Result<(), SchedulerError> {
    match result.outcome {
        Outcome::Ended | Outcome::Ignored => Ok(()),
        Outcome::Failed => {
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
        Outcome::Rejected => {
            // Rejected means the workload never started; reschedule without burning a try.
            sqlx::query(
                "update task_instance set state = 'scheduled', queued_dttm = null, queued_by_job_id = null, scheduled_dttm = now(), updated_at = now() where external_executor_id = $1 and working_set and state in ('queued', 'running') and queued_by_job_id = $2",
            )
            .bind(&result.external_id)
            .bind(job_id)
            .execute(pool)
            .await
            .map_err(SchedulerError::Database)?;
            Ok(())
        }
    }
}
