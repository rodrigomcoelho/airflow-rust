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

use airflow_worker::local::{Inbound, Outbound, Outcome, Revoke};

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
    /// Process group of the last supervisor, still known while `end` waits for it.
    pgid: Option<i32>,
    restarts: u32,
    last_spawn: Option<Instant>,
    fatal: bool,
    in_flight: HashMap<String, String>, // external_id -> ti id
    ready: VecDeque<Outbound>,
    /// Attempts of a dead supervisor that sent no result, kept until their failure is stored.
    lost: HashMap<String, String>,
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
    /// A supervisor with no child process.
    fn without_child(parallelism: i64) -> Self {
        Self {
            parallelism,
            inner: Arc::new(Mutex::new(Inner {
                running: None,
                pgid: None,
                restarts: 0,
                last_spawn: None,
                fatal: false,
                in_flight: HashMap::new(),
                ready: VecDeque::new(),
                lost: HashMap::new(),
            })),
        }
    }

    #[cfg(test)]
    pub(crate) fn idle() -> Self {
        Self::without_child(1)
    }

    pub fn start(parallelism: i64) -> Result<Self, SchedulerError> {
        let supervisor = Self::without_child(parallelism);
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

        inner.pgid = Some(pgid);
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

    pub fn ensure_running(&self) -> Result<(), SchedulerError> {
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
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while let Ok(result) = running.result_rx.try_recv() {
                inner.ready.push_back(result);
            }
            let mut lost = std::mem::take(&mut inner.in_flight);
            // A result still to be stored keeps its entry: it names the attempt.
            let inner = &mut *inner;
            for result in &inner.ready {
                if let Some((external_id, ti_id)) = lost.remove_entry(&result.external_id) {
                    inner.in_flight.insert(external_id, ti_id);
                }
            }
            inner.lost.extend(lost);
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

    pub fn send(&self, inbound: &Inbound) -> Result<(), SchedulerError> {
        self.ensure_running()?;
        // extract ti id
        let ti_id = inbound
            .workload
            .get("ti")
            .and_then(|v| v.get("id"))
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let to_child = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let Some(running) = &inner.running else {
                return Err(SchedulerError::Config(
                    "local executor supervisor is not running".into(),
                ));
            };
            let to_child = running.to_child.clone();
            inner.in_flight.insert(inbound.external_id.clone(), ti_id);
            to_child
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

    /// `LocalExecutor.revoke_task`: the supervisor drops the attempt if it has not started. A
    /// dead or full pipe is only logged; the server rejects the late start of a requeued attempt.
    pub fn revoke(&self, external_id: &str) {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(running) = &inner.running else {
            return;
        };
        let line = Revoke {
            revoke: external_id.to_string(),
        }
        .line();
        if let Err(err) = running.to_child.try_send(line) {
            eprintln!("airflow-scheduler: cannot revoke {external_id}: {err}");
        }
    }

    /// Store what the supervisor reported and fail what a dead one left behind. A result or an
    /// attempt is forgotten only once stored, so a database error leaves it for the next pass.
    /// Returns how many attempts finished and how many were rejected, to be queued again.
    pub async fn sync(&self, pool: &PgPool, job_id: i32) -> Result<(usize, usize), SchedulerError> {
        let (mut finished, mut rejected) = (0, 0);
        loop {
            let next = {
                let mut inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let inner = &mut *inner;
                if let Some(running) = &inner.running {
                    inner.ready.extend(running.result_rx.try_iter());
                }
                inner.ready.front().cloned()
            };
            let Some(result) = next else { break };
            let ti_id = self.ti_id(&result.external_id);
            apply_result(pool, job_id, &result, ti_id.as_deref()).await?;
            if result.outcome == Outcome::Rejected {
                rejected += 1;
            } else {
                finished += 1;
            }
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.ready.pop_front();
            inner.in_flight.remove(&result.external_id);
        }
        let lost = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .lost
            .clone();
        for (external_id, ti_id) in lost {
            let guard = crate::port::FailureGuard {
                external_executor_id: &external_id,
                queued_by_job_id: job_id,
                reject_resumed_success: false,
                log_event: None,
            };
            crate::port::handle_attempt_failure(
                pool,
                &ti_id,
                &["queued", "running"],
                "local executor supervisor died",
                None,
                Some(guard),
            )
            .await
            .map_err(SchedulerError::Database)?;
            self.inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .lost
                .remove(&external_id);
            finished += 1;
        }
        Ok((finished, rejected))
    }

    fn ti_id(&self, external_id: &str) -> Option<String> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.in_flight.get(external_id).cloned()
    }

    pub fn is_fatal(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .fatal
    }

    /// `LocalExecutor.end`: close the input and wait for every running task, however long. An
    /// outcome that cannot be stored here is left to the next scheduler's orphan reset.
    pub async fn end(&self, pool: &PgPool, job_id: i32) {
        if let Err(err) = self.sync(pool, job_id).await {
            eprintln!("airflow-scheduler: local executor shutdown: {err}");
        }
        let running = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .running
            .take();
        let Some(running) = running else { return };
        drop(running.to_child);
        // Only the disconnect (supervisor stdout closed) ends the wait: `dead` is already set
        // by the writer thread as soon as the input is closed.
        loop {
            match running.result_rx.try_recv() {
                Ok(result) => {
                    let ti_id = self.ti_id(&result.external_id);
                    if let Err(err) = apply_result(pool, job_id, &result, ti_id.as_deref()).await {
                        eprintln!("airflow-scheduler: local executor shutdown: {err}");
                    }
                }
                Err(mpsc::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(mpsc::TryRecvError::Disconnected) => break,
            }
        }
    }

    /// `LocalExecutor.terminate` while `end` waits: kill the supervisor. Task processes lead
    /// their own groups and outlive it, as they outlive a killed 3.4.1 worker.
    pub fn kill(&self) {
        let pgid = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pgid;
        if let Some(pgid) = pgid {
            kill_group(pgid, "-KILL");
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
    ti_id: Option<&str>,
) -> Result<(), SchedulerError> {
    // A task process that failed without storing a state (it died at startup with retries left)
    // leaves the attempt running: the reference's executor event fails it at once, not after the
    // heartbeat timeout.
    let crashed =
        result.outcome == Outcome::Ended && result.exit_code.is_some_and(|code| code != 0);
    match result.outcome {
        Outcome::Ended if !crashed => Ok(()),
        Outcome::Ignored => Ok(()),
        Outcome::Ended | Outcome::Failed => {
            // From the map of attempts in flight: `external_executor_id` has no index. The guard
            // below checks that the row still belongs to this attempt.
            let Some(id) = ti_id else {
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
                id,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn supervisor(running: Option<Running>) -> LocalExecutorSupervisor {
        let executor = LocalExecutorSupervisor::idle();
        executor.inner.lock().unwrap().running = running;
        executor
    }

    fn down_database() -> PgPool {
        sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(200))
            .connect_lazy("postgres://nobody@127.0.0.1:1/none")
            .expect("lazy pool")
    }

    fn result(external_id: &str, outcome: Outcome) -> Outbound {
        Outbound {
            external_id: external_id.to_string(),
            outcome,
            exit_code: None,
            message: None,
        }
    }

    #[tokio::test]
    async fn a_database_error_keeps_results_and_lost_attempts() {
        let executor = supervisor(None);
        {
            let mut inner = executor.inner.lock().unwrap();
            inner.ready.push_back(result("r", Outcome::Failed));
            inner.in_flight.insert("r".into(), "ti-r".into());
            inner.lost.insert("a".into(), "ti-a".into());
            inner.lost.insert("b".into(), "ti-b".into());
        }
        let pool = down_database();
        assert!(executor.sync(&pool, 1).await.is_err());
        assert_eq!(executor.inner.lock().unwrap().ready.len(), 1);
        executor.inner.lock().unwrap().ready.clear();
        assert!(executor.sync(&pool, 1).await.is_err());
        assert_eq!(executor.inner.lock().unwrap().lost.len(), 2);
    }

    #[tokio::test]
    async fn a_task_process_that_exits_with_an_error_is_checked_against_its_attempt() {
        let pool = down_database();
        let mut ended = result("a", Outcome::Ended);
        ended.exit_code = Some(0);
        assert!(apply_result(&pool, 1, &ended, Some("ti-a")).await.is_ok());
        ended.exit_code = Some(1);
        assert!(apply_result(&pool, 1, &ended, Some("ti-a")).await.is_err());
    }

    #[tokio::test]
    async fn end_waits_for_the_supervisor_to_close_its_output() {
        let (to_child, _from_scheduler) = mpsc::sync_channel(1);
        let (results, result_rx) = mpsc::channel();
        let executor = supervisor(Some(Running {
            pgid: 0,
            to_child,
            result_rx,
            // The writer thread marks this as soon as the input closes.
            dead: Arc::new(AtomicBool::new(true)),
            _threads: Vec::new(),
            reader_handle: None,
        }));
        let task = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            results.send(result("a", Outcome::Ended)).is_ok()
        });
        executor.end(&down_database(), 1).await;
        assert!(task.join().unwrap(), "end() returned before the task did");
    }

    /// A process that leads its own group, standing in for the supervisor.
    fn group_leader() -> std::process::Child {
        use std::os::unix::process::CommandExt;
        Command::new("sleep")
            .arg("60")
            .process_group(0)
            .spawn()
            .expect("sleep")
    }

    #[tokio::test]
    async fn a_second_signal_kills_the_supervisor_that_end_waits_for() {
        let mut child = group_leader();
        let (to_child, _from_scheduler) = mpsc::sync_channel(1);
        let (_results, result_rx) = mpsc::channel();
        let executor = supervisor(Some(Running {
            pgid: child.id() as i32,
            to_child,
            result_rx,
            dead: Arc::new(AtomicBool::new(false)),
            _threads: Vec::new(),
            reader_handle: None,
        }));
        executor.inner.lock().unwrap().pgid = Some(child.id() as i32);
        let waited = tokio::time::timeout(
            Duration::from_millis(300),
            executor.end(&down_database(), 1),
        )
        .await;
        assert!(waited.is_err(), "end() must still be waiting");
        executor.kill();
        assert!(!child.wait().expect("wait").success());
    }

    #[test]
    fn a_dead_supervisor_leaves_its_attempts_to_be_failed() {
        let mut child = group_leader();
        let (to_child, _from_scheduler) = mpsc::sync_channel(1);
        let (_results, result_rx) = mpsc::channel();
        let executor = supervisor(Some(Running {
            pgid: child.id() as i32,
            to_child,
            result_rx,
            dead: Arc::new(AtomicBool::new(true)),
            _threads: Vec::new(),
            reader_handle: None,
        }));
        executor
            .inner
            .lock()
            .unwrap()
            .in_flight
            .insert("a".into(), "ti-a".into());
        // The restart needs the worker binary, which a unit test does not have.
        let _ = executor.ensure_running();
        assert_eq!(executor.inner.lock().unwrap().lost["a"], "ti-a");
        assert!(!child.wait().expect("wait").success());
    }
}
