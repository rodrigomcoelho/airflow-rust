//! Celery result rows written by the worker (`celery_taskmeta`).
//!
//! The worker is the Celery worker of this stack, so it records the wrapper state the way
//! Celery's backend does (`providers/celery/.../celery_executor_utils.py:239-275`,
//! celery 5.6.3 `app/trace.py`): STARTED after the server accepts `/run`, then the terminal
//! state. The store never decides over a task: a database that is down or slow is logged once,
//! the task reports through `/state` and is acked anyway.
//!
//! One writer thread owns a single connection and a current-thread runtime; slots send a write
//! and wait for its bounded completion so the terminal row is stored before the ack.

use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use airflow_executor::result_backend::{self, CeleryResult, ResultBackend};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

/// One write may not hold a worker slot longer than this.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// After a failed write, further writes are dropped for a while instead of paying the timeout
/// on every task.
const DOWN_FOR: Duration = Duration::from_secs(60);

struct Write {
    task_id: String,
    result: CeleryResult,
    done: Sender<()>,
}

/// Handle shared by the slots; cloning it keeps every slot on the same writer thread.
#[derive(Clone)]
pub struct ResultWriter {
    tx: Sender<Write>,
    hostname: String,
    track_started: bool,
    down_until: Arc<Mutex<Option<Instant>>>,
}

impl ResultWriter {
    /// Reads the backend from config and starts the writer. `None` (with one startup line)
    /// when the backend is not a PostgreSQL one.
    pub fn from_config(node: &str) -> Option<Self> {
        let backend = ResultBackend::from_config();
        let Some(dsn) = backend.dsn() else {
            eprintln!("airflow-worker: {}", backend.startup_line());
            return None;
        };
        // A DSN the driver cannot parse disables the rows instead of panicking the writer.
        let options: PgConnectOptions = match dsn.parse() {
            Ok(options) => options,
            Err(err) => {
                eprintln!(
                    "airflow-worker: {} is not usable ({err}); result rows are disabled",
                    backend.startup_line()
                );
                return None;
            }
        };
        println!("airflow-worker: {}", backend.startup_line());
        let down_until = Arc::new(Mutex::new(None));
        let tx = spawn_writer(options, Arc::clone(&down_until))?;
        Some(Self {
            tx,
            // Celery's STARTED payload carries the machine hostname, not the `celery@` node.
            hostname: node
                .split_once('@')
                .map_or(node, |(_, host)| host)
                .to_string(),
            track_started: result_backend::task_track_started(),
            down_until,
        })
    }

    /// Celery's `mark_as_started`, sent only after `/run` was accepted.
    pub fn started(&self, task_id: Option<&str>, pid: u32) {
        if self.track_started {
            self.record(task_id, CeleryResult::started(pid, &self.hostname));
        }
    }

    pub fn success(&self, task_id: Option<&str>) {
        self.record(task_id, CeleryResult::success());
    }

    pub fn revoked(&self, task_id: &str) {
        self.record(Some(task_id), CeleryResult::revoked());
    }

    pub fn failure(&self, task_id: Option<&str>, message: &str) {
        self.record(task_id, CeleryResult::failure(message));
    }

    fn record(&self, task_id: Option<&str>, result: CeleryResult) {
        let Some(task_id) = task_id else { return };
        if self.is_down() {
            return;
        }
        let (done, wait) = mpsc::channel();
        let write = Write {
            task_id: task_id.to_string(),
            result,
            done,
        };
        if self.tx.send(write).is_err() {
            return;
        }
        let _ = wait.recv_timeout(WRITE_TIMEOUT);
    }

    fn is_down(&self) -> bool {
        self.down_until
            .lock()
            .map(|down| down.is_some_and(|until| until > Instant::now()))
            .unwrap_or(false)
    }
}

/// Whether a failed write says the backend is unreachable (skip the next writes for a while)
/// or only that one row was refused (log it and keep storing the others). A restarting
/// PostgreSQL answers with a database error: class 08 (connection exception), 57P01/57P02/57P03
/// (shutdown, crash, cannot connect now) and 53300 (too many connections).
fn backend_down(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::AnyDriverError(_) => true,
        sqlx::Error::Database(database) => database.code().is_some_and(|code| {
            code.starts_with("08") || matches!(code.as_ref(), "57P01" | "57P02" | "57P03" | "53300")
        }),
        _ => false,
    }
}

fn spawn_writer(
    options: PgConnectOptions,
    down_until: Arc<Mutex<Option<Instant>>>,
) -> Option<Sender<Write>> {
    let (tx, rx) = mpsc::channel::<Write>();
    std::thread::Builder::new()
        .name("celery-results".to_string())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                eprintln!("airflow-worker: cannot start the result-backend runtime");
                return;
            };
            runtime.block_on(async move {
                let pool = PgPoolOptions::new()
                    .max_connections(1)
                    .acquire_timeout(Duration::from_secs(2))
                    .connect_lazy_with(options);
                let mut down = false;
                while let Ok(write) = rx.recv() {
                    let outcome = tokio::time::timeout(
                        WRITE_TIMEOUT,
                        result_backend::store(&pool, &write.task_id, &write.result),
                    )
                    .await;
                    let unreachable = match outcome {
                        Ok(Ok(())) => {
                            down = false;
                            if let Ok(mut until) = down_until.lock() {
                                *until = None;
                            }
                            false
                        }
                        Ok(Err(err)) if backend_down(&err) => {
                            if !down {
                                eprintln!(
                                    "airflow-worker: cannot store the Celery result: {err}"
                                );
                            }
                            true
                        }
                        Ok(Err(err)) => {
                            // One refused row must not silence every other task.
                            eprintln!("airflow-worker: cannot store the Celery result: {err}");
                            false
                        }
                        Err(_) => {
                            if !down {
                                eprintln!(
                                    "airflow-worker: storing the Celery result timed out after {WRITE_TIMEOUT:?}"
                                );
                            }
                            true
                        }
                    };
                    if unreachable {
                        down = true;
                        if let Ok(mut until) = down_until.lock() {
                            *until = Some(Instant::now() + DOWN_FOR);
                        }
                    }
                    let _ = write.done.send(());
                }
            });
        })
        .ok()?;
    Some(tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer(options: PgConnectOptions) -> ResultWriter {
        let down_until = Arc::new(Mutex::new(None));
        let tx = spawn_writer(options, Arc::clone(&down_until)).expect("writer thread");
        ResultWriter {
            tx,
            hostname: "host".to_string(),
            track_started: true,
            down_until,
        }
    }

    /// A backend that cannot be reached must not hold a slot: the first write fails fast,
    /// then the following ones are dropped instead of paying the timeout each time.
    #[test]
    fn an_unreachable_backend_never_blocks_a_slot() {
        let options: PgConnectOptions = "postgres://airflow:airflow@127.0.0.1:1/airflow"
            .parse()
            .expect("DSN");
        let writer = writer(options);
        let start = Instant::now();
        writer.failure(Some("task-1"), "boom");
        assert!(start.elapsed() < WRITE_TIMEOUT);
        assert!(
            writer.is_down(),
            "a connection error marks the backend down"
        );
        let start = Instant::now();
        writer.failure(Some("task-2"), "boom");
        assert!(
            start.elapsed() < Duration::from_millis(100),
            "dropped at once"
        );
    }

    #[derive(Debug)]
    struct FakeDatabaseError(&'static str);

    impl std::fmt::Display for FakeDatabaseError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl std::error::Error for FakeDatabaseError {}

    impl sqlx::error::DatabaseError for FakeDatabaseError {
        fn message(&self) -> &str {
            self.0
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(std::borrow::Cow::Borrowed(self.0))
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
    }

    fn database_error(code: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(FakeDatabaseError(code)))
    }

    #[test]
    fn only_connection_errors_and_timeouts_mark_the_backend_down() {
        assert!(backend_down(&sqlx::Error::PoolTimedOut));
        assert!(backend_down(&sqlx::Error::PoolClosed));
        assert!(backend_down(&sqlx::Error::Protocol("gone".into())));
        // A restarting PostgreSQL answers with a database error, not an I/O one.
        for code in ["57P01", "57P02", "57P03", "53300", "08006", "08001"] {
            assert!(backend_down(&database_error(code)), "{code}");
        }
        assert!(!backend_down(&sqlx::Error::RowNotFound));
        assert!(!backend_down(&sqlx::Error::ColumnNotFound("x".into())));
        assert!(!backend_down(&sqlx::Error::Configuration("x".into())));
        // A refused row is not an unreachable backend.
        assert!(!backend_down(&database_error("23505")), "unique violation");
        assert!(!backend_down(&database_error("42P01")), "missing table");
    }
}
