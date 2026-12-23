//! `airflow-worker` W1: consume `execute_workload` from Redis and run it through one long-lived
//! Python bridge per worker slot.
//!
//! The bridge runs inside the worker container as a child process, so the task keeps the
//! container's dags folder, logs volume and network; the Rust process owns the queue and slot.

use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use airflow_worker::bridge::{Bridge, BridgeConfig};
use airflow_worker::queues::{queues_from_args, resolve_queues};
use airflow_worker::supervisor::WorkerRuntime;

/// `redis://user:password@host` with the password masked, for logs: the broker URL is a secret
/// when it carries credentials and the worker prints it at startup.
fn redact(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    let (authority, tail) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, Some(tail)),
        None => (rest, None),
    };
    let Some((userinfo, host)) = authority.rsplit_once('@') else {
        return url.to_string();
    };
    let user = userinfo.split_once(':').map_or("", |(user, _)| user);
    let mut redacted = format!("{scheme}://{user}:***@{host}");
    if let Some(tail) = tail {
        redacted.push('/');
        redacted.push_str(tail);
    }
    redacted
}

fn connection(url: &str) -> Result<redis::Connection, redis::RedisError> {
    redis::Client::open(url)?.get_connection()
}

/// Celery's signal table (`celery/apps/worker.py`): the first SIGTERM/SIGINT is a warm shutdown
/// (finish running tasks); a second one, or SIGQUIT, is the cold shutdown that kills them.
#[derive(Debug, PartialEq, Eq)]
enum ShutdownAction {
    Warm,
    Cold,
}

fn shutdown_action(first: bool, signal: i32) -> ShutdownAction {
    if first && matches!(signal, libc::SIGTERM | libc::SIGINT) {
        ShutdownAction::Warm
    } else {
        ShutdownAction::Cold
    }
}

/// One consumer slot: `worker_prefetch_multiplier=1` means one in-flight task per slot, so the
/// slot blocks in `BRPOP` between tasks (ADR-046) and keeps one warm bridge across that lifetime.
fn consume(
    url: &str,
    queues: &[String],
    slot: usize,
    config: BridgeConfig,
    runtime: Arc<WorkerRuntime>,
) {
    println!(
        "airflow-worker: slot {slot} consuming {} from {}",
        queues.join(","),
        redact(url)
    );
    // Kombu's Redis transport is round-robin: the queue just served goes to the end of the order,
    // so a busy queue cannot starve the others. Each slot keeps its own order.
    let mut order = queues.to_vec();
    let mut bridge = Bridge::new(slot, config);
    // A broker restart must not kill the slot (and, with every slot dead, the process): reconnect
    // and keep consuming instead of panicking out of the thread.
    loop {
        if runtime.is_shutting_down() {
            return;
        }
        let mut connection = match connection(url) {
            Ok(connection) => connection,
            Err(err) => {
                eprintln!("airflow-worker: slot {slot} cannot reach the broker: {err}");
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
        };
        loop {
            if runtime.is_shutting_down() {
                return;
            }
            let mut command = redis::cmd("BRPOP");
            for queue in &order {
                command.arg(queue);
            }
            let popped: Option<(String, String)> = match command.arg(1).query(&mut connection) {
                Ok(popped) => popped,
                Err(err) => {
                    eprintln!("airflow-worker: slot {slot} lost the broker: {err}");
                    break;
                }
            };
            let Some((queue, raw)) = popped else {
                continue;
            };
            rotate_to_end(&mut order, &queue);
            if runtime.is_shutting_down() {
                let _ = redis::cmd("RPUSH")
                    .arg(&queue)
                    .arg(&raw)
                    .query::<i64>(&mut connection);
                return;
            }
            handle_frame(&mut bridge, &runtime, &raw);
            if runtime.is_shutting_down() {
                return;
            }
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Kombu's Redis transport serves queues round-robin: the queue just popped goes to the end of
/// this slot's order, so a busy first queue cannot starve the others.
fn rotate_to_end(order: &mut Vec<String>, popped: &str) {
    if let Some(index) = order.iter().position(|queue| queue == popped) {
        let queue = order.remove(index);
        order.push(queue);
    }
}

fn handle_frame(bridge: &mut Bridge, runtime: &WorkerRuntime, raw: &str) {
    let slot = bridge.slot();
    let envelope: serde_json::Value = match serde_json::from_str(raw) {
        Ok(envelope) => envelope,
        Err(err) => {
            eprintln!("airflow-worker: dropping a non-JSON frame: {err}");
            return;
        }
    };
    let workload = match airflow_worker::decode_envelope(&envelope) {
        Ok(workload) => workload,
        Err(err) => {
            eprintln!("airflow-worker: dropping a frame: {err}");
            return;
        }
    };
    let ti = workload.ti.clone();
    println!(
        "airflow-worker: slot {slot} running {}.{} try={}",
        ti.dag_id, ti.task_id, ti.try_number
    );
    let outcome = if runtime.legacy_bridge_required() {
        let payload = match serde_json::to_string(&workload) {
            Ok(payload) => payload,
            Err(err) => {
                eprintln!("airflow-worker: cannot serialise the workload: {err}");
                return;
            }
        };
        bridge.run(&payload)
    } else {
        let payload = match airflow_worker::port::decode_payload(&envelope) {
            Ok(payload) => payload,
            Err(err) => {
                eprintln!("airflow-worker: cannot read the workload payload: {err}");
                return;
            }
        };
        let value: serde_json::Value = match serde_json::from_str(&payload) {
            Ok(value) => value,
            Err(err) => {
                eprintln!("airflow-worker: cannot parse the workload payload: {err}");
                return;
            }
        };
        runtime
            .run_task(&value)
            .map_err(airflow_worker::bridge::BridgeError::Workload)
    };
    match outcome {
        Ok(exit_code) => println!(
            "airflow-worker: slot {slot} {}.{} exited exit_code={exit_code}",
            ti.dag_id, ti.task_id
        ),
        Err(err) => eprintln!(
            "airflow-worker: slot {slot} {}.{} bridge error: {err}",
            ti.dag_id, ti.task_id
        ),
    }
}

fn main() {
    let url = std::env::var("RUST_WORKER_REDIS_URL")
        .unwrap_or_else(|_| "redis://localhost:16379/0".to_string());
    let node = std::env::var("RUST_WORKER_NODENAME").unwrap_or_else(|_| {
        format!(
            "celery@{}",
            std::env::var("HOSTNAME")
                .or_else(|_| std::env::var("HOST"))
                .unwrap_or_else(|_| "localhost".to_string())
        )
    });
    if std::env::args().nth(1).as_deref() == Some("--healthcheck") {
        match airflow_worker::pidbox::check(&url, &node, Duration::from_secs(1)) {
            Ok(()) => {
                println!("{node}: OK");
                return;
            }
            Err(err) => {
                eprintln!("airflow-worker: healthcheck failed: {err}");
                std::process::exit(1);
            }
        }
    }
    let queues = match queues_from_args(&std::env::args().skip(1).collect::<Vec<_>>()) {
        Ok(queues) => queues,
        Err(err) => {
            eprintln!("airflow-worker: {err}");
            std::process::exit(2);
        }
    };
    let configured_default = airflow_config::get("operators", "default_queue");
    let queues = resolve_queues(
        std::env::var("RUST_WORKER_QUEUE").ok().as_deref(),
        queues.as_deref(),
        configured_default.as_deref(),
    );
    let concurrency: usize = std::env::var("RUST_WORKER_CONCURRENCY")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(16);
    let signal_pipe = match airflow_worker::sys::install_shutdown_signal_pipe() {
        Ok(pipe) => Some(pipe),
        Err(err) => {
            eprintln!("airflow-worker: cannot install shutdown signal handlers: {err}");
            None
        }
    };
    airflow_worker::pidbox::spawn(&url, node);
    println!(
        "airflow-worker: {concurrency} slot(s) on {}",
        queues.join(",")
    );
    let bridge_config = BridgeConfig::from_env();
    let runtime = match WorkerRuntime::new(concurrency) {
        Ok(runtime) => Arc::new(runtime),
        Err(err) => {
            eprintln!("airflow-worker: cannot start the worker runtime: {err}");
            std::process::exit(1);
        }
    };
    match runtime.legacy_reason() {
        Some(reason) => println!("airflow-worker: legacy Python bridge selected ({reason})"),
        None => println!("airflow-worker: native Rust task supervisor selected"),
    }
    let shutdown_signal = Arc::new(AtomicI32::new(0));
    let cold_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    if let Some(pipe) = signal_pipe {
        let runtime = Arc::clone(&runtime);
        let shutdown_signal = Arc::clone(&shutdown_signal);
        let cold_started = Arc::clone(&cold_started);
        std::thread::spawn(move || {
            use std::io::Read as _;
            let mut file = std::fs::File::from(pipe);
            let mut byte = [0u8; 1];
            while file.read_exact(&mut byte).is_ok() {
                let signal = i32::from(byte[0]);
                let first = shutdown_signal
                    .compare_exchange(0, signal, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok();
                match shutdown_action(first, signal) {
                    ShutdownAction::Warm => {
                        eprintln!(
                            "airflow-worker: received signal {signal}; warm shutdown, waiting for running tasks (send it again or SIGQUIT to stop them)"
                        );
                        runtime.begin_shutdown();
                    }
                    ShutdownAction::Cold => {
                        eprintln!("airflow-worker: received signal {signal}; cold shutdown");
                        cold_started.store(true, Ordering::Release);
                        runtime.shutdown();
                        std::process::exit(128 + signal);
                    }
                }
            }
        });
    }
    let mut slots = Vec::with_capacity(concurrency);
    for slot in 0..concurrency {
        let url = url.clone();
        let queues = queues.clone();
        let config = bridge_config.clone();
        let runtime = Arc::clone(&runtime);
        slots.push(std::thread::spawn(move || {
            consume(&url, &queues, slot, config, runtime)
        }));
    }
    for slot in slots {
        let _ = slot.join();
    }
    if cold_started.load(Ordering::Acquire) {
        // The signal thread owns the exit status of a cold shutdown (128+signal): the killed
        // slots return early, and main must not race it with an EX_OK exit.
        loop {
            std::thread::park();
        }
    }
    // Only a shutdown signal makes every slot return. A warm shutdown has drained them, so the
    // idle zygotes can stop now and the worker leaves like Celery (EX_OK).
    runtime.shutdown();
}

#[cfg(test)]
mod tests {
    use super::{connection, redact, rotate_to_end};

    #[test]
    fn shutdown_signals_follow_celerys_warm_then_cold_table() {
        use super::{ShutdownAction, shutdown_action};
        assert_eq!(shutdown_action(true, libc::SIGTERM), ShutdownAction::Warm);
        assert_eq!(shutdown_action(true, libc::SIGINT), ShutdownAction::Warm);
        assert_eq!(shutdown_action(true, libc::SIGQUIT), ShutdownAction::Cold);
        assert_eq!(shutdown_action(false, libc::SIGTERM), ShutdownAction::Cold);
        assert_eq!(shutdown_action(false, libc::SIGQUIT), ShutdownAction::Cold);
    }

    /// The queue just served goes to the end so a busy queue cannot starve the others.
    #[test]
    fn the_queue_just_served_goes_to_the_end() {
        let mut order = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        rotate_to_end(&mut order, "a");
        assert_eq!(order, ["b", "c", "a"]);
        rotate_to_end(&mut order, "b");
        assert_eq!(order, ["c", "a", "b"]);
        rotate_to_end(&mut order, "b");
        assert_eq!(order, ["c", "a", "b"]);
    }

    /// The broker URL is a secret when it carries a password; the startup line must not print it.
    #[test]
    fn the_broker_url_is_logged_without_its_password() {
        assert_eq!(
            redact("redis://:s3cret@localhost:16379/0"),
            "redis://:***@localhost:16379/0"
        );
        assert_eq!(
            redact("redis://user:s3cret@host:6379/1"),
            "redis://user:***@host:6379/1"
        );
        assert_eq!(
            redact("redis://localhost:6379/0"),
            "redis://localhost:6379/0"
        );
        assert_eq!(redact("unix:///tmp/redis.sock"), "unix:///tmp/redis.sock");
    }

    /// A broker that is down is a logged error, not a panic that kills the slot thread.
    #[test]
    fn an_unreachable_broker_is_an_error() {
        assert!(connection("redis://127.0.0.1:1/0").is_err());
    }
}
