//! `airflow-worker` W1: consume `execute_workload` from Redis and run it through one long-lived
//! Python bridge per worker slot.
//!
//! The bridge runs inside the worker container as a child process, so the task keeps the
//! container's dags folder, logs volume and network; the Rust process owns the queue and slot.

use std::collections::HashSet;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use airflow_worker::bridge::{Bridge, BridgeConfig, BridgeError};
use airflow_worker::broker;
use airflow_worker::queues::{queues_from_args, resolve_queues};
use airflow_worker::results::ResultWriter;
use airflow_worker::supervisor::{TaskRunError, WorkerRuntime};

/// `redis://user:password@host` with the password masked, for logs: the broker URL is a secret
/// when it carries credentials and the worker prints it at startup.
fn redact(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    // Query passwords are masked first: theirs may hold an `@` that ends no credentials.
    let rest = match rest.split_once('?') {
        Some((base, query)) => {
            let query: Vec<String> = query
                .split('&')
                .map(|pair| match pair.split_once('=') {
                    Some((key, _)) if key.to_ascii_lowercase().contains("password") => {
                        format!("{key}=***")
                    }
                    _ => pair.to_string(),
                })
                .collect();
            format!("{base}?{}", query.join("&"))
        }
        None => rest.to_string(),
    };
    // The last `@` ends the credentials: a password may itself hold `@`, `/` or `?`.
    let (userinfo, rest) = match rest.rsplit_once('@') {
        Some((userinfo, rest)) => (Some(userinfo), rest),
        None => (None, rest.as_str()),
    };
    match userinfo {
        Some(userinfo) => {
            let user = userinfo.split_once(':').map_or("", |(user, _)| user);
            format!("{scheme}://{user}:***@{rest}")
        }
        None => format!("{scheme}://{rest}"),
    }
}

/// Where the broker URL came from, for an error a user must act on: the service override, the
/// environment, `airflow.cfg` or the built-in default.
fn broker_source(override_var: &str) -> String {
    let set = |name: &str| std::env::var(name).is_ok_and(|value| !value.trim().is_empty());
    if set(override_var) {
        return override_var.to_string();
    }
    let mut source = "the default";
    for key in ["broker_url", "broker_url_cmd", "broker_url_secret"] {
        match airflow_config::source("celery", key) {
            Some("environment") => return "the environment".to_string(),
            Some("airflow.cfg") => source = "airflow.cfg [celery] broker_url",
            _ => {}
        }
    }
    source.to_string()
}

fn connection(url: &str) -> Result<redis::Connection, redis::RedisError> {
    broker::connect(
        &airflow_executor::RedisTls::broker_client(url)?,
        broker::SOCKET_TIMEOUT,
    )
}

/// `[celery_broker_transport_options] visibility_timeout`, Airflow's 24 h default.
fn visibility_timeout() -> u64 {
    airflow_config::get("celery_broker_transport_options", "visibility_timeout")
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| *value >= 0.0)
        .map(|value| value as u64)
        .unwrap_or(broker::DEFAULT_VISIBILITY_TIMEOUT_SECS)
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

/// How long a cold shutdown waits, once the tasks are dead, for the slots to report their state
/// and settle their messages.
const COLD_DRAIN: Duration = Duration::from_secs(10);

/// The message each slot holds, from pop to ack or requeue.
type InFlight = Arc<Vec<Mutex<Option<broker::Delivery>>>>;

fn hold(in_flight: &InFlight, slot: usize, delivery: Option<broker::Delivery>) {
    *in_flight[slot]
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = delivery;
}

/// Python workers never read the hold lists, so a stopping worker empties them.
fn release_held(url: &str, queues: &[String]) {
    if let Err(err) =
        connection(url).and_then(|mut connection| broker::release_held(&mut connection, queues))
    {
        eprintln!("airflow-worker: cannot release held messages: {err}");
    }
}

/// Kombu restores its unacked messages when the worker closes: put back what the slots still hold,
/// instead of leaving it for the visibility timeout. Timeouts keep a dead broker from blocking exit.
fn restore_in_flight(url: &str, in_flight: &InFlight) {
    let held: Vec<broker::Delivery> = in_flight
        .iter()
        .filter_map(|slot| slot.lock().unwrap_or_else(PoisonError::into_inner).take())
        .collect();
    if held.is_empty() {
        return;
    }
    let timeout = Duration::from_secs(5);
    let restored = airflow_executor::RedisTls::broker_client(url)
        .and_then(|client| broker::connect(&client, timeout))
        .and_then(|mut connection| {
            for delivery in &held {
                broker::restore_by_tag(&mut connection, &delivery.tag, false, None)?;
            }
            Ok(())
        });
    match restored {
        Ok(()) => eprintln!(
            "airflow-worker: restored {} unacknowledged message(s)",
            held.len()
        ),
        Err(err) => eprintln!("airflow-worker: cannot restore unacknowledged messages: {err}"),
    }
}

/// A panic fails its own delivery and keeps the slot, as Celery does when a pool child is lost
/// (`WorkerLostError`: FAILURE, acked). Returns whether it panicked.
fn contain_panic(
    results: Option<&ResultWriter>,
    task_id: Option<&str>,
    run: impl FnOnce() -> DeliveryOutcome,
) -> (DeliveryOutcome, bool) {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
        Ok(outcome) => (outcome, false),
        Err(_) => {
            let reason = "the task supervisor panicked".to_string();
            (reject(results, task_id, reason), true)
        }
    }
}

/// One consumer slot: `worker_prefetch_multiplier=1` means one in-flight task per slot, so the
/// slot blocks in [`broker::pop`] between tasks (ADR-046, ADR-131) and keeps one warm bridge.
/// Every popped message is tracked in kombu's unacked hash until it is acked, so a crash or a
/// failed start restores instead of losing it.
#[allow(clippy::too_many_arguments)]
fn consume(
    url: &str,
    queues: &[String],
    slot: usize,
    config: BridgeConfig,
    runtime: Arc<WorkerRuntime>,
    visibility_timeout: u64,
    results: Option<ResultWriter>,
    revoked_ids: Arc<Mutex<HashSet<String>>>,
    in_flight: InFlight,
) {
    println!(
        "airflow-worker: slot {slot} consuming {} from {}",
        queues.join(","),
        redact(url)
    );
    // Kombu's Redis transport is round-robin: the queue just served goes to the end of the order,
    // so a busy queue cannot starve the others. Each slot keeps its own order.
    let mut order = queues.to_vec();
    // Idle slots then wait on different queues.
    order.rotate_left(slot % queues.len().max(1));
    let mut bridge = Bridge::new(slot, config.clone());
    let mut pops: u64 = 0;
    // A broker restart must not kill the slot (and, with every slot dead, the process): reconnect
    // and keep consuming instead of panicking out of the thread.
    loop {
        if runtime.is_shutting_down() {
            return;
        }
        let mut connection = match connection(url) {
            Ok(connection) => connection,
            Err(err) => {
                eprintln!(
                    "airflow-worker: slot {slot} cannot reach the broker {} (from {}): {err}",
                    redact(url),
                    broker_source("RUST_WORKER_REDIS_URL")
                );
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
        };
        loop {
            if runtime.is_shutting_down() {
                return;
            }
            // Kombu restores expired unacked messages on every tenth poll loop.
            pops += 1;
            if pops % 10 == 1
                && let Err(err) = broker::restore_visible(&mut connection, visibility_timeout)
            {
                eprintln!("airflow-worker: slot {slot} cannot restore unacked messages: {err}");
            }
            let delivery = match broker::pop(&mut connection, &order) {
                Ok(Some(delivery)) => delivery,
                // The blocking wait covers one queue: wait on the next one.
                Ok(None) => {
                    order.rotate_left(1);
                    continue;
                }
                Err(err) => {
                    eprintln!("airflow-worker: slot {slot} lost the broker: {err}");
                    break;
                }
            };
            rotate_to_end(&mut order, &delivery.queue);
            hold(&in_flight, slot, Some(delivery.clone()));
            if runtime.is_shutting_down() {
                requeue(url, &mut connection, &delivery, None, slot);
                return;
            }
            let revoked = || {
                delivery.task_id.as_deref().is_some_and(|id| {
                    revoked_ids
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .contains(id)
                })
            };
            let (outcome, panicked) =
                contain_panic(results.as_ref(), delivery.task_id.as_deref(), || {
                    handle_frame(&mut bridge, &runtime, &delivery, results.as_ref(), &revoked)
                });
            if panicked {
                // The bridge may be in the middle of a frame.
                bridge = Bridge::new(slot, config.clone());
            }
            match outcome {
                DeliveryOutcome::Ack(reason) => {
                    if let Some(reason) = reason {
                        eprintln!("airflow-worker: slot {slot} discarding the delivery: {reason}");
                    }
                    ack(url, &mut connection, &delivery, slot);
                }
                DeliveryOutcome::Requeue(reason) => {
                    if delivery.requeues >= broker::MAX_REQUEUES {
                        // Celery acks a task that failed `acks_on_failure` times; the failure row
                        // lets the scheduler retry or fail the TI without waiting for its timeout.
                        eprintln!(
                            "airflow-worker: slot {slot} giving up after {} requeues: {reason}",
                            delivery.requeues
                        );
                        if let Some(results) = &results {
                            results.failure(delivery.task_id.as_deref(), &reason);
                        }
                        ack(url, &mut connection, &delivery, slot);
                    } else {
                        eprintln!("airflow-worker: slot {slot} requeueing the delivery: {reason}");
                        requeue(
                            url,
                            &mut connection,
                            &delivery,
                            Some(delivery.requeues + 1),
                            slot,
                        );
                        // Do not hot-loop a message that fails before it can start.
                        std::thread::sleep(Duration::from_secs(1));
                    }
                }
            }
            hold(&in_flight, slot, None);
            if runtime.is_shutting_down() {
                return;
            }
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// `RUST_WORKER_CONCURRENCY` (also set by `celery worker -c`), else `[celery] worker_concurrency`,
/// else Celery's Airflow default of 16. A value that is not a positive number is skipped.
fn resolve_concurrency(override_var: Option<&str>, configured: Option<&str>) -> usize {
    [override_var, configured]
        .into_iter()
        .flatten()
        .find_map(|value| value.trim().parse().ok().filter(|value| *value > 0))
        .unwrap_or(16)
}

/// Kombu's Redis transport serves queues round-robin: the queue just popped goes to the end of
/// this slot's order, so a busy first queue cannot starve the others.
fn rotate_to_end(order: &mut Vec<String>, popped: &str) {
    if let Some(index) = order.iter().position(|queue| queue == popped) {
        let queue = order.remove(index);
        order.push(queue);
    }
}

/// What settling a delivery does with kombu's unacked entry.
enum Settle {
    /// The attempt ended, or the server already owns it: drop the entry.
    Ack,
    /// Put the message back on its queue; `Some` writes the requeue counter into the headers.
    Restore(Option<u32>),
}

/// Settle a delivery on a connection that may have been idle for the whole task: reconnect and
/// retry a few times instead of leaving the message unacked for the visibility timeout.
fn settle(
    url: &str,
    con: &mut redis::Connection,
    delivery: &broker::Delivery,
    action: Settle,
) -> Result<(), redis::RedisError> {
    let mut last = None;
    for _ in 0..3 {
        let result = match action {
            Settle::Ack => broker::ack(con, delivery),
            Settle::Restore(requeues) => broker::restore_by_tag(con, &delivery.tag, true, requeues),
        };
        match result {
            Ok(()) => return Ok(()),
            Err(err) => {
                last = Some(err);
                match connection(url) {
                    Ok(fresh) => *con = fresh,
                    Err(_) => std::thread::sleep(Duration::from_secs(1)),
                }
            }
        }
    }
    Err(last.expect("a failed attempt leaves an error"))
}

fn ack(url: &str, con: &mut redis::Connection, delivery: &broker::Delivery, slot: usize) {
    if let Err(err) = settle(url, con, delivery, Settle::Ack) {
        eprintln!("airflow-worker: slot {slot} cannot ack the delivery: {err}");
    }
}

fn requeue(
    url: &str,
    con: &mut redis::Connection,
    delivery: &broker::Delivery,
    requeues: Option<u32>,
    slot: usize,
) {
    if let Err(err) = settle(url, con, delivery, Settle::Restore(requeues)) {
        eprintln!("airflow-worker: slot {slot} cannot requeue the delivery: {err}");
    }
}

/// What the slot does with the broker message once a workload attempt is over.
enum DeliveryOutcome {
    /// The attempt ended, or the server already owns it (`Ignore`): remove the unacked entry.
    Ack(Option<String>),
    /// The attempt never started: put the message back for another slot or worker.
    Requeue(String),
}

/// An attempt that ended before it could start: record the failure when the Celery task id
/// (the TI's external executor id) is known, then drop the delivery.
fn reject(
    results: Option<&ResultWriter>,
    task_id: Option<&str>,
    reason: String,
) -> DeliveryOutcome {
    if let Some(results) = results {
        results.failure(task_id, &reason);
    }
    DeliveryOutcome::Ack(Some(reason))
}

fn handle_frame(
    bridge: &mut Bridge,
    runtime: &WorkerRuntime,
    delivery: &broker::Delivery,
    results: Option<&ResultWriter>,
    revoked: &dyn Fn() -> bool,
) -> DeliveryOutcome {
    let slot = bridge.slot();
    let task_id = delivery.task_id.as_deref();
    let envelope: serde_json::Value = match serde_json::from_str(&delivery.raw) {
        Ok(envelope) => envelope,
        Err(err) => return reject(results, task_id, format!("non-JSON frame: {err}")),
    };
    let workload = match airflow_worker::decode_envelope(&envelope) {
        Ok(workload) => workload,
        Err(err) => return reject(results, task_id, format!("undecodable frame: {err}")),
    };
    let ti = workload.ti.clone();
    if revoked() {
        return DeliveryOutcome::Ack(Some(format!("{}.{} was revoked", ti.dag_id, ti.task_id)));
    }
    println!(
        "airflow-worker: slot {slot} running {}.{} try={}",
        ti.dag_id, ti.task_id, ti.try_number
    );
    if runtime.legacy_bridge_required() {
        let payload = match serde_json::to_string(&workload) {
            Ok(payload) => payload,
            Err(err) => {
                return reject(
                    results,
                    task_id,
                    format!("cannot serialise the workload: {err}"),
                );
            }
        };
        return match bridge.run(&payload) {
            Ok(exit_code) => {
                if let Some(results) = results {
                    results.success(task_id);
                }
                println!(
                    "airflow-worker: slot {slot} {}.{} exited exit_code={exit_code}",
                    ti.dag_id, ti.task_id
                );
                DeliveryOutcome::Ack(None)
            }
            // The workload itself was rejected: the attempt is over, like a Celery failure.
            Err(BridgeError::Workload(message)) => {
                let reason = format!(
                    "{}.{} bridge rejected the workload: {message}",
                    ti.dag_id, ti.task_id
                );
                if let Some(results) = results {
                    results.failure(task_id, &reason);
                }
                DeliveryOutcome::Ack(Some(reason))
            }
            // The bridge died before it could run the workload: the message can run again.
            Err(err) => DeliveryOutcome::Requeue(format!(
                "{}.{} bridge error: {err}",
                ti.dag_id, ti.task_id
            )),
        };
    }
    let payload = match airflow_worker::port::decode_payload(&envelope) {
        Ok(payload) => payload,
        Err(err) => {
            return reject(
                results,
                task_id,
                format!("cannot read the workload payload: {err}"),
            );
        }
    };
    let value: serde_json::Value = match serde_json::from_str(&payload) {
        Ok(value) => value,
        Err(err) => {
            return reject(
                results,
                task_id,
                format!("cannot parse the workload payload: {err}"),
            );
        }
    };
    let mut on_started = |pid: u32| {
        if let Some(results) = results {
            results.started(task_id, pid);
        }
    };
    match runtime.run_task(&value, &mut on_started, revoked) {
        Ok(exit_code) => {
            // `/state` already ran inside the supervisor: the terminal row comes before the ack.
            if let Some(results) = results {
                results.success(task_id);
            }
            println!(
                "airflow-worker: slot {slot} {}.{} exited exit_code={exit_code}",
                ti.dag_id, ti.task_id
            );
            DeliveryOutcome::Ack(None)
        }
        Err(TaskRunError::Ignore(message)) => {
            DeliveryOutcome::Ack(Some(format!("{}.{}: {message}", ti.dag_id, ti.task_id)))
        }
        Err(TaskRunError::Ack(message)) => {
            let reason = format!("{}.{}: {message}", ti.dag_id, ti.task_id);
            if let Some(results) = results {
                results.failure(task_id, &reason);
            }
            DeliveryOutcome::Ack(Some(reason))
        }
        Err(TaskRunError::Requeue(message)) => {
            DeliveryOutcome::Requeue(format!("{}.{}: {message}", ti.dag_id, ti.task_id))
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if airflow_worker::local::is_local(&args) {
        // The scheduler of a LocalExecutor cleans the checkouts its tasks left behind.
        airflow_worker::cleanup::start(true);
        std::process::exit(airflow_worker::local::run_local(&args));
    }
    if let Err(err) = airflow_executor::RedisTls::install() {
        eprintln!("airflow-worker: {err}");
        std::process::exit(2);
    }
    airflow_executor::keys::set_prefix(
        &airflow_config::get("celery_broker_transport_options", "global_keyprefix")
            .unwrap_or_default(),
    );
    let url = match airflow_config::celery_broker_url(
        "RUST_WORKER_REDIS_URL",
        "redis://localhost:16379/0",
    ) {
        Ok(url) => url,
        Err(err) => {
            eprintln!("airflow-worker: {err}");
            std::process::exit(2);
        }
    };
    let node = std::env::var("RUST_WORKER_NODENAME").unwrap_or_else(|_| {
        let hostname = airflow_config::hostname::get_hostname().unwrap_or_else(|error| {
            eprintln!("airflow-worker: {error}");
            std::process::exit(1);
        });
        format!("celery@{hostname}")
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
    airflow_worker::cleanup::start(false);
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
    let concurrency = resolve_concurrency(
        std::env::var("RUST_WORKER_CONCURRENCY").ok().as_deref(),
        airflow_config::get("celery", "worker_concurrency").as_deref(),
    );
    let signal_pipe = match airflow_worker::sys::install_shutdown_signal_pipe() {
        Ok(pipe) => Some(pipe),
        Err(err) => {
            eprintln!("airflow-worker: cannot install shutdown signal handlers: {err}");
            None
        }
    };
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
    let in_flight: InFlight = Arc::new((0..concurrency).map(|_| Mutex::new(None)).collect());
    let (drained_tx, drained_rx) = std::sync::mpsc::channel::<()>();
    if let Some(pipe) = signal_pipe {
        let url = url.clone();
        let in_flight = Arc::clone(&in_flight);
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
                        // The killed tasks' slots still report their state and ack.
                        if drained_rx.recv_timeout(COLD_DRAIN).is_err() {
                            restore_in_flight(&url, &in_flight);
                        }
                        std::process::exit(128 + signal);
                    }
                }
            }
        });
    }
    let visibility_timeout = visibility_timeout();
    let results = ResultWriter::from_config(&node);
    let revoked_ids = Arc::new(Mutex::new(HashSet::new()));
    airflow_worker::pidbox::spawn(&url, node.clone(), {
        let revoked_ids = Arc::clone(&revoked_ids);
        let results = results.clone();
        move |task_id| {
            let mut ids = revoked_ids.lock().unwrap_or_else(PoisonError::into_inner);
            // Celery bounds its revoked set to 50000 ids.
            if ids.len() >= 50_000 {
                ids.clear();
            }
            ids.insert(task_id.to_string());
            drop(ids);
            println!("airflow-worker: task {task_id} revoked");
            if let Some(results) = &results {
                results.revoked(task_id);
            }
        }
    });
    let mut slots = Vec::with_capacity(concurrency);
    for slot in 0..concurrency {
        let url = url.clone();
        let queues = queues.clone();
        let config = bridge_config.clone();
        let runtime = Arc::clone(&runtime);
        let results = results.clone();
        let revoked_ids = Arc::clone(&revoked_ids);
        let in_flight = Arc::clone(&in_flight);
        slots.push(std::thread::spawn(move || {
            consume(
                &url,
                &queues,
                slot,
                config,
                runtime,
                visibility_timeout,
                results,
                revoked_ids,
                in_flight,
            )
        }));
    }
    for slot in slots {
        let _ = slot.join();
    }
    release_held(&url, &queues);
    if cold_started.load(Ordering::Acquire) {
        // The signal thread owns the exit status of a cold shutdown (128+signal): the killed
        // slots return early, and main must not race it with an EX_OK exit.
        let _ = drained_tx.send(());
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
    #[test]
    fn concurrency_reads_the_override_then_the_configuration() {
        assert_eq!(super::resolve_concurrency(Some("4"), Some("8")), 4);
        assert_eq!(super::resolve_concurrency(None, Some("8")), 8);
        assert_eq!(super::resolve_concurrency(Some("0"), Some("x")), 16);
    }

    use super::{connection, redact, rotate_to_end, settle};

    #[test]
    fn a_panic_fails_the_delivery_and_not_the_slot() {
        use super::{DeliveryOutcome, contain_panic};
        let (outcome, panicked) = contain_panic(None, Some("id"), || panic!("boom"));
        assert!(panicked && matches!(outcome, DeliveryOutcome::Ack(Some(_))));
        let (_, panicked) = contain_panic(None, None, || DeliveryOutcome::Ack(None));
        assert!(!panicked);
    }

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
        assert_eq!(
            redact("redis://:ab/cd@host:6379/0"),
            "redis://:***@host:6379/0"
        );
        assert_eq!(
            redact("redis://host/0?password=secret&db=1"),
            "redis://host/0?password=***&db=1"
        );
        assert_eq!(
            redact("redis://host/0?password=p@ss"),
            "redis://host/0?password=***"
        );
    }

    /// A broker that is down is a logged error, not a panic that kills the slot thread.
    #[test]
    fn an_unreachable_broker_is_an_error() {
        assert!(connection("redis://127.0.0.1:1/0").is_err());
    }

    /// The shutdown path restores a popped delivery without a requeue counter: it must go back on
    /// its queue exactly once, not be acked away.
    #[test]
    #[ignore = "needs a scratch Redis on 16390"]
    fn a_restore_without_a_counter_puts_the_message_back() {
        use airflow_worker::broker::{self, Delivery, UNACKED_KEY};
        const URL: &str = "redis://localhost:16390/4";
        let mut con = connection(URL).expect("connection");
        redis::cmd("FLUSHDB").exec(&mut con).expect("flush");
        let message = serde_json::json!({
            "body": "e30=",
            "properties": {
                "delivery_tag": "shutdown-tag",
                "delivery_info": {"exchange": "", "routing_key": "default"},
            },
            "headers": {},
        });
        let delivery = Delivery::from_message("default", message.to_string());
        broker::track(&mut con, &delivery).expect("track");
        settle(URL, &mut con, &delivery, super::Settle::Restore(None)).expect("restore");
        let queued: i64 = redis::cmd("LLEN")
            .arg("default")
            .query(&mut con)
            .expect("llen");
        assert_eq!(queued, 1, "the message is back on its queue once");
        let unacked: i64 = redis::cmd("HLEN")
            .arg(UNACKED_KEY)
            .query(&mut con)
            .expect("hlen");
        assert_eq!(unacked, 0, "the unacked entry is gone");
    }
}
