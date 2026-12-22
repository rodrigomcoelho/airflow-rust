//! `airflow-worker` W1: consume `execute_workload` from Redis and run it through one long-lived
//! Python bridge per worker slot.
//!
//! The bridge runs inside the worker container as a child process, so the task keeps the
//! container's dags folder, logs volume and network; the Rust process owns the queue and slot.

use std::time::Duration;

use airflow_worker::bridge::{Bridge, BridgeConfig};
use airflow_worker::queues::{queues_from_args, resolve_queues};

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

/// One consumer slot: `worker_prefetch_multiplier=1` means one in-flight task per slot, so the
/// slot blocks in `BRPOP` between tasks (ADR-046) and keeps one warm bridge across that lifetime.
fn consume(url: &str, queues: &[String], slot: usize, config: BridgeConfig) {
    println!(
        "airflow-worker: slot {slot} consuming {} from {}",
        queues.join(","),
        redact(url)
    );
    let mut bridge = Bridge::new(slot, config);
    // A broker restart must not kill the slot (and, with every slot dead, the process): reconnect
    // and keep consuming instead of panicking out of the thread.
    loop {
        let mut connection = match connection(url) {
            Ok(connection) => connection,
            Err(err) => {
                eprintln!("airflow-worker: slot {slot} cannot reach the broker: {err}");
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
        };
        loop {
            let mut command = redis::cmd("BRPOP");
            for queue in queues {
                command.arg(queue);
            }
            let popped: Option<(String, String)> = match command.arg(1).query(&mut connection) {
                Ok(popped) => popped,
                Err(err) => {
                    eprintln!("airflow-worker: slot {slot} lost the broker: {err}");
                    break;
                }
            };
            let Some((_, raw)) = popped else {
                continue;
            };
            handle_frame(&mut bridge, &raw);
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

fn handle_frame(bridge: &mut Bridge, raw: &str) {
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
    let payload = match serde_json::to_string(&workload) {
        Ok(payload) => payload,
        Err(err) => {
            eprintln!("airflow-worker: cannot serialise the workload: {err}");
            return;
        }
    };
    match bridge.run(&payload) {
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
    airflow_worker::pidbox::spawn(&url, node);
    println!(
        "airflow-worker: {concurrency} slot(s) on {}",
        queues.join(",")
    );
    let bridge_config = BridgeConfig::from_env();
    let mut slots = Vec::with_capacity(concurrency);
    for slot in 0..concurrency {
        let url = url.clone();
        let queues = queues.clone();
        let config = bridge_config.clone();
        slots.push(std::thread::spawn(move || {
            consume(&url, &queues, slot, config)
        }));
    }
    for slot in slots {
        let _ = slot.join();
    }
}

#[cfg(test)]
mod tests {
    use super::{connection, redact};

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
