//! `airflow-worker` W2: consume `execute_workload` from Redis and run it through the Python bridge.
//!
//! The bridge runs inside the worker container (`docker exec -i`), so the task keeps the container's
//! dags folder, logs volume and network; the Rust process only owns the queue.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::Duration;

const DEFAULT_QUEUE: &str = "default";
/// One-off container from the worker image, so the task keeps the dags folder, logs volume and env.
const BRIDGE_PREFIX: [&str; 14] = [
    "docker",
    "compose",
    "-p",
    "airflow-original",
    "-f",
    "compose.reference.yaml",
    "run",
    "--rm",
    "-T",
    "--no-deps",
    "-e",
    "USER=default",
    "-e",
    "LOGNAME=default",
];

/// `celery inspect ping` — the compose healthcheck (`compose.reference.yaml:174`) — is a pidbox
/// broadcast on the kombu fanout topic; the reply goes to `<oid>.reply.celery.pidbox`.
/// Only `ping` is answered: `revoke`/`shutdown`/`active_queues` are not (W4 partial).
fn spawn_pidbox(url: &str, node: String) {
    let url = url.to_string();
    std::thread::spawn(move || {
        // A lost connection must not silence the healthcheck for the process's lifetime.
        loop {
            if let Err(err) = pidbox_loop(&url, &node) {
                eprintln!("airflow-worker: pidbox reconnecting: {err}");
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    });
}

fn pidbox_loop(url: &str, node: &str) -> Result<(), Box<dyn std::error::Error>> {
    let client = redis::Client::open(url)?;
    let db = client.get_connection_info().redis_settings().db();
    let mut subscriber = client.get_connection()?;
    let mut publisher = client.get_connection()?;
    let mut pubsub = subscriber.as_pubsub();
    let topic = format!("/{db}.celery.pidbox");
    pubsub.psubscribe(&topic)?;
    println!("airflow-worker: pidbox listening on {topic} as {node}");
    let mut clock = 0u64;
    loop {
        let message = pubsub.get_message()?;
        let payload: String = message.get_payload()?;
        clock += 1;
        if let Err(err) = answer(&mut publisher, &payload, node, clock) {
            eprintln!("airflow-worker: pidbox message ignored: {err}");
        }
    }
}

fn answer(
    publisher: &mut redis::Connection,
    payload: &str,
    node: &str,
    clock: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let envelope: Value = serde_json::from_str(payload)?;
    let body = envelope
        .get("body")
        .and_then(Value::as_str)
        .ok_or("no body")?;
    let request: Value = serde_json::from_slice(&STANDARD.decode(body)?)?;
    if request.get("method").and_then(Value::as_str) != Some("ping") {
        return Ok(());
    }
    // `destination` is null for a broadcast and a list for `-d`; only answer when we are named.
    if let Some(destinations) = request.get("destination").and_then(Value::as_array)
        && !destinations
            .iter()
            .any(|value| value.as_str() == Some(node))
    {
        return Ok(());
    }
    let reply_to = request.get("reply_to").ok_or("no reply_to")?;
    let exchange = reply_to
        .get("exchange")
        .and_then(Value::as_str)
        .ok_or("no reply exchange")?;
    let routing_key = reply_to
        .get("routing_key")
        .and_then(Value::as_str)
        .ok_or("no reply routing key")?;
    let ticket = request.get("ticket").and_then(Value::as_str).unwrap_or("");
    let body = STANDARD.encode(serde_json::to_vec(&json!({ node: { "ok": "pong" } }))?);
    let reply = json!({
        "body": body,
        "content-encoding": "utf-8",
        "content-type": "application/json",
        "headers": { "ticket": ticket, "clock": clock },
        "properties": {
            "delivery_mode": 1,
            "delivery_info": { "exchange": exchange, "routing_key": routing_key },
            "priority": 0,
            "body_encoding": "base64",
            "delivery_tag": format!("{}-{}", std::process::id(), clock),
        },
    });
    let queue = format!("{routing_key}.{exchange}");
    let _: i64 = redis::cmd("LPUSH")
        .arg(&queue)
        .arg(reply.to_string())
        .query(publisher)?;
    Ok(())
}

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
/// slot blocks in `BRPOP` between tasks (ADR-046).
fn consume(url: &str, queue: &str, slot: usize) {
    println!(
        "airflow-worker: slot {slot} consuming {queue} from {}",
        redact(url)
    );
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
            let popped: Option<(String, String)> = match redis::cmd("BRPOP")
                .arg(queue)
                .arg(1)
                .query(&mut connection)
            {
                Ok(popped) => popped,
                Err(err) => {
                    eprintln!("airflow-worker: slot {slot} lost the broker: {err}");
                    break;
                }
            };
            let Some((_, raw)) = popped else {
                continue;
            };
            handle_frame(slot, &raw);
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

fn handle_frame(slot: usize, raw: &str) {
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
    // The supervisor inside the bridge talks to the Execution API; point it at the native one
    // without editing the compose file.
    let execution_url = std::env::var("RUST_WORKER_EXECUTION_URL")
        .unwrap_or_else(|_| "http://airflow-apiserver:8080/execution/".to_string());
    // `RUST_WORKER_PYTHON` runs the bridge in this process's namespace (the worker is already
    // inside the image); otherwise the harness starts a one-off container so a host worker can
    // still reach the image's interpreter, dags and logs.
    let python = std::env::var("RUST_WORKER_PYTHON").ok();
    if let Some(python) = &python {
        let spawned = Command::new(python)
            .args(["-c", include_str!("../../../../scripts/worker_bridge.py")])
            .env("AIRFLOW__CORE__EXECUTION_API_SERVER_URL", &execution_url)
            .stdin(Stdio::piped())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn();
        if let Ok(mut child) = spawned {
            if let Some(stdin) = child.stdin.as_mut()
                && let Err(err) = stdin.write_all(payload.as_bytes())
            {
                eprintln!("airflow-worker: cannot feed the bridge: {err}");
            }
            let status = child.wait();
            println!(
                "airflow-worker: slot {slot} {}.{} exited {status:?}",
                ti.dag_id, ti.task_id
            );
            return;
        }
        eprintln!("airflow-worker: cannot start {python}; falling back to the container bridge");
    }
    let mut child = match Command::new(BRIDGE_PREFIX[0])
        .args(&BRIDGE_PREFIX[1..])
        .arg("-e")
        .arg(format!(
            "AIRFLOW__CORE__EXECUTION_API_SERVER_URL={execution_url}"
        ))
        .args(["--entrypoint", "python", "airflow-worker", "-c"])
        .arg(include_str!("../../../../scripts/worker_bridge.py"))
        .stdin(Stdio::piped())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
    {
        Ok(child) => child,
        Err(err) => {
            eprintln!("airflow-worker: cannot start the bridge: {err}");
            return;
        }
    };
    if let Some(stdin) = child.stdin.as_mut()
        && let Err(err) = stdin.write_all(payload.as_bytes())
    {
        eprintln!("airflow-worker: cannot feed the bridge: {err}");
    }
    let status = child.wait();
    println!(
        "airflow-worker: slot {slot} {}.{} exited {status:?}",
        ti.dag_id, ti.task_id
    );
}

fn main() {
    let url = std::env::var("RUST_WORKER_REDIS_URL")
        .unwrap_or_else(|_| "redis://localhost:16379/0".to_string());
    let queue = std::env::var("RUST_WORKER_QUEUE").unwrap_or_else(|_| DEFAULT_QUEUE.to_string());
    let concurrency: usize = std::env::var("RUST_WORKER_CONCURRENCY")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(16);
    let node = std::env::var("RUST_WORKER_NODENAME").unwrap_or_else(|_| {
        format!(
            "celery@{}",
            std::env::var("HOSTNAME")
                .or_else(|_| std::env::var("HOST"))
                .unwrap_or_else(|_| "localhost".to_string())
        )
    });
    spawn_pidbox(&url, node);
    println!("airflow-worker: {concurrency} slot(s) on {queue}");
    let mut slots = Vec::with_capacity(concurrency);
    for slot in 0..concurrency {
        let url = url.clone();
        let queue = queue.clone();
        slots.push(std::thread::spawn(move || consume(&url, &queue, slot)));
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
