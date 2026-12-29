//! Celery pidbox over Redis: the worker answers `ping` and the healthcheck sends one.
//!
//! `celery inspect ping` is a kombu pidbox broadcast on the `/<db>.celery.pidbox` fanout topic;
//! replies go to `<oid>.reply.celery.pidbox`. `ping` is answered and `revoke` is applied (without
//! `terminate`); `shutdown`/`active_queues` are not (W4 partial).

use crate::broker;
use airflow_executor::{RedisTls, keys};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::error::Error;
use std::time::{Duration, Instant};

const REPLY_EXCHANGE: &str = "reply.celery.pidbox";
const BINDING_SEPARATOR: &str = "\x06\x16";
const POLL_INTERVAL: Duration = Duration::from_millis(20);

type BoxError = Box<dyn Error>;

/// Spawns the pidbox listener thread; a lost connection must not silence the healthcheck.
pub fn spawn(url: &str, node: String, on_revoke: impl Fn(&str) + Send + 'static) {
    let url = url.to_string();
    std::thread::spawn(move || {
        loop {
            if let Err(err) = listen(&url, &node, &on_revoke) {
                eprintln!("airflow-worker: pidbox reconnecting: {err}");
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    });
}

fn pidbox_topic(client: &redis::Client) -> String {
    let db = client.get_connection_info().redis_settings().db();
    keys::prefixed(&format!("/{db}.celery.pidbox"))
}

fn listen(url: &str, node: &str, on_revoke: &dyn Fn(&str)) -> Result<(), BoxError> {
    let client = RedisTls::broker_client(url)?;
    let topic = pidbox_topic(&client);
    // The subscriber waits for messages without a read timeout: it only bounds the connect.
    let mut subscriber = client.get_connection_with_timeout(broker::SOCKET_TIMEOUT)?;
    let mut publisher = broker::connect(&client, broker::SOCKET_TIMEOUT)?;
    let mut pubsub = subscriber.as_pubsub();
    pubsub.psubscribe(&topic)?;
    println!("airflow-worker: pidbox listening on {topic} as {node}");
    let mut clock = 0u64;
    loop {
        let message = pubsub.get_message()?;
        let payload: String = message.get_payload()?;
        clock += 1;
        if let Err(err) = answer(&mut publisher, &payload, node, clock, on_revoke) {
            eprintln!("airflow-worker: pidbox message ignored: {err}");
        }
    }
}

fn parse_envelope(payload: &str) -> Result<Value, BoxError> {
    Ok(serde_json::from_str(payload)?)
}

fn encode_body(value: &Value) -> Result<String, BoxError> {
    Ok(STANDARD.encode(serde_json::to_vec(value)?))
}

fn decode_body(envelope: &Value) -> Result<Value, BoxError> {
    let body = envelope
        .get("body")
        .and_then(Value::as_str)
        .ok_or("no body")?;
    Ok(serde_json::from_slice(&STANDARD.decode(body)?)?)
}

fn reply_envelope(
    node: &str,
    ticket: &str,
    clock: u64,
    exchange: &str,
    routing_key: &str,
    delivery_tag: String,
) -> Result<Value, BoxError> {
    Ok(json!({
        "body": encode_body(&json!({ node: { "ok": "pong" } }))?,
        "content-encoding": "utf-8",
        "content-type": "application/json",
        "headers": { "ticket": ticket, "clock": clock },
        "properties": {
            "delivery_mode": 1,
            "delivery_info": { "exchange": exchange, "routing_key": routing_key },
            "priority": 0,
            "body_encoding": "base64",
            "delivery_tag": delivery_tag,
        },
    }))
}

fn answer(
    publisher: &mut redis::Connection,
    payload: &str,
    node: &str,
    clock: u64,
    on_revoke: &dyn Fn(&str),
) -> Result<(), BoxError> {
    let envelope = parse_envelope(payload)?;
    let request = decode_body(&envelope)?;
    let method = request.get("method").and_then(Value::as_str);
    if !matches!(method, Some("ping" | "revoke")) {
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
    if method == Some("revoke") {
        // Celery takes one id or a list.
        let ids = &request["arguments"]["task_id"];
        for id in ids
            .as_array()
            .map_or(std::slice::from_ref(ids), Vec::as_slice)
        {
            if let Some(id) = id.as_str() {
                on_revoke(id);
            }
        }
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
    let delivery_tag = format!("{}-{}", std::process::id(), clock);
    let reply =
        reply_envelope(node, ticket, clock, exchange, routing_key, delivery_tag)?.to_string();
    let queue = keys::prefixed(&format!("{routing_key}.{exchange}"));
    let _: i64 = redis::cmd("LPUSH")
        .arg(&queue)
        .arg(reply)
        .query(publisher)?;
    Ok(())
}

fn reply_queue(oid: &str) -> (String, String, String) {
    let queue = format!("{oid}.{REPLY_EXCHANGE}");
    let binding_key = keys::prefixed(&format!("_kombu.binding.{REPLY_EXCHANGE}"));
    // kombu reads the queue name from the binding member and prefixes it itself on LPUSH.
    let member = format!("{oid}{BINDING_SEPARATOR}{BINDING_SEPARATOR}{queue}");
    (keys::prefixed(&queue), binding_key, member)
}

fn ping_envelope(node: &str, oid: &str, ticket: &str) -> Result<Value, BoxError> {
    let request = json!({
        "method": "ping",
        "arguments": {},
        "destination": [node],
        "pattern": null,
        "matcher": null,
        "ticket": ticket,
        "reply_to": { "exchange": REPLY_EXCHANGE, "routing_key": oid },
    });
    Ok(json!({
        "body": encode_body(&request)?,
        "content-encoding": "utf-8",
        "content-type": "application/json",
        "headers": { "clock": 1, "expires": 0 },
        "properties": {
            "delivery_mode": 1,
            "delivery_info": { "exchange": "celery.pidbox", "routing_key": "" },
            "priority": 0,
            "body_encoding": "base64",
            "delivery_tag": ticket,
        },
    }))
}

fn is_pong(payload: &str, ticket: &str, node: &str) -> Result<bool, BoxError> {
    let envelope = parse_envelope(payload)?;
    if let Some(reply_ticket) = envelope.pointer("/headers/ticket").and_then(Value::as_str)
        && reply_ticket != ticket
    {
        return Ok(false);
    }
    let body = decode_body(&envelope)?;
    Ok(body
        .get(node)
        .and_then(|reply| reply.get("ok"))
        .and_then(Value::as_str)
        == Some("pong"))
}

fn ping_once(
    connection: &mut redis::Connection,
    topic: &str,
    node: &str,
    oid: &str,
    ticket: &str,
    queue: &str,
    timeout: Duration,
) -> Result<(), BoxError> {
    let envelope = ping_envelope(node, oid, ticket)?;
    let _: i64 = redis::cmd("PUBLISH")
        .arg(topic)
        .arg(envelope.to_string())
        .query(connection)?;
    let deadline = Instant::now() + timeout;
    loop {
        let reply: Option<String> = redis::cmd("LPOP").arg(queue).query(connection)?;
        if let Some(payload) = reply
            && is_pong(&payload, ticket, node)?
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("no pong from {node} within {timeout:?}").into());
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

fn cleanup(
    client: &redis::Client,
    binding_key: &str,
    member: &str,
    queue: &str,
) -> Result<(), BoxError> {
    let mut connection = broker::connect(client, broker::SOCKET_TIMEOUT)?;
    let _: i64 = redis::cmd("SREM")
        .arg(binding_key)
        .arg(member)
        .query(&mut connection)?;
    let _: i64 = redis::cmd("DEL").arg(queue).query(&mut connection)?;
    Ok(())
}

/// Sends a directed pidbox `ping` and waits for the matching `pong` reply. The temporary reply
/// binding and list are removed on every exit path, including timeout.
pub fn check(url: &str, node: &str, timeout: Duration) -> Result<(), BoxError> {
    let client = RedisTls::broker_client(url)?;
    let mut connection = broker::connect(&client, broker::SOCKET_TIMEOUT)?;
    let topic = pidbox_topic(&client);
    let ticket = uuid::Uuid::new_v4().to_string();
    let oid = uuid::Uuid::new_v4().to_string();
    let (queue, binding_key, member) = reply_queue(&oid);
    // The binding lets a Python Celery worker route the reply through the direct exchange; the
    // Rust worker pushes straight to the same list.
    let _: i64 = redis::cmd("SADD")
        .arg(&binding_key)
        .arg(&member)
        .query(&mut connection)?;
    let result = ping_once(
        &mut connection,
        &topic,
        node,
        &oid,
        &ticket,
        &queue,
        timeout,
    );
    let cleanup = cleanup(&client, &binding_key, &member, &queue);
    match (result, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(err), _) => Err(err),
        (Ok(()), Err(err)) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reply_queue_member_keeps_the_queue_name_unprefixed() {
        // kombu reads the queue name from the binding member and prefixes it itself on LPUSH.
        let (queue, binding_key, member) = reply_queue("oid-1");
        let unprefixed_queue = format!("oid-1.{REPLY_EXCHANGE}");
        let unprefixed_binding_key = format!("_kombu.binding.{REPLY_EXCHANGE}");
        assert!(queue.ends_with(&unprefixed_queue));
        assert!(binding_key.ends_with(&unprefixed_binding_key));
        assert_eq!(
            member,
            format!("oid-1{BINDING_SEPARATOR}{BINDING_SEPARATOR}{unprefixed_queue}")
        );
    }

    #[test]
    fn the_ping_envelope_is_a_directed_kombu_pidbox_request() {
        let envelope = ping_envelope("celery@worker", "oid-1", "ticket-1").unwrap();
        assert_eq!(envelope["content-type"], "application/json");
        assert_eq!(
            envelope["properties"]["delivery_info"]["exchange"],
            "celery.pidbox"
        );
        assert_eq!(envelope["properties"]["delivery_info"]["routing_key"], "");
        assert_eq!(envelope["properties"]["body_encoding"], "base64");
        let request = decode_body(&envelope).unwrap();
        assert_eq!(request["method"], "ping");
        assert_eq!(request["arguments"], json!({}));
        assert_eq!(request["destination"], json!(["celery@worker"]));
        assert_eq!(request["ticket"], "ticket-1");
        assert_eq!(
            request["reply_to"],
            json!({"exchange": REPLY_EXCHANGE, "routing_key": "oid-1"})
        );
    }

    #[test]
    fn only_the_directed_node_pong_matches_the_ticket() {
        let reply = reply_envelope(
            "celery@worker",
            "ticket-1",
            2,
            REPLY_EXCHANGE,
            "oid-1",
            "1-2".to_string(),
        )
        .unwrap()
        .to_string();
        assert!(is_pong(&reply, "ticket-1", "celery@worker").unwrap());
        assert!(!is_pong(&reply, "ticket-1", "celery@other").unwrap());
        assert!(!is_pong(&reply, "ticket-2", "celery@worker").unwrap());
    }

    #[test]
    fn the_reply_binding_uses_the_kombu_direct_exchange_format() {
        let (queue, binding_key, member) = reply_queue("oid-1");
        assert_eq!(queue, "oid-1.reply.celery.pidbox");
        assert_eq!(binding_key, "_kombu.binding.reply.celery.pidbox");
        assert_eq!(member, "oid-1\x06\x16\x06\x16oid-1.reply.celery.pidbox");
    }
}
