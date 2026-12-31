//! Kombu-compatible Redis ack emulation (late ack) for the worker slots.
//!
//! Sources: `kombu/transport/redis.py` `QoS.append/ack/reject/restore_visible/restore_by_tag`,
//! `Channel._do_restore_message/_lookup/_q_for_pri/_brpop_read` and `kombu/transport/virtual/base.py`
//! `_next_delivery_tag` (kombu 5.6.2, shipped in `apache/airflow:3.4.1`). Keys, hash fields and JSON
//! payloads are kombu's own, so a Python Celery worker and this worker can share one broker.

use airflow_executor::keys;
use redis::Connection;
use serde_json::Value;

pub const UNACKED_KEY: &str = "unacked";
pub const UNACKED_INDEX_KEY: &str = "unacked_index";
pub const UNACKED_MUTEX_KEY: &str = "unacked_mutex";
const UNACKED_MUTEX_EXPIRE_MS: u64 = 300_000;
const RESTORE_BATCH: usize = 10;
const SEP: &str = "\x06\x16";
const PRIORITY_STEPS: [i64; 4] = [0, 3, 6, 9];

/// Airflow's default `[celery_broker_transport_options] visibility_timeout`
/// (`default_celery.py:84-94`).
pub const DEFAULT_VISIBILITY_TIMEOUT_SECS: u64 = 86_400;

/// How often a delivery that fails before it can start is put back before it is dropped (and its
/// failure left to the scheduler's queued timeout), like Celery's `acks_on_failure`.
pub const MAX_REQUEUES: u32 = 3;

/// One popped message, tracked in kombu's unacked hash until it is acked or restored.
#[derive(Debug, Clone)]
pub struct Delivery {
    /// `properties.delivery_tag`: kombu mints it at publish time, so a redelivery keeps it.
    pub tag: String,
    /// `headers.id`: the Celery task id, which is the task instance's external executor id.
    pub task_id: Option<String>,
    /// Base queue name, without a priority suffix.
    pub queue: String,
    /// The message JSON exactly as it sat in the queue list.
    pub raw: String,
    pub exchange: String,
    pub routing_key: String,
    /// Times this message was put back because it could not start.
    pub requeues: u32,
}

impl Delivery {
    pub fn from_message(queue: &str, raw: String) -> Self {
        let value: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
        let properties = value.get("properties");
        let tag = properties
            .and_then(|properties| properties.get("delivery_tag"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let task_id = value
            .pointer("/headers/id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let delivery_info = properties.and_then(|properties| properties.get("delivery_info"));
        let exchange = delivery_info
            .and_then(|info| info.get("exchange"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let routing_key = delivery_info
            .and_then(|info| info.get("routing_key"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| base_queue(queue).to_string());
        let requeues = value
            .pointer("/headers/x-rust-requeues")
            .and_then(|count| {
                count
                    .as_u64()
                    .or_else(|| count.as_f64().map(|value| value as u64))
            })
            .unwrap_or(0) as u32;
        Self {
            tag,
            task_id,
            queue: base_queue(queue).to_string(),
            raw,
            exchange,
            routing_key,
            requeues,
        }
    }
}

/// Far above the 1 s a pop blocks for: a reply this late means the connection is dead.
pub const SOCKET_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// A connection that errors instead of hanging on a silent or unreachable broker, so the caller
/// reconnects.
pub fn connect(
    client: &redis::Client,
    timeout: std::time::Duration,
) -> redis::RedisResult<Connection> {
    let connection = client.get_connection_with_timeout(timeout)?;
    connection.set_read_timeout(Some(timeout))?;
    connection.set_write_timeout(Some(timeout))?;
    Ok(connection)
}

/// `_brpop_read`: the queue just served loses its priority suffix.
pub fn base_queue(queue: &str) -> &str {
    queue.rsplit_once(SEP).map_or(queue, |(base, _)| base)
}

/// `Channel._q_for_pri`: the list a message of this priority is consumed from or restored to.
pub fn queue_for_priority(queue: &str, priority: i64) -> String {
    let steps = PRIORITY_STEPS;
    let index = steps
        .iter()
        .position(|step| *step > priority)
        .unwrap_or(steps.len())
        .saturating_sub(1);
    match steps[index] {
        0 => queue.to_string(),
        step => format!("{queue}{SEP}{step}"),
    }
}

/// Seconds since the epoch as kombu stores its ZADD scores.
fn now_score() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64())
        .unwrap_or_default()
}

/// `QoS.append`: remember the message before the task runs so a crash can restore it.
pub fn track(connection: &mut Connection, delivery: &Delivery) -> redis::RedisResult<()> {
    let raw: Value = serde_json::from_str(&delivery.raw).unwrap_or(Value::Null);
    let payload = serde_json::json!([raw, delivery.exchange, delivery.routing_key]);
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("ZADD")
        .arg(keys::prefixed(UNACKED_INDEX_KEY))
        .arg(now_score())
        .arg(&delivery.tag)
        .cmd("HSET")
        .arg(keys::prefixed(UNACKED_KEY))
        .arg(&delivery.tag)
        .arg(payload.to_string())
        .ignore();
    exec(connection, &mut pipe)
}

/// `QoS.ack`: the task ended, so the message is no longer redeliverable.
pub fn ack(connection: &mut Connection, delivery: &Delivery) -> redis::RedisResult<()> {
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("ZREM")
        .arg(keys::prefixed(UNACKED_INDEX_KEY))
        .arg(&delivery.tag)
        .cmd("HDEL")
        .arg(keys::prefixed(UNACKED_KEY))
        .arg(&delivery.tag)
        .ignore();
    exec(connection, &mut pipe)
}

/// Run a MULTI/EXEC pipeline: an aborted transaction (a WATCH fired) answers nil, which
/// `query::<()>` would accept as success and hide a lost track or ack.
fn exec(connection: &mut Connection, pipe: &mut redis::Pipeline) -> redis::RedisResult<()> {
    let value: redis::Value = pipe.query(connection)?;
    if matches!(value, redis::Value::Nil) {
        return Err(redis::RedisError::from((
            redis::ErrorKind::Client,
            "the watched unacked keys changed, so the transaction did not run",
        )));
    }
    Ok(())
}

const RELEASE_MUTEX: &str = r#"
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
end
return 0
"#;

/// `QoS.restore_visible`: put messages older than the visibility timeout back on their queues.
pub fn restore_visible(
    connection: &mut Connection,
    visibility_timeout_secs: u64,
) -> redis::RedisResult<()> {
    let token = uuid::Uuid::new_v4().to_string();
    let acquired: Option<String> = redis::cmd("SET")
        .arg(keys::prefixed(UNACKED_MUTEX_KEY))
        .arg(&token)
        .arg("NX")
        .arg("PX")
        .arg(UNACKED_MUTEX_EXPIRE_MS)
        .query(connection)?;
    if acquired.is_none() {
        return Ok(());
    }
    let result = restore_visible_locked(connection, visibility_timeout_secs);
    let _: i64 = redis::cmd("EVAL")
        .arg(RELEASE_MUTEX)
        .arg(1)
        .arg(keys::prefixed(UNACKED_MUTEX_KEY))
        .arg(&token)
        .query(connection)
        .unwrap_or_default();
    result
}

fn restore_visible_locked(
    connection: &mut Connection,
    visibility_timeout_secs: u64,
) -> redis::RedisResult<()> {
    let ceiling = now_score() - visibility_timeout_secs as f64;
    let tags: Vec<String> = redis::cmd("ZREVRANGEBYSCORE")
        .arg(keys::prefixed(UNACKED_INDEX_KEY))
        .arg(ceiling)
        .arg(0)
        .arg("LIMIT")
        .arg(0)
        .arg(RESTORE_BATCH)
        .query(connection)?;
    for tag in tags {
        // One corrupt entry must not block the others; the entry stays for a later pass.
        if let Err(err) = restore_by_tag(connection, &tag, false, None) {
            eprintln!("airflow-worker: cannot restore unacked message {tag}: {err}");
        }
    }
    Ok(())
}

/// `QoS.restore_by_tag` / `Channel._restore`: WATCH the unacked hash, move the message back.
/// `requeues` is written to the message headers when a delivery is put back because it could
/// not start; a later pop gives up on it after [`MAX_REQUEUES`].
pub fn restore_by_tag(
    connection: &mut Connection,
    tag: &str,
    leftmost: bool,
    requeues: Option<u32>,
) -> redis::RedisResult<()> {
    let unacked = keys::prefixed(UNACKED_KEY);
    redis::transaction(connection, &[unacked.as_str()], |connection, pipe| {
        let payload: Option<String> = redis::cmd("HGET")
            .arg(keys::prefixed(UNACKED_KEY))
            .arg(tag)
            .query(connection)?;
        let Some(payload) = payload else {
            // A stale index entry: drop both indices.
            pipe.cmd("ZREM")
                .arg(keys::prefixed(UNACKED_INDEX_KEY))
                .arg(tag)
                .cmd("HDEL")
                .arg(keys::prefixed(UNACKED_KEY))
                .arg(tag)
                .ignore();
            return pipe.query(connection);
        };
        match queue_restore(connection, pipe, &payload, leftmost, requeues) {
            Ok(()) => {
                pipe.cmd("ZREM")
                    .arg(keys::prefixed(UNACKED_INDEX_KEY))
                    .arg(tag)
                    .cmd("HDEL")
                    .arg(keys::prefixed(UNACKED_KEY))
                    .arg(tag)
                    .ignore();
                pipe.query(connection)
            }
            // Keep the unacked entry (the transaction aborts): the caller reconnects and retries,
            // or a later visibility pass does, instead of losing the message. redis::transaction
            // does not UNWATCH when the closure errors, and this connection is reused.
            Err(err) => {
                let _: redis::RedisResult<()> = redis::cmd("UNWATCH").query(connection);
                Err(err)
            }
        }
    })
}

/// `Channel._do_restore_message`: mark the message redelivered and push it to every bound queue.
fn queue_restore(
    connection: &mut Connection,
    pipe: &mut redis::Pipeline,
    payload: &str,
    leftmost: bool,
    requeues: Option<u32>,
) -> redis::RedisResult<()> {
    let parts: Vec<Value> = serde_json::from_str(payload).map_err(|err| {
        redis::RedisError::from((
            redis::ErrorKind::UnexpectedReturnType,
            "the unacked payload is not a message list",
            err.to_string(),
        ))
    })?;
    let mut raw = parts.first().cloned().unwrap_or(Value::Null);
    let exchange = parts.get(1).and_then(Value::as_str).unwrap_or_default();
    let routing_key = parts.get(2).and_then(Value::as_str).unwrap_or_default();
    if let Some(headers) = raw.get_mut("headers").and_then(Value::as_object_mut) {
        headers.insert("redelivered".to_string(), Value::Bool(true));
        if let Some(requeues) = requeues {
            headers.insert("x-rust-requeues".to_string(), Value::from(requeues));
        }
    }
    if let Some(info) = raw
        .pointer_mut("/properties/delivery_info")
        .and_then(Value::as_object_mut)
    {
        info.insert("redelivered".to_string(), Value::Bool(true));
    }
    let priority = raw
        .pointer("/properties/priority")
        .and_then(|priority| {
            priority
                .as_i64()
                .or_else(|| priority.as_f64().map(|value| value as i64))
        })
        .unwrap_or(0)
        .clamp(0, 9);
    let message = raw.to_string();
    let mut queues = lookup(connection, exchange, routing_key)?;
    if queues.is_empty() {
        eprintln!(
            "airflow-worker: no queue bound to exchange {exchange:?} routing key {routing_key:?}; restoring there"
        );
        queues.push(routing_key.to_string());
    }
    for queue in queues {
        let queue = keys::prefixed(&queue_for_priority(&queue, priority));
        if leftmost {
            pipe.cmd("LPUSH").arg(queue).arg(&message).ignore();
        } else {
            pipe.cmd("RPUSH").arg(queue).arg(&message).ignore();
        }
    }
    Ok(())
}

/// `Channel._lookup` for the exchange types Airflow publishes through: the anonymous exchange
/// routes by routing key, direct matches the key, fanout takes every bound queue.
fn lookup(
    connection: &mut Connection,
    exchange: &str,
    routing_key: &str,
) -> redis::RedisResult<Vec<String>> {
    if exchange.is_empty() {
        return Ok(vec![routing_key.to_string()]);
    }
    let key = keys::prefixed(&format!("_kombu.binding.{exchange}"));
    let entries: Vec<String> = redis::cmd("SMEMBERS").arg(&key).query(connection)?;
    Ok(entries
        .into_iter()
        .filter_map(|entry| {
            let mut fields = entry.split(SEP);
            let bound_key = fields.next().unwrap_or_default();
            let pattern = fields.next().unwrap_or_default();
            let queue = fields.next().unwrap_or_default();
            let matches = bound_key == routing_key
                || (!pattern.is_empty() && pattern_matches(pattern, routing_key));
            matches.then(|| queue.to_string())
        })
        .collect())
}

/// A topic pattern (`*` one word, `#` zero or more) matched against a routing key.
fn pattern_matches(pattern: &str, routing_key: &str) -> bool {
    fn matches(pattern: &[&str], key: &[&str]) -> bool {
        match pattern.split_first() {
            None => key.is_empty(),
            Some((word, rest)) => match *word {
                "#" => (0..=key.len()).any(|skip| matches(rest, &key[skip..])),
                "*" => !key.is_empty() && matches(rest, &key[1..]),
                word => key.first() == Some(&word) && matches(rest, &key[1..]),
            },
        }
    }
    let pattern: Vec<&str> = pattern.split('.').collect();
    let key: Vec<&str> = routing_key.split('.').collect();
    matches(&pattern, &key)
}

/// Where an idle slot's blocking pop puts the message until [`POP_TRACKED`] records it. Python
/// workers never read it: only a Rust worker of the same queue delivers what is left there.
fn hold_list(queue: &str) -> String {
    format!("{queue}{SEP}rust-hold")
}

/// Puts held messages back on their queues, where any worker reads them: a stopping worker must
/// not leave one that only Rust workers can see.
pub fn release_held(connection: &mut Connection, queues: &[String]) -> redis::RedisResult<()> {
    for queue in queues {
        while redis::cmd("RPOPLPUSH")
            .arg(keys::prefixed(&hold_list(queue)))
            .arg(keys::prefixed(queue))
            .query::<Option<String>>(connection)?
            .is_some()
        {}
    }
    Ok(())
}

/// Moves the first waiting message to the unacked hash in one atomic step, in kombu's own format.
/// The message leaves its queue last, so no failure can leave it in neither place. `KEYS`: the
/// queue lists, then `unacked` and `unacked_index`. `ARGV`: the score, a tag for a message without
/// one, then each list's base queue name.
const POP_TRACKED: &str = r#"
local function field(value, name)
    if type(value) == "table" then return value[name] end
end
for i = 1, #KEYS - 2 do
    local raw = redis.call("lindex", KEYS[i], -1)
    if raw then
        local ok, message = pcall(cjson.decode, raw)
        local properties = ok and field(message, "properties") or nil
        local info = field(properties, "delivery_info")
        local tag = field(properties, "delivery_tag")
        local exchange = field(info, "exchange")
        local routing_key = field(info, "routing_key")
        if type(tag) ~= "string" then tag = ARGV[2] end
        if type(exchange) ~= "string" then exchange = "" end
        if type(routing_key) ~= "string" then routing_key = ARGV[i + 2] end
        -- The message is embedded as it is: re-encoding would turn empty objects into arrays.
        local payload = "[" .. (ok and raw or "null") .. "," .. cjson.encode(exchange)
            .. "," .. cjson.encode(routing_key) .. "]"
        redis.call("zadd", KEYS[#KEYS], ARGV[1], tag)
        redis.call("hset", KEYS[#KEYS - 1], tag, payload)
        redis.call("rpop", KEYS[i])
        return {KEYS[i], raw, tag}
    end
end
return false
"#;

fn pop_tracked(
    connection: &mut Connection,
    order: &[String],
) -> redis::RedisResult<Option<Delivery>> {
    // The hold lists first: what is there has already left its queue.
    let queues: Vec<String> = order
        .iter()
        .map(|queue| hold_list(queue))
        .chain(PRIORITY_STEPS.iter().flat_map(|priority| {
            order
                .iter()
                .map(move |queue| queue_for_priority(queue, *priority))
        }))
        .collect();
    let mut command = redis::cmd("EVAL");
    command.arg(POP_TRACKED).arg(queues.len() + 2);
    for queue in &queues {
        command.arg(keys::prefixed(queue));
    }
    command
        .arg(keys::prefixed(UNACKED_KEY))
        .arg(keys::prefixed(UNACKED_INDEX_KEY))
        .arg(now_score())
        .arg(uuid::Uuid::new_v4().to_string());
    for queue in &queues {
        command.arg(base_queue(queue));
    }
    let popped: Option<(String, String, String)> = command.query(connection)?;
    Ok(popped.map(|(queue, raw, tag)| {
        let mut delivery = Delivery::from_message(keys::stripped(&queue), raw);
        delivery.tag = tag;
        delivery
    }))
}

/// One pop from the round-robin queue order, tracked in the unacked hash before it runs. When every
/// queue is empty it waits at most 1 s for a message ([`wait_seconds`]).
///
/// Unlike kombu's `BRPOP` followed by `QoS.append`, no reply lost to a dead connection can lose a
/// message: it is still queued, on the hold list, or already unacked and restored after the
/// visibility timeout.
pub fn pop(connection: &mut Connection, order: &[String]) -> redis::RedisResult<Option<Delivery>> {
    if let Some(delivery) = pop_tracked(connection, order)? {
        return Ok(Some(delivery));
    }
    let Some(queue) = order.last() else {
        return Ok(None);
    };
    // A blocking wait that takes the message, so it competes with a kombu `BRPOP` in turn; a wait
    // that only peeked would always lose to one. It waits on the last queue of the order, which the
    // caller rotates after a timeout; the others are seen when it times out.
    let arrived: Option<String> = redis::cmd("BRPOPLPUSH")
        .arg(keys::prefixed(queue))
        .arg(keys::prefixed(&hold_list(queue)))
        .arg(wait_seconds(uuid::Uuid::new_v4().as_bytes()[0]))
        .query(connection)?;
    match arrived {
        Some(_) => pop_tracked(connection, order),
        None => Ok(None),
    }
}

/// The blocking wait, 0.7 to 1.0 s. Redis serves blocked clients in arrival order, and a Celery
/// worker re-joins that line every 1 s: the same period here would keep one phase for a long time,
/// so that one of two idle workers takes most messages.
fn wait_seconds(random: u8) -> f64 {
    0.7 + 0.3 * f64::from(random) / 255.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delivery(raw: &str) -> Delivery {
        Delivery::from_message("default", raw.to_string())
    }

    #[test]
    fn the_blocking_wait_varies_and_never_passes_one_second() {
        assert_eq!(wait_seconds(0), 0.7);
        assert_eq!(wait_seconds(u8::MAX), 1.0);
        assert!(wait_seconds(1) > wait_seconds(0));
    }

    #[test]
    fn the_base_queue_drops_the_priority_suffix() {
        assert_eq!(base_queue("default"), "default");
        assert_eq!(base_queue("default\x06\x163"), "default");
        assert_eq!(base_queue("a\x06\x16b"), "a");
    }

    #[test]
    fn priorities_map_to_kombus_priority_queues() {
        assert_eq!(queue_for_priority("q", 0), "q");
        assert_eq!(queue_for_priority("q", 2), "q");
        assert_eq!(queue_for_priority("q", 3), "q\x06\x163");
        assert_eq!(queue_for_priority("q", 5), "q\x06\x163");
        assert_eq!(queue_for_priority("q", 6), "q\x06\x166");
        assert_eq!(queue_for_priority("q", 9), "q\x06\x169");
    }

    #[test]
    fn a_message_carries_kombus_delivery_tag_and_routing() {
        let message = serde_json::json!({
            "body": "e30=",
            "properties": {
                "delivery_tag": "tag-1",
                "priority": 0,
                "delivery_info": {"exchange": "", "routing_key": "default"},
            },
            "headers": {"id": "celery-task-id"},
        });
        let delivery = delivery(&message.to_string());
        assert_eq!(delivery.tag, "tag-1");
        assert_eq!(delivery.task_id.as_deref(), Some("celery-task-id"));
        assert_eq!(delivery.queue, "default");
        assert_eq!(delivery.exchange, "");
        assert_eq!(delivery.routing_key, "default");
    }

    #[test]
    fn a_message_without_a_tag_gets_one() {
        let delivery = delivery(&serde_json::json!({"properties": {}}).to_string());
        assert!(!delivery.tag.is_empty());
        assert_eq!(delivery.routing_key, "default");
    }

    #[test]
    #[ignore = "needs a scratch Redis on 16390"]
    fn a_tracked_delivery_is_restored_after_the_visibility_timeout() {
        let mut connection = redis::Client::open("redis://localhost:16390/1")
            .expect("client")
            .get_connection()
            .expect("connection");
        redis::cmd("FLUSHDB").exec(&mut connection).expect("flush");
        let message = serde_json::json!({
            "body": "e30=",
            "properties": {
                "delivery_tag": "tag-1",
                "priority": 0,
                "delivery_info": {"exchange": "", "routing_key": "default"},
            },
            "headers": {},
        });
        let delivery = Delivery::from_message("default", message.to_string());
        track(&mut connection, &delivery).expect("track");
        assert_eq!(
            redis::cmd("HLEN")
                .arg(keys::prefixed(UNACKED_KEY))
                .query::<i64>(&mut connection)
                .expect("hlen"),
            1
        );
        // Not visible before the timeout.
        restore_visible(&mut connection, 3600).expect("restore");
        assert_eq!(
            redis::cmd("LLEN")
                .arg("default")
                .query::<i64>(&mut connection)
                .expect("llen"),
            0
        );
        // Backdate the delivery and restore it.
        redis::cmd("ZADD")
            .arg(keys::prefixed(UNACKED_INDEX_KEY))
            .arg(0)
            .arg("tag-1")
            .exec(&mut connection)
            .expect("backdate");
        restore_visible(&mut connection, 1).expect("restore");
        assert_eq!(
            redis::cmd("HLEN")
                .arg(keys::prefixed(UNACKED_KEY))
                .query::<i64>(&mut connection)
                .expect("hlen"),
            0
        );
        assert_eq!(
            redis::cmd("LLEN")
                .arg("default")
                .query::<i64>(&mut connection)
                .expect("llen"),
            1
        );
        let restored: String = redis::cmd("LINDEX")
            .arg("default")
            .arg(0)
            .query(&mut connection)
            .expect("lindex");
        let restored: Value = serde_json::from_str(&restored).expect("json");
        assert_eq!(restored["properties"]["delivery_info"]["redelivered"], true);
        // Ack removes both indices.
        track(&mut connection, &delivery).expect("track");
        ack(&mut connection, &delivery).expect("ack");
        assert_eq!(
            redis::cmd("HLEN")
                .arg(keys::prefixed(UNACKED_KEY))
                .query::<i64>(&mut connection)
                .expect("hlen"),
            0
        );
        assert_eq!(
            redis::cmd("ZCARD")
                .arg(keys::prefixed(UNACKED_INDEX_KEY))
                .query::<i64>(&mut connection)
                .expect("zcard"),
            0
        );
    }

    #[test]
    #[ignore = "needs a scratch Redis on 16390"]
    fn a_restore_racing_another_writer_never_loses_a_message() {
        const URL: &str = "redis://localhost:16390/2";
        let mut setup = redis::Client::open(URL)
            .expect("client")
            .get_connection()
            .expect("connection");
        redis::cmd("FLUSHDB").exec(&mut setup).expect("flush");
        let count = 20;
        for index in 0..count {
            let message = serde_json::json!({
                "body": "e30=",
                "properties": {
                    "delivery_tag": format!("tag-{index}"),
                    "delivery_info": {"exchange": "", "routing_key": "default"},
                },
                "headers": {},
            });
            let delivery = Delivery::from_message("default", message.to_string());
            track(&mut setup, &delivery).expect("track");
        }
        // Another worker keeps touching the watched unacked hash while we restore.
        let writer = std::thread::spawn(|| {
            let mut con = redis::Client::open(URL)
                .expect("client")
                .get_connection()
                .expect("connection");
            for _ in 0..500 {
                let _: i64 = redis::cmd("HSET")
                    .arg(keys::prefixed(UNACKED_KEY))
                    .arg("other")
                    .arg("x")
                    .query(&mut con)
                    .expect("hset");
                let _: i64 = redis::cmd("HDEL")
                    .arg(keys::prefixed(UNACKED_KEY))
                    .arg("other")
                    .query(&mut con)
                    .expect("hdel");
            }
        });
        let mut restorer = redis::Client::open(URL)
            .expect("client")
            .get_connection()
            .expect("connection");
        for index in 0..count {
            restore_by_tag(&mut restorer, &format!("tag-{index}"), false, None).expect("restore");
        }
        writer.join().expect("writer");
        let queued: Vec<String> = redis::cmd("LRANGE")
            .arg("default")
            .arg(0)
            .arg(-1)
            .query(&mut setup)
            .expect("lrange");
        assert_eq!(queued.len(), count as usize);
        let mut tags: Vec<String> = queued
            .iter()
            .map(|raw| {
                let value: Value = serde_json::from_str(raw).expect("json");
                value["properties"]["delivery_tag"]
                    .as_str()
                    .expect("tag")
                    .to_string()
            })
            .collect();
        tags.sort();
        tags.dedup();
        assert_eq!(tags.len(), count as usize);
        assert_eq!(
            redis::cmd("HLEN")
                .arg(keys::prefixed(UNACKED_KEY))
                .query::<i64>(&mut setup)
                .expect("hlen"),
            0
        );
    }

    #[test]
    fn a_silent_broker_is_an_error_not_a_hang() {
        // Accepts (in the backlog) and never answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("address").port();
        let client = redis::Client::open(format!("redis://127.0.0.1:{port}/1")).expect("client");
        let started = std::time::Instant::now();
        assert!(connect(&client, std::time::Duration::from_millis(200)).is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[test]
    #[ignore = "needs a scratch Redis on 16390"]
    fn a_pop_whose_reply_is_lost_keeps_the_message() {
        use std::io::{Read, Write};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        const URL: &str = "redis://127.0.0.1:16390/6";
        let mut direct = redis::Client::open(URL)
            .expect("client")
            .get_connection()
            .expect("connection");
        redis::cmd("FLUSHDB").exec(&mut direct).expect("flush");
        let message = serde_json::json!({
            "body": "e30=",
            "headers": {},
            "properties": {
                "delivery_tag": "lost-reply",
                "delivery_info": {"exchange": "", "routing_key": "default"},
            },
        })
        .to_string();
        let _: i64 = redis::cmd("LPUSH")
            .arg("default")
            .arg(&message)
            .query(&mut direct)
            .expect("push");

        // A proxy that goes deaf: commands still reach Redis, replies no longer come back.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("address").port();
        let deaf = Arc::new(AtomicBool::new(false));
        let drop_replies = Arc::clone(&deaf);
        std::thread::spawn(move || {
            let (mut client, _) = listener.accept().expect("accept");
            let mut server = std::net::TcpStream::connect("127.0.0.1:16390").expect("redis");
            let mut commands = client.try_clone().expect("clone");
            let mut upstream = server.try_clone().expect("clone");
            std::thread::spawn(move || std::io::copy(&mut commands, &mut upstream));
            let mut buffer = [0; 4096];
            while let Ok(read) = server.read(&mut buffer) {
                if read == 0 {
                    break;
                }
                if !drop_replies.load(Ordering::SeqCst)
                    && client.write_all(&buffer[..read]).is_err()
                {
                    break;
                }
            }
        });
        let proxied = redis::Client::open(format!("redis://127.0.0.1:{port}/6")).expect("client");
        let mut connection =
            connect(&proxied, std::time::Duration::from_millis(500)).expect("connection");
        deaf.store(true, Ordering::SeqCst);
        assert!(pop(&mut connection, &["default".to_string()]).is_err());

        // Not queued any more, but unacked: the visibility timeout brings it back.
        let queued: i64 = redis::cmd("LLEN")
            .arg("default")
            .query(&mut direct)
            .expect("llen");
        assert_eq!(queued, 0);
        let payload: String = redis::cmd("HGET")
            .arg(keys::prefixed(UNACKED_KEY))
            .arg("lost-reply")
            .query(&mut direct)
            .expect("unacked");
        assert!(payload.starts_with(&format!("[{message},")), "{payload}");
        restore_visible(&mut direct, 0).expect("restore");
        let delivery = pop(&mut direct, &["default".to_string()])
            .expect("pop")
            .expect("restored message");
        assert_eq!(delivery.tag, "lost-reply");
        assert!(delivery.raw.contains("\"redelivered\":true"));
    }

    #[test]
    #[ignore = "needs a scratch Redis on 16390"]
    fn an_idle_slot_gets_its_share_next_to_a_blocked_kombu_consumer() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        const URL: &str = "redis://127.0.0.1:16390/7";
        let open = || {
            redis::Client::open(URL)
                .expect("client")
                .get_connection()
                .expect("connection")
        };
        let mut producer = open();
        redis::cmd("FLUSHDB").exec(&mut producer).expect("flush");
        let taken = Arc::new(AtomicUsize::new(0));
        let deadline = Instant::now() + Duration::from_secs(30);
        let running = move |taken: &AtomicUsize| {
            taken.load(Ordering::SeqCst) < 20 && Instant::now() < deadline
        };

        let kombu = std::thread::spawn({
            let (mut connection, taken) = (open(), Arc::clone(&taken));
            move || {
                let mut got = 0;
                while running(&taken) {
                    let popped: Option<(String, String)> = redis::cmd("BRPOP")
                        .arg("default")
                        .arg(1)
                        .query(&mut connection)
                        .expect("brpop");
                    if popped.is_some() {
                        got += 1;
                        taken.fetch_add(1, Ordering::SeqCst);
                    }
                }
                got
            }
        });
        let slot = std::thread::spawn({
            let (mut connection, taken) = (open(), Arc::clone(&taken));
            move || {
                let mut got = 0;
                while running(&taken) {
                    if pop(&mut connection, &["default".to_string()])
                        .expect("pop")
                        .is_some()
                    {
                        got += 1;
                        taken.fetch_add(1, Ordering::SeqCst);
                    }
                }
                got
            }
        });
        std::thread::sleep(Duration::from_millis(300));
        for index in 0..20 {
            let message = serde_json::json!({
                "body": "e30=",
                "headers": {},
                "properties": {"delivery_tag": format!("share-{index}")},
            });
            let _: i64 = redis::cmd("LPUSH")
                .arg("default")
                .arg(message.to_string())
                .query(&mut producer)
                .expect("push");
            std::thread::sleep(Duration::from_millis(50));
        }
        let kombu: i32 = kombu.join().expect("kombu");
        let slot: i32 = slot.join().expect("slot");
        assert_eq!(kombu + slot, 20);
        assert!(slot >= 5, "slot {slot}, kombu {kombu}");
    }

    #[test]
    #[ignore = "needs a scratch Redis on 16390"]
    fn a_held_message_is_delivered_or_released() {
        let mut connection = redis::Client::open("redis://127.0.0.1:16390/8")
            .expect("client")
            .get_connection()
            .expect("connection");
        redis::cmd("FLUSHDB").exec(&mut connection).expect("flush");
        let order = ["default".to_string()];
        let message = r#"{"headers":{},"properties":{"delivery_tag":"held"}}"#;
        let push = |connection: &mut Connection| {
            let _: i64 = redis::cmd("LPUSH")
                .arg(hold_list("default"))
                .arg(message)
                .query(connection)
                .expect("push");
        };

        // As left by a reply lost after the blocking pop: any slot picks it up.
        push(&mut connection);
        let delivery = pop(&mut connection, &order).expect("pop").expect("held");
        assert_eq!(
            (delivery.tag.as_str(), delivery.queue.as_str()),
            ("held", "default")
        );

        // A stopping worker puts it back where Python workers read.
        push(&mut connection);
        release_held(&mut connection, &order).expect("release");
        let queued: Vec<String> = redis::cmd("LRANGE")
            .arg("default")
            .arg(0)
            .arg(-1)
            .query(&mut connection)
            .expect("lrange");
        assert_eq!(queued, [message]);
    }

    #[test]
    fn topic_patterns_match_like_kombu() {
        assert!(pattern_matches("a.*", "a.b"));
        assert!(!pattern_matches("a.*", "a"));
        assert!(pattern_matches("a.#", "a"));
        assert!(pattern_matches("a.#", "a.b.c"));
        assert!(pattern_matches("#", "anything"));
        assert!(!pattern_matches("a.b", "a.c"));
    }

    /// A corrupt entry, as the LAST expired tag, makes restore_by_tag error. The connection is
    /// reused: it must not keep watching `unacked`, or the next track/ack is aborted (nil) and
    /// silently does nothing.
    #[test]
    #[ignore = "needs a scratch Redis on 16390"]
    fn a_failed_restore_releases_the_watch_for_the_next_track_and_ack() {
        const URL: &str = "redis://localhost:16390/3";
        let mut connection = redis::Client::open(URL)
            .expect("client")
            .get_connection()
            .expect("connection");
        let mut writer = redis::Client::open(URL)
            .expect("client")
            .get_connection()
            .expect("connection");
        redis::cmd("FLUSHDB").exec(&mut connection).expect("flush");
        // A restorable tag first, the corrupt one last (higher score sorts first).
        let _: i64 = redis::cmd("HSET")
            .arg(keys::prefixed(UNACKED_KEY))
            .arg("corrupt")
            .arg("not a message list")
            .query(&mut connection)
            .expect("hset");
        let _: i64 = redis::cmd("ZADD")
            .arg(keys::prefixed(UNACKED_INDEX_KEY))
            .arg(now_score() - 100.0)
            .arg("corrupt")
            .query(&mut connection)
            .expect("zadd");
        restore_visible(&mut connection, 1).expect("the restore pass goes on after one error");

        // Another slot changes the watched hash after the failed restore.
        let _: i64 = redis::cmd("HSET")
            .arg(keys::prefixed(UNACKED_KEY))
            .arg("other")
            .arg("x")
            .query(&mut writer)
            .expect("hset");

        let message = serde_json::json!({
            "body": "e30=",
            "properties": {
                "delivery_tag": "watch-tag",
                "delivery_info": {"exchange": "", "routing_key": "default"},
            },
            "headers": {},
        });
        let delivery = Delivery::from_message("default", message.to_string());
        track(&mut connection, &delivery).expect("track is really applied");
        let tracked: bool = redis::cmd("HEXISTS")
            .arg(keys::prefixed(UNACKED_KEY))
            .arg(&delivery.tag)
            .query(&mut connection)
            .expect("hexists");
        assert!(tracked, "track was silently aborted by a leftover WATCH");
        ack(&mut connection, &delivery).expect("ack is really applied");
        let tracked: bool = redis::cmd("HEXISTS")
            .arg(keys::prefixed(UNACKED_KEY))
            .arg(&delivery.tag)
            .query(&mut connection)
            .expect("hexists");
        assert!(!tracked, "ack was silently aborted by a leftover WATCH");
    }
}
