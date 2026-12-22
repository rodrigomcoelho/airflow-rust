//! W3C trace carriers written to `dag_run.context_carrier` and `task_instance.context_carrier`.
//!
//! Sources: `airflow/_shared/observability/traces/__init__.py:66-170`
//! (`new_dagrun_trace_carrier`, `new_task_run_carrier`) and `models/dagrun.py:212-260`
//! (`trace_sampled_override`, `parent_trace_context`). Columns use `ExtendedJSON`
//! (`utils/sqlalchemy.py:353-378`), so the JSONB value is the serde-wrapped dict.

use serde_json::{Map, Value, json};

const TASK_SPAN_DETAIL_LEVEL_KEY: &str = "airflow/task_span_detail_level";
const TRACE_SAMPLED_KEY: &str = "airflow/trace_sampled";
const PARENT_TRACE_CONTEXT_KEY: &str = "airflow/dagrun_parent_trace_context";

/// The stored JSONB form of a carrier dict (`ExtendedJSON` -> `BaseSerialization.serialize`).
pub(crate) fn encode_carrier(carrier: &Value) -> Value {
    json!({ "__var": carrier, "__type": "dict" })
}

/// The plain carrier dict from a stored JSONB value (accepts the serde wrapper or a bare dict).
pub(crate) fn decode_carrier(stored: Option<&Value>) -> Value {
    match stored {
        Some(Value::Object(map)) => map
            .get("__var")
            .filter(|value| value.is_object())
            .cloned()
            .unwrap_or_else(|| Value::Object(map.clone())),
        _ => json!({}),
    }
}

fn random_hex(len: usize) -> String {
    let mut out = String::with_capacity(len);
    while out.len() < len {
        let value = uuid::Uuid::new_v4().simple().to_string();
        out.push_str(&value[..len.min(32)]);
        if out.len() >= len {
            break;
        }
    }
    out.truncate(len);
    out
}

fn python_int(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Bool(flag) => Some(i64::from(*flag)),
        Value::Number(number) => number
            .as_i64()
            .or_else(|| number.as_f64().map(|float| float.trunc() as i64)),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn is_lower_hex(text: &str, len: usize) -> bool {
    text.len() == len
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Clone, Debug)]
struct TraceParent {
    trace_id: String,
    span_id: String,
    flags: String,
}

/// W3C `traceparent` parse: version-traceid-spanid-flags, all nonzero ids, version != ff.
fn parse_traceparent(raw: &str) -> Option<TraceParent> {
    let lower = raw.trim().to_ascii_lowercase();
    let mut parts = lower.split('-');
    let version = parts.next()?;
    if !is_lower_hex(version, 2) || version == "ff" {
        return None;
    }
    let trace_id = parts.next()?;
    let span_id = parts.next()?;
    let flags = parts.next()?;
    if version == "00" && parts.next().is_some() {
        return None;
    }
    if !is_lower_hex(trace_id, 32)
        || !is_lower_hex(span_id, 16)
        || !is_lower_hex(flags, 2)
        || trace_id.bytes().all(|byte| byte == b'0')
        || span_id.bytes().all(|byte| byte == b'0')
    {
        return None;
    }
    Some(TraceParent {
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        flags: flags.to_string(),
    })
}

/// W3C `tracestate` keys are `[a-z][_0-9a-z\-*/]{0,255}`; values exclude `,` and `=`.
fn valid_tracestate_entry(entry: &str) -> Option<(&str, &str)> {
    let (key, value) = entry.split_once('=')?;
    let bytes = key.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 256
        || !bytes[0].is_ascii_lowercase()
        || !bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'_' | b'-' | b'*' | b'/')
        })
        || value.contains(['=', ','])
    {
        return None;
    }
    Some((key, value))
}

fn parse_tracestate(raw: Option<&str>) -> Vec<(String, String)> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    raw.split(',')
        .filter_map(|entry| valid_tracestate_entry(entry.trim()))
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .take(32)
        .collect()
}

/// `TraceState.update(key, value)` replaces a duplicate key and prepends the new entry.
fn update_tracestate(
    entries: Vec<(String, String)>,
    key: &str,
    value: &str,
) -> Vec<(String, String)> {
    let mut next = vec![(key.to_string(), value.to_string())];
    next.extend(entries.into_iter().filter(|(existing, _)| existing != key));
    next.truncate(32);
    next
}

fn tracestate_header(entries: &[(String, String)]) -> Option<String> {
    if entries.is_empty() {
        return None;
    }
    Some(
        entries
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(","),
    )
}

fn carrier_value(trace_id: &str, span_id: &str, flags: &str, tracestate: &str) -> Value {
    let mut carrier = Map::new();
    carrier.insert(
        "traceparent".into(),
        json!(format!("00-{trace_id}-{span_id}-{flags}")),
    );
    if !tracestate.is_empty() {
        carrier.insert("tracestate".into(), json!(tracestate));
    }
    Value::Object(carrier)
}

/// `new_dagrun_trace_carrier`: run conf keys drive detail-level tracestate, forced sampling and a
/// valid external parent trace. Without an OTel tracer provider the sampler decision is false.
pub(crate) fn new_dagrun_trace_carrier(conf: &Value) -> Value {
    let conf_map = conf.as_object();
    let get = |key: &str| conf_map.and_then(|map| map.get(key));

    let detail = python_int(get(TASK_SPAN_DETAIL_LEVEL_KEY)).filter(|level| *level != 0);
    let force_sampled = match get(TRACE_SAMPLED_KEY) {
        Some(Value::Bool(flag)) => Some(*flag),
        _ => None,
    };
    let parent = match get(PARENT_TRACE_CONTEXT_KEY) {
        Some(Value::String(traceparent)) => Some((traceparent.as_str(), None)),
        Some(Value::Object(map)) => map
            .get("traceparent")
            .and_then(Value::as_str)
            .map(|traceparent| (traceparent, map.get("tracestate").and_then(Value::as_str))),
        _ => None,
    };
    let parsed_parent = parent.and_then(|(traceparent, tracestate)| {
        parse_traceparent(traceparent).map(|parsed| (parsed, tracestate))
    });

    let trace_id = parsed_parent
        .as_ref()
        .map(|(parent, _)| parent.trace_id.clone())
        .unwrap_or_else(|| random_hex(32));
    let span_id = random_hex(16);
    let sampled = force_sampled.unwrap_or(false);
    let flags = if sampled { "01" } else { "00" };
    let mut state = parse_tracestate(parsed_parent.as_ref().and_then(|(_, raw)| *raw));
    if let Some(level) = detail {
        state = update_tracestate(state, TASK_SPAN_DETAIL_LEVEL_KEY, &level.to_string());
    }
    let header = tracestate_header(&state).unwrap_or_default();
    carrier_value(&trace_id, &span_id, flags, &header)
}

/// `new_task_run_carrier`: with Airflow's default no-op tracer, a valid run carrier is propagated
/// unchanged (same template/span/flags/tracestate); an absent or invalid one yields an empty dict.
pub(crate) fn new_task_run_carrier(run_carrier: Option<&Value>) -> Value {
    let carrier = decode_carrier(run_carrier);
    let Some(map) = carrier.as_object() else {
        return json!({});
    };
    let Some(raw_traceparent) = map.get("traceparent").and_then(Value::as_str) else {
        return json!({});
    };
    let Some(parent) = parse_traceparent(raw_traceparent) else {
        return json!({});
    };
    let state = parse_tracestate(map.get("tracestate").and_then(Value::as_str));
    let header = tracestate_header(&state).unwrap_or_default();
    carrier_value(&parent.trace_id, &parent.span_id, &parent.flags, &header)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dagrun_carrier_follows_the_run_conf() {
        let plain = new_dagrun_trace_carrier(&json!({}));
        let traceparent = plain["traceparent"].as_str().expect("traceparent");
        let parts: Vec<&str> = traceparent.split('-').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], "00");
        assert_eq!(parts[1].len(), 32);
        assert_eq!(parts[2].len(), 16);
        assert_eq!(parts[3], "00");
        assert!(plain.get("tracestate").is_none());

        let conf = json!({
            "airflow/task_span_detail_level": "2",
            "airflow/trace_sampled": true,
            "airflow/dagrun_parent_trace_context": {
                "traceparent": "00-11111111111111111111111111111111-2222222222222222-01",
                "tracestate": "foo=bar,baz=qux"
            }
        });
        let parented = new_dagrun_trace_carrier(&conf);
        let traceparent = parented["traceparent"].as_str().expect("traceparent");
        assert!(traceparent.starts_with("00-11111111111111111111111111111111-"));
        assert!(traceparent.ends_with("-01"));
        assert_eq!(
            parented["tracestate"],
            json!("airflow/task_span_detail_level=2,foo=bar,baz=qux")
        );

        let bad = new_dagrun_trace_carrier(&json!({
            "airflow/dagrun_parent_trace_context": "not-a-traceparent",
            "airflow/trace_sampled": "yes"
        }));
        assert!(
            bad["traceparent"]
                .as_str()
                .expect("traceparent")
                .ends_with("-00")
        );
    }

    #[test]
    fn task_carrier_propagates_a_valid_run_carrier() {
        let run = encode_carrier(&json!({
            "traceparent": "00-11111111111111111111111111111111-2222222222222222-01",
            "tracestate": "airflow/task_span_detail_level=2"
        }));
        assert_eq!(
            new_task_run_carrier(Some(&run)),
            json!({
                "traceparent": "00-11111111111111111111111111111111-2222222222222222-01",
                "tracestate": "airflow/task_span_detail_level=2"
            })
        );
        assert_eq!(new_task_run_carrier(None), json!({}));
        assert_eq!(
            new_task_run_carrier(Some(&json!({"__var": {}, "__type": "dict"}))),
            json!({})
        );
    }
}
