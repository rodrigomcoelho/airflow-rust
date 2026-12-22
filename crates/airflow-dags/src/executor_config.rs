//! `task_instance.executor_config`: the dill-pickled `dict` `ExecutorConfigType` stores.
//!
//! `SerializedDAG` carries `executor_config` in Airflow's `BaseSerialization` JSON envelopes.
//! Reference `ExecutorConfigType.bind_processor` deserializes the payload and pickles the plain
//! Python object (protocol 5); for a top-level `pod_override` it re-serializes the value to its
//! `{__type, __var}` envelope first, and `result_processor` decodes it back on load. Both paths can
//! be reproduced here without Python: decode the envelope into a small Python value model, write
//! a protocol-5 pickle, and on reads strictly decode that subset for `str(value)`.
//!
//! Unsupported Airflow encodings (anything outside plain values, `datetime`, `timedelta`,
//! `timezone`, `tuple`, `set`, nested `dict`, and the top-level `pod_override` envelope) are
//! reported to the caller instead of silently storing an empty dict.

use serde_json::{Map, Value};
use std::fmt;

use crate::stringify::{python_float_repr, python_string_repr};

/// An `executor_config` value the native path cannot represent as a Python pickle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsupportedExecutorConfig {
    pub task_id: String,
    pub kind: String,
}

impl UnsupportedExecutorConfig {
    pub fn new(task_id: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            kind: kind.into(),
        }
    }
}

impl fmt::Display for UnsupportedExecutorConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "task {} has executor_config with unsupported type {}",
            self.task_id, self.kind
        )
    }
}

impl std::error::Error for UnsupportedExecutorConfig {}

/// A Python value after `BaseSerialization.deserialize` (or the raw JSON inside `pod_override`).
#[derive(Debug, Clone, PartialEq)]
pub enum PyValue {
    None,
    Bool(bool),
    Int(i128),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<PyValue>),
    Tuple(Vec<PyValue>),
    Set(Vec<PyValue>),
    Dict(Vec<(PyValue, PyValue)>),
    DateTime(i64),
    TimeDelta(i128),
    Timezone(String),
    FixedTimezone(i64),
}

/// Convert Python `timedelta(seconds=seconds)` / `datetime.fromtimestamp(seconds)` float rounding
/// to whole microseconds (CPython rounds half to even).
pub(crate) fn seconds_to_micros(seconds: f64) -> Option<i128> {
    if !seconds.is_finite() {
        return None;
    }
    let micros = (seconds * 1_000_000.0).round_ties_even();
    if !micros.is_finite() || micros.abs() > i128::MAX as f64 {
        return None;
    }
    Some(micros as i128)
}

fn timestamp_micros(value: &Value) -> Option<i64> {
    let seconds = value.as_f64()?;
    let micros = seconds_to_micros(seconds)?;
    let micros = i64::try_from(micros).ok()?;
    chrono::DateTime::from_timestamp_micros(micros)?;
    Some(micros)
}

fn decode_plain_json(value: &Value) -> PyValue {
    match value {
        Value::Null => PyValue::None,
        Value::Bool(flag) => PyValue::Bool(*flag),
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                PyValue::Int(i128::from(integer))
            } else if let Some(integer) = number.as_u64() {
                PyValue::Int(i128::from(integer))
            } else {
                PyValue::Float(number.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(text) => PyValue::Str(text.clone()),
        Value::Array(items) => PyValue::List(items.iter().map(decode_plain_json).collect()),
        Value::Object(map) => PyValue::Dict(
            map.iter()
                .map(|(key, value)| (PyValue::Str(key.clone()), decode_plain_json(value)))
                .collect(),
        ),
    }
}

fn decode_encoded(value: &Value, task_id: &str) -> Result<PyValue, UnsupportedExecutorConfig> {
    match value {
        Value::Array(items) => {
            let items = items
                .iter()
                .map(|item| decode_encoded(item, task_id))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(PyValue::List(items))
        }
        Value::Object(map) => {
            let Some(kind) = map.get("__type").and_then(Value::as_str) else {
                let entries = map
                    .iter()
                    .map(|(key, value)| {
                        Ok((PyValue::Str(key.clone()), decode_encoded(value, task_id)?))
                    })
                    .collect::<Result<Vec<_>, UnsupportedExecutorConfig>>()?;
                return Ok(PyValue::Dict(entries));
            };
            let Some(var) = map.get("__var") else {
                return Err(UnsupportedExecutorConfig::new(task_id, kind));
            };
            match kind {
                "dict" => {
                    let Value::Object(entries) = var else {
                        return Err(UnsupportedExecutorConfig::new(task_id, kind));
                    };
                    let entries = entries
                        .iter()
                        .map(|(key, value)| {
                            Ok((PyValue::Str(key.clone()), decode_encoded(value, task_id)?))
                        })
                        .collect::<Result<Vec<_>, UnsupportedExecutorConfig>>()?;
                    Ok(PyValue::Dict(entries))
                }
                "tuple" => {
                    let Value::Array(items) = var else {
                        return Err(UnsupportedExecutorConfig::new(task_id, kind));
                    };
                    let items = items
                        .iter()
                        .map(|item| decode_encoded(item, task_id))
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(PyValue::Tuple(items))
                }
                "set" => {
                    let Value::Array(items) = var else {
                        return Err(UnsupportedExecutorConfig::new(task_id, kind));
                    };
                    let items = items
                        .iter()
                        .map(|item| decode_encoded(item, task_id))
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(PyValue::Set(items))
                }
                "datetime" => {
                    let Some(micros) = timestamp_micros(var) else {
                        return Err(UnsupportedExecutorConfig::new(task_id, kind));
                    };
                    Ok(PyValue::DateTime(micros))
                }
                "timedelta" => {
                    let Some(seconds) = var.as_f64() else {
                        return Err(UnsupportedExecutorConfig::new(task_id, kind));
                    };
                    let Some(micros) = seconds_to_micros(seconds) else {
                        return Err(UnsupportedExecutorConfig::new(task_id, kind));
                    };
                    Ok(PyValue::TimeDelta(micros))
                }
                "timezone" => match var {
                    Value::String(name) => Ok(PyValue::Timezone(name.clone())),
                    Value::Number(number) => {
                        let Some(offset) = number.as_i64() else {
                            return Err(UnsupportedExecutorConfig::new(task_id, kind));
                        };
                        Ok(PyValue::FixedTimezone(offset))
                    }
                    _ => Err(UnsupportedExecutorConfig::new(task_id, kind)),
                },
                // Only a top-level `executor_config["pod_override"]` keeps its envelope.
                other => Err(UnsupportedExecutorConfig::new(task_id, other)),
            }
        }
        other => Ok(decode_plain_json(other)),
    }
}

fn outer_config_map<'a>(
    raw: &'a Value,
    task_id: &str,
) -> Result<&'a Map<String, Value>, UnsupportedExecutorConfig> {
    let Value::Object(map) = raw else {
        let kind = match raw {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Number(_) => "int",
            Value::String(_) => "str",
            Value::Array(_) => "list",
            Value::Object(_) => "dict",
        };
        return Err(UnsupportedExecutorConfig::new(task_id, kind));
    };
    match map.get("__type").and_then(Value::as_str) {
        Some("dict") => match map.get("__var") {
            Some(Value::Object(entries)) => Ok(entries),
            _ => Err(UnsupportedExecutorConfig::new(task_id, "dict")),
        },
        Some(other) => Err(UnsupportedExecutorConfig::new(task_id, other)),
        None => Ok(map),
    }
}

/// Encode the effective task's `executor_config` for `task_instance.executor_config`.
///
/// `None` is an explicit `null` (stored as SQL NULL); a missing key stores the empty dict, as the
/// reference column does. A missing `pod_override` envelope is kept verbatim; every other value is
/// decoded from `BaseSerialization` and pickled as the real Python object.
pub fn encode(
    raw: Option<&Value>,
    task_id: &str,
) -> Result<Option<Vec<u8>>, UnsupportedExecutorConfig> {
    let Some(raw) = raw else {
        return Ok(Some(pickle(&PyValue::Dict(Vec::new()))));
    };
    if raw.is_null() {
        return Ok(None);
    }
    let map = outer_config_map(raw, task_id)?;
    let mut entries = Vec::with_capacity(map.len());
    for (key, value) in map {
        let decoded = if key == "pod_override" {
            decode_plain_json(value)
        } else {
            decode_encoded(value, task_id)?
        };
        entries.push((PyValue::Str(key.clone()), decoded));
    }
    Ok(Some(pickle(&PyValue::Dict(entries))))
}

// ---------------------------------------------------------------------------------------------
// Pickle protocol 5 writer
// ---------------------------------------------------------------------------------------------

fn write_unicode(out: &mut Vec<u8>, text: &str) {
    let bytes = text.as_bytes();
    if bytes.len() <= u8::MAX as usize {
        out.push(0x8c);
        out.push(bytes.len() as u8);
    } else {
        out.push(b'X');
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    }
    out.extend_from_slice(bytes);
}

fn write_int(out: &mut Vec<u8>, value: i128) {
    let mut bytes = Vec::new();
    let mut current = value;
    loop {
        let byte = (current & 0xff) as u8;
        bytes.push(byte);
        current >>= 8;
        if (current == 0 && byte & 0x80 == 0) || (current == -1 && byte & 0x80 != 0) {
            break;
        }
    }
    out.push(0x8a); // LONG1
    out.push(bytes.len() as u8);
    out.extend_from_slice(&bytes);
}

fn write_tuple_items(out: &mut Vec<u8>, items: &[PyValue]) {
    match items {
        [] => out.push(b')'),
        [one] => {
            write_value(out, one);
            out.push(0x85);
        }
        [one, two] => {
            write_value(out, one);
            write_value(out, two);
            out.push(0x86);
        }
        [one, two, three] => {
            write_value(out, one);
            write_value(out, two);
            write_value(out, three);
            out.push(0x87);
        }
        _ => {
            out.push(b'(');
            for item in items {
                write_value(out, item);
            }
            out.push(b't');
        }
    }
}

fn write_global_call(out: &mut Vec<u8>, module: &str, name: &str, args: &[PyValue]) {
    write_unicode(out, module);
    write_unicode(out, name);
    out.push(0x93); // STACK_GLOBAL
    write_tuple_items(out, args);
    out.push(b'R'); // REDUCE
}

fn write_value(out: &mut Vec<u8>, value: &PyValue) {
    match value {
        PyValue::None => out.push(b'N'),
        PyValue::Bool(true) => out.push(0x88),
        PyValue::Bool(false) => out.push(0x89),
        PyValue::Int(number) => write_int(out, *number),
        PyValue::Float(number) => {
            out.push(b'G');
            out.extend_from_slice(&number.to_be_bytes());
        }
        PyValue::Str(text) => write_unicode(out, text),
        PyValue::Bytes(bytes) => {
            if bytes.len() <= u8::MAX as usize {
                out.push(b'C');
                out.push(bytes.len() as u8);
            } else {
                out.push(b'B');
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            }
            out.extend_from_slice(bytes);
        }
        PyValue::List(items) => {
            out.push(b']');
            if !items.is_empty() {
                out.push(b'(');
                for item in items {
                    write_value(out, item);
                }
                out.push(b'e');
            }
        }
        PyValue::Tuple(items) => write_tuple_items(out, items),
        PyValue::Set(items) => {
            out.push(0x8f); // EMPTY_SET
            if !items.is_empty() {
                out.push(b'(');
                for item in items {
                    write_value(out, item);
                }
                out.push(0x90); // ADDITEMS
            }
        }
        PyValue::Dict(entries) => {
            out.push(b'}');
            if !entries.is_empty() {
                out.push(b'(');
                for (key, item) in entries {
                    write_value(out, key);
                    write_value(out, item);
                }
                out.push(b'u');
            }
        }
        PyValue::DateTime(micros) => {
            let Some(datetime) = chrono::DateTime::from_timestamp_micros(*micros) else {
                write_value(out, &PyValue::None);
                return;
            };
            use chrono::{Datelike, Timelike};
            let args = vec![
                PyValue::Int(i128::from(datetime.year())),
                PyValue::Int(i128::from(datetime.month())),
                PyValue::Int(i128::from(datetime.day())),
                PyValue::Int(i128::from(datetime.hour())),
                PyValue::Int(i128::from(datetime.minute())),
                PyValue::Int(i128::from(datetime.second())),
                PyValue::Int(i128::from(datetime.timestamp_subsec_micros())),
                PyValue::Timezone("UTC".to_string()),
            ];
            write_global_call(out, "pendulum.datetime", "DateTime", &args);
        }
        PyValue::TimeDelta(micros) => {
            let day_us = i128::from(86_400_000_000_i64);
            let days = micros.div_euclid(day_us);
            let rest = micros.rem_euclid(day_us);
            let seconds = rest / 1_000_000;
            let micros_part = rest % 1_000_000;
            write_global_call(
                out,
                "datetime",
                "timedelta",
                &[
                    PyValue::Int(days),
                    PyValue::Int(seconds),
                    PyValue::Int(micros_part),
                ],
            );
        }
        PyValue::Timezone(name) => {
            write_global_call(out, "pendulum", "timezone", &[PyValue::Str(name.clone())]);
        }
        PyValue::FixedTimezone(offset) => {
            write_global_call(
                out,
                "pendulum",
                "timezone",
                &[PyValue::Int(i128::from(*offset))],
            );
        }
    }
}

/// Pickle a decoded `executor_config` dict as protocol 5. Memoization and frame opcodes are
/// optional for the unpickler; omitting them keeps the writer small and deterministic.
pub fn pickle(value: &PyValue) -> Vec<u8> {
    let mut out = vec![0x80, 0x05];
    write_value(&mut out, value);
    out.push(b'.');
    out
}

// ---------------------------------------------------------------------------------------------
// Strict reader for `str(executor_config)` (plain values only; never resolves globals)
// ---------------------------------------------------------------------------------------------

const MAX_PICKLE: usize = 1 << 20;
const MAX_STACK: usize = 4096;
const MAX_MARKS: usize = 64;
const MAX_MEMO: usize = 4096;
/// Total decoded nodes from memo lookups; nested tuples of memo gets can otherwise grow
/// exponentially from a small pickle.
const MAX_DECODED: usize = 1 << 16;

/// Number of nodes in `value`, stopping once `MAX_DECODED` is exceeded.
fn py_size(value: &PyValue) -> usize {
    let mut total = 0usize;
    let mut stack = vec![value];
    while let Some(value) = stack.pop() {
        total = total.saturating_add(1);
        if total > MAX_DECODED {
            return total;
        }
        match value {
            PyValue::Tuple(items) | PyValue::List(items) | PyValue::Set(items) => {
                stack.extend(items.iter());
            }
            PyValue::Dict(entries) => {
                for (key, item) in entries {
                    stack.push(key);
                    stack.push(item);
                }
            }
            _ => {}
        }
    }
    total
}

/// Whether `value` holds a mutable container anywhere: a memoized list or dict can be filled
/// after it was stored, so reading it back would return a stale (empty) copy.
fn has_mutable(value: &PyValue) -> bool {
    let mut stack = vec![value];
    while let Some(value) = stack.pop() {
        match value {
            PyValue::List(_) | PyValue::Dict(_) | PyValue::Set(_) => return true,
            PyValue::Tuple(items) => stack.extend(items.iter()),
            _ => {}
        }
    }
    false
}

struct Decoder<'a> {
    data: &'a [u8],
    pos: usize,
    stack: Vec<PyValue>,
    marks: Vec<usize>,
    memo: Vec<Option<PyValue>>,
    decoded: usize,
}

impl<'a> Decoder<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8], ()> {
        let end = self.pos.checked_add(count).ok_or(())?;
        if end > self.data.len() {
            return Err(());
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn byte(&mut self) -> Result<u8, ()> {
        Ok(self.take(1)?[0])
    }

    fn push(&mut self, value: PyValue) -> Result<(), ()> {
        if self.stack.len() >= MAX_STACK {
            return Err(());
        }
        self.stack.push(value);
        Ok(())
    }

    fn mark(&mut self) -> Result<(), ()> {
        if self.marks.len() >= MAX_MARKS {
            return Err(());
        }
        self.marks.push(self.stack.len());
        Ok(())
    }

    fn pop_mark(&mut self) -> Result<Vec<PyValue>, ()> {
        let start = self.marks.pop().ok_or(())?;
        if start > self.stack.len() {
            return Err(());
        }
        Ok(self.stack.drain(start..).collect())
    }

    fn pop(&mut self) -> Result<PyValue, ()> {
        self.stack.pop().ok_or(())
    }

    fn read_unrolled_long(&mut self, len: usize) -> Result<i128, ()> {
        if len == 0 || len > 16 {
            return Err(());
        }
        let bytes = self.take(len)?;
        let mut value = if bytes[len - 1] & 0x80 != 0 {
            -1_i128
        } else {
            0
        };
        for (offset, byte) in bytes.iter().enumerate() {
            value |= i128::from(*byte) << (8 * offset);
        }
        Ok(value)
    }

    fn memo_put(&mut self, index: usize, value: PyValue) -> Result<(), ()> {
        if index >= MAX_MEMO {
            return Err(());
        }
        if self.memo.len() <= index {
            self.memo.resize(index + 1, None);
        }
        self.memo[index] = Some(value);
        Ok(())
    }

    fn memo_get(&mut self, index: usize) -> Result<PyValue, ()> {
        let value = self.memo.get(index).and_then(Clone::clone).ok_or(())?;
        // A memoized list/dict may have been filled after it was stored; the copy is stale.
        if has_mutable(&value) {
            return Err(());
        }
        self.decoded = self.decoded.saturating_add(py_size(&value));
        if self.decoded > MAX_DECODED {
            return Err(());
        }
        Ok(value)
    }

    fn step(&mut self) -> Result<bool, ()> {
        let op = self.byte()?;
        match op {
            0x80 => {
                let proto = self.byte()?;
                if proto > 5 {
                    return Err(());
                }
            }
            0x95 => {
                let len = self.take(8)?;
                let len = u64::from_le_bytes(len.try_into().map_err(|_| ())?);
                if len > (self.data.len() - self.pos) as u64 {
                    return Err(());
                }
            }
            b'.' => return Ok(false),
            b'N' => self.push(PyValue::None)?,
            0x88 => self.push(PyValue::Bool(true))?,
            0x89 => self.push(PyValue::Bool(false))?,
            b'K' => {
                let value = self.byte()?;
                self.push(PyValue::Int(i128::from(value)))?;
            }
            b'M' => {
                let bytes = self.take(2)?;
                let value = u16::from_le_bytes(bytes.try_into().map_err(|_| ())?);
                self.push(PyValue::Int(i128::from(value)))?;
            }
            b'J' => {
                let bytes = self.take(4)?;
                let value = i32::from_le_bytes(bytes.try_into().map_err(|_| ())?);
                self.push(PyValue::Int(i128::from(value)))?;
            }
            0x8a => {
                let len = usize::from(self.byte()?);
                let value = self.read_unrolled_long(len)?;
                self.push(PyValue::Int(value))?;
            }
            b'G' => {
                let bytes = self.take(8)?;
                let value = f64::from_be_bytes(bytes.try_into().map_err(|_| ())?);
                self.push(PyValue::Float(value))?;
            }
            0x8c => {
                let len = usize::from(self.byte()?);
                let bytes = self.take(len)?;
                let text = std::str::from_utf8(bytes).map_err(|_| ())?.to_string();
                self.push(PyValue::Str(text))?;
            }
            b'X' => {
                let bytes = self.take(4)?;
                let len = u32::from_le_bytes(bytes.try_into().map_err(|_| ())?) as usize;
                let bytes = self.take(len)?;
                let text = std::str::from_utf8(bytes).map_err(|_| ())?.to_string();
                self.push(PyValue::Str(text))?;
            }
            b'C' => {
                let len = usize::from(self.byte()?);
                let bytes = self.take(len)?.to_vec();
                self.push(PyValue::Bytes(bytes))?;
            }
            b'B' => {
                let bytes = self.take(4)?;
                let len = u32::from_le_bytes(bytes.try_into().map_err(|_| ())?) as usize;
                let bytes = self.take(len)?.to_vec();
                self.push(PyValue::Bytes(bytes))?;
            }
            b'(' => self.mark()?,
            b']' => self.push(PyValue::List(Vec::new()))?,
            b'l' => {
                let items = self.pop_mark()?;
                self.push(PyValue::List(items))?;
            }
            b'a' => {
                let item = self.pop()?;
                let Some(PyValue::List(items)) = self.stack.last_mut() else {
                    return Err(());
                };
                items.push(item);
            }
            b'e' => {
                let items = self.pop_mark()?;
                let Some(PyValue::List(list)) = self.stack.last_mut() else {
                    return Err(());
                };
                list.extend(items);
            }
            b')' => self.push(PyValue::Tuple(Vec::new()))?,
            b't' => {
                let items = self.pop_mark()?;
                self.push(PyValue::Tuple(items))?;
            }
            0x85..=0x87 => {
                let count = usize::from(op - 0x84);
                let mut items = Vec::with_capacity(count);
                for _ in 0..count {
                    items.push(self.pop()?);
                }
                items.reverse();
                self.push(PyValue::Tuple(items))?;
            }
            b'}' => self.push(PyValue::Dict(Vec::new()))?,
            b'd' => {
                let items = self.pop_mark()?;
                if items.len() % 2 != 0 {
                    return Err(());
                }
                let mut entries = Vec::with_capacity(items.len() / 2);
                let mut iter = items.into_iter();
                while let (Some(key), Some(value)) = (iter.next(), iter.next()) {
                    entries.push((key, value));
                }
                self.push(PyValue::Dict(entries))?;
            }
            b's' => {
                let value = self.pop()?;
                let key = self.pop()?;
                let Some(PyValue::Dict(entries)) = self.stack.last_mut() else {
                    return Err(());
                };
                entries.push((key, value));
            }
            b'u' => {
                let items = self.pop_mark()?;
                if items.len() % 2 != 0 {
                    return Err(());
                }
                let Some(PyValue::Dict(entries)) = self.stack.last_mut() else {
                    return Err(());
                };
                let mut iter = items.into_iter();
                while let (Some(key), Some(value)) = (iter.next(), iter.next()) {
                    entries.push((key, value));
                }
            }
            0x8f => self.push(PyValue::Set(Vec::new()))?,
            0x90 => {
                let items = self.pop_mark()?;
                let Some(PyValue::Set(set)) = self.stack.last_mut() else {
                    return Err(());
                };
                set.extend(items);
            }
            0x91 => {
                let items = self.pop_mark()?;
                self.push(PyValue::Set(items))?;
            }
            0x94 => {
                let value = self.stack.last().cloned().ok_or(())?;
                let index = self.memo.len();
                self.memo_put(index, value)?;
            }
            b'q' => {
                let index = usize::from(self.byte()?);
                let value = self.stack.last().cloned().ok_or(())?;
                self.memo_put(index, value)?;
            }
            b'r' => {
                let bytes = self.take(4)?;
                let index = u32::from_le_bytes(bytes.try_into().map_err(|_| ())?) as usize;
                let value = self.stack.last().cloned().ok_or(())?;
                self.memo_put(index, value)?;
            }
            b'h' => {
                let index = usize::from(self.byte()?);
                let value = self.memo_get(index)?;
                self.push(value)?;
            }
            b'j' => {
                let bytes = self.take(4)?;
                let index = u32::from_le_bytes(bytes.try_into().map_err(|_| ())?) as usize;
                let value = self.memo_get(index)?;
                self.push(value)?;
            }
            _ => return Err(()),
        }
        Ok(true)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PickleDecodeError;

fn decode_pickled_inner(bytes: &[u8]) -> Result<PyValue, ()> {
    if bytes.is_empty() || bytes.len() > MAX_PICKLE {
        return Err(());
    }
    let mut decoder = Decoder {
        data: bytes,
        pos: 0,
        stack: Vec::new(),
        marks: Vec::new(),
        memo: Vec::new(),
        decoded: 0,
    };
    let mut saw_stop = false;
    while decoder.pos < bytes.len() {
        if !decoder.step()? {
            saw_stop = true;
            break;
        }
    }
    if !saw_stop || decoder.pos != bytes.len() || decoder.stack.len() != 1 {
        return Err(());
    }
    decoder.stack.pop().ok_or(())
}

/// Strictly decode the plain-value pickle subset used by `executor_config`; `GLOBAL`, `REDUCE`,
/// `BUILD` and every other object opcode are rejected.
pub fn decode_pickled(bytes: &[u8]) -> Result<PyValue, PickleDecodeError> {
    decode_pickled_inner(bytes).map_err(|()| PickleDecodeError)
}

fn repr(value: &PyValue) -> String {
    match value {
        PyValue::None => "None".to_string(),
        PyValue::Bool(true) => "True".to_string(),
        PyValue::Bool(false) => "False".to_string(),
        PyValue::Int(number) => number.to_string(),
        PyValue::Float(number) => python_float_repr(*number),
        PyValue::Str(text) => python_string_repr(text),
        PyValue::Bytes(bytes) => {
            let rendered: String = bytes
                .iter()
                .map(|byte| {
                    if byte.is_ascii_graphic() && *byte != b'\'' && *byte != b'\\' {
                        (*byte as char).to_string()
                    } else {
                        format!("\\x{byte:02x}")
                    }
                })
                .collect();
            format!("b'{rendered}'")
        }
        PyValue::List(items) => format!(
            "[{}]",
            items.iter().map(repr).collect::<Vec<_>>().join(", ")
        ),
        PyValue::Tuple(items) => {
            let parts: Vec<String> = items.iter().map(repr).collect();
            if parts.len() == 1 {
                format!("({},)", parts[0])
            } else {
                format!("({})", parts.join(", "))
            }
        }
        PyValue::Set(items) => {
            if items.is_empty() {
                "set()".to_string()
            } else {
                format!(
                    "{{{}}}",
                    items.iter().map(repr).collect::<Vec<_>>().join(", ")
                )
            }
        }
        PyValue::Dict(entries) => format!(
            "{{{}}}",
            entries
                .iter()
                .map(|(key, value)| format!("{}: {}", repr(key), repr(value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        // Object pickles (datetime, timezone, ...) are rejected by the strict decoder; these arms
        // only keep the formatter total.
        PyValue::DateTime(_) => "<datetime>".to_string(),
        PyValue::TimeDelta(_) => "<timedelta>".to_string(),
        PyValue::Timezone(name) => format!("Timezone({name:?})"),
        PyValue::FixedTimezone(offset) => format!("FixedTimezone({offset})"),
    }
}

/// Python `str(value)` for a decoded value.
pub fn python_str(value: &PyValue) -> String {
    match value {
        PyValue::Str(text) => text.clone(),
        _ => repr(value),
    }
}

/// `ExecutorConfigType.result_processor` replaces a serialized `pod_override` envelope with a
/// `V1Pod` object; the exact `str(V1Pod)` rendering is the follow-up row TCb.
fn has_serialized_pod_override(value: &PyValue) -> bool {
    let PyValue::Dict(entries) = value else {
        return false;
    };
    entries.iter().any(|(key, item)| {
        matches!(key, PyValue::Str(name) if name == "pod_override")
            && matches!(item, PyValue::Dict(inner)
                if inner.iter().any(|(key, _)| matches!(key, PyValue::Str(name) if name == "__type")))
    })
}

/// `str(task_instance.executor_config)`; unsupported/object pickles keep today's `"{}"`.
pub fn str_from_pickle(pickled: Option<&[u8]>) -> String {
    match pickled {
        None => "None".to_string(),
        Some(bytes) => match decode_pickled(bytes) {
            Ok(value) if !has_serialized_pod_override(&value) => python_str(&value),
            Ok(_) | Err(PickleDecodeError) => "{}".to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn empty_config_roundtrips_and_reads_the_reference_pickle() {
        let bytes = encode(None, "t").unwrap().unwrap();
        assert_eq!(bytes, vec![0x80, 0x05, 0x7d, 0x2e]);
        assert_eq!(str_from_pickle(Some(&bytes)), "{}");
        // SQLAlchemy/dill writes the same empty dict with MEMOIZE.
        let reference = hex_bytes("80057d942e");
        assert_eq!(str_from_pickle(Some(&reference)), "{}");
    }

    #[test]
    fn plain_dict_roundtrips_the_strict_reader() {
        let raw = json!({"__type": "dict", "__var": {
            "foo": "bar",
            "n": 1,
            "flag": true,
            "none": null,
            "f": 1.5,
            "items": [1, "two", false],
            "nested": {"__type": "dict", "__var": {"a": 1}},
            "pair": {"__type": "tuple", "__var": [1, "two"]},
            "tags": {"__type": "set", "__var": [1, 2]},
        }});
        let bytes = encode(Some(&raw), "t").unwrap().unwrap();
        let decoded = decode_pickled(&bytes).unwrap();
        assert_eq!(
            python_str(&decoded),
            "{'foo': 'bar', 'n': 1, 'flag': True, 'none': None, 'f': 1.5, 'items': [1, 'two', False], 'nested': {'a': 1}, 'pair': (1, 'two'), 'tags': {1, 2}}"
        );
        // A reference-written protocol-5 pickle with frames and memoization.
        let reference = hex_bytes(
            "80059538000000000000007d94288c0161948c0162948c016394888c016494898c0165944e8c0166944b028c0167944afdffffff8c016894473ff4000000000000752e",
        );
        assert_eq!(
            str_from_pickle(Some(&reference)),
            "{'a': 'b', 'c': True, 'd': False, 'e': None, 'f': 2, 'g': -3, 'h': 1.25}"
        );
    }

    #[test]
    fn pod_override_keeps_its_serialized_envelope() {
        let raw = json!({"__type": "dict", "__var": {
            "pod_override": {"__type": "k8s.V1Pod", "__var": {"metadata": {"name": "mypod"}}},
        }});
        let bytes = encode(Some(&raw), "t").unwrap().unwrap();
        let decoded = decode_pickled(&bytes).unwrap();
        let PyValue::Dict(entries) = decoded else {
            panic!("dict expected");
        };
        let pod = &entries[0].1;
        // The envelope stays a plain dict: keys/values are pickled JSON, not interpreted.
        assert_eq!(
            python_str(pod),
            "{'__type': 'k8s.V1Pod', '__var': {'metadata': {'name': 'mypod'}}}"
        );
        // The API reader keeps today's fallback until the V1Pod string is rendered natively.
        assert_eq!(str_from_pickle(Some(&bytes)), "{}");
    }

    #[test]
    fn unsupported_encodings_are_named() {
        for (raw, kind) in [
            (
                json!({"__type": "dict", "__var": {"when": {"__type": "relativedelta", "__var": {"days": 1}}}}),
                "relativedelta",
            ),
            (
                json!({"__type": "dict", "__var": {"x": {"__type": "param", "__var": {}}}}),
                "param",
            ),
            (
                json!({"__type": "dict", "__var": {"x": {"__type": "k8s.V1Pod", "__var": {}}}}),
                "k8s.V1Pod",
            ),
        ] {
            let error = encode(Some(&raw), "task").unwrap_err();
            assert_eq!(error.kind, kind);
            assert_eq!(error.task_id, "task");
        }
    }

    #[test]
    fn globals_and_reduce_are_rejected_by_the_reader() {
        // pickle of datetime.timedelta(seconds=1) uses GLOBAL/REDUCE.
        let reference = hex_bytes(
            "80059524000000000000008c086461746574696d65948c0974696d6564656c74619493944b014b024b03879452942e",
        );
        assert_eq!(str_from_pickle(Some(&reference)), "{}");
        assert!(decode_pickled(&reference).is_err());
        assert_eq!(str_from_pickle(None), "None");
    }

    #[test]
    fn stale_memo_containers_and_exponential_growth_fall_back() {
        // ] q0 K1 a h0 .  A list memoized while empty, then filled: the memo copy is stale.
        assert_eq!(
            str_from_pickle(Some(&hex_bytes("80025d71004b016168002e"))),
            "{}"
        );
        // ) q0 then h0 h0 TUPLE2 q0 repeated: each tuple doubles, so a tiny pickle would grow
        // exponentially without the decoded-size bound.
        let mut nested = String::from("8002297100");
        for _ in 0..20 {
            nested.push_str("68006800867100");
        }
        nested.push_str("2e");
        assert_eq!(str_from_pickle(Some(&hex_bytes(&nested))), "{}");
    }

    fn hex_bytes(hex: &str) -> Vec<u8> {
        hex.as_bytes()
            .chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }
}
