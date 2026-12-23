//! A bounded Python `pickle` decoder for `dag_run.conf` values (0055 hand port).
//!
//! The reference does `pickle.loads(conf)` and then `json.dumps(_json_safe(value))`, keeping the
//! row only when that succeeds. This decoder supports the primitive opcodes such a conf uses
//! (None, bool, int, float, str, list, tuple, dict) and reports [`PickleError::Unsupported`] for
//! everything else, which leaves the column NULL exactly like the reference's `except` branch
//! for objects `json.dumps` cannot serialise (datetime, Decimal, set, bytes, ...).
//!
//! Known limit: globals and reduce-built objects are unsupported even when `json.dumps` would
//! accept them (an `OrderedDict` pickles through `REDUCE` but dumps as a dict); those rows stay
//! NULL. Aliased mutable containers memo their state at creation, so a later `GET` sees the
//! snapshot, not the appended value. Neither shape appears in conf written by Airflow.

use serde_json::{Map, Number, Value};

#[derive(Debug, PartialEq, Eq)]
pub enum PickleError {
    Unsupported,
    Invalid,
}

pub fn loads(bytes: &[u8]) -> Result<Value, PickleError> {
    Decoder {
        input: bytes,
        at: 0,
        stack: Vec::new(),
        memo: Vec::new(),
    }
    .run()
}

enum Item {
    Value(Value),
    /// A pickled global, kept so `REDUCE` can recognise the few plain containers it builds.
    Global(String),
    Mark,
}

struct Decoder<'a> {
    input: &'a [u8],
    at: usize,
    stack: Vec<Item>,
    memo: Vec<Option<Value>>,
}

impl Decoder<'_> {
    fn run(mut self) -> Result<Value, PickleError> {
        loop {
            let opcode = self.byte()?;
            match opcode {
                b'.' => {
                    return match self.stack.pop() {
                        Some(Item::Value(value)) => Ok(value),
                        _ => Err(PickleError::Invalid),
                    };
                }
                b'(' => self.stack.push(Item::Mark),
                b'N' => self.push(Value::Null),
                b'\x88' => self.push(Value::Bool(true)),
                b'\x89' => self.push(Value::Bool(false)),
                b'I' => {
                    let line = self.line()?;
                    let value = match line.as_str() {
                        "01" => Value::Bool(true),
                        "00" => Value::Bool(false),
                        other => {
                            let digits = other.strip_suffix('L').unwrap_or(other);
                            Value::Number(
                                digits
                                    .parse::<i64>()
                                    .map_err(|_| PickleError::Unsupported)?
                                    .into(),
                            )
                        }
                    };
                    self.push(value);
                }
                b'J' => {
                    let value = i32::from_le_bytes(self.array()?);
                    self.push(Value::Number(value.into()));
                }
                b'K' => {
                    let value = self.byte()?;
                    self.push(Value::Number(value.into()));
                }
                b'M' => {
                    let [low, high] = self.array::<2>()?;
                    self.push(Value::Number(u16::from_le_bytes([low, high]).into()));
                }
                b'L' => {
                    let line = self.line()?;
                    let digits = line.strip_suffix('L').unwrap_or(&line);
                    self.push(integer(digits)?);
                }
                b'\x8a' => {
                    let length = self.byte()? as usize;
                    let raw = self.take(length)?;
                    self.push(pickle_int(&raw)?);
                }
                b'F' => {
                    let line = self.line()?;
                    self.push(float(&line)?);
                }
                b'G' => {
                    let raw: [u8; 8] = self.array()?;
                    self.push(float_value(f64::from_be_bytes(raw))?);
                }
                b'S' => {
                    let line = self.line()?;
                    self.push(Value::String(python_string(&line)?));
                }
                b'V' => {
                    let line = self.line()?;
                    self.push(Value::String(raw_unicode_escape(&line)));
                }
                b'X' => {
                    let length = u32::from_le_bytes(self.array()?) as usize;
                    let raw = self.take(length)?;
                    self.push(Value::String(utf8(&raw)?));
                }
                b'\x8c' => {
                    let length = self.byte()? as usize;
                    let raw = self.take(length)?;
                    self.push(Value::String(utf8(&raw)?));
                }
                b'\x8d' => {
                    let length = u64::from_le_bytes(self.array()?) as usize;
                    let raw = self.take(length)?;
                    self.push(Value::String(utf8(&raw)?));
                }
                b'T' | b'U' => {
                    let length = if opcode == b'T' {
                        u32::from_le_bytes(self.array()?) as usize
                    } else {
                        self.byte()? as usize
                    };
                    let raw = self.take(length)?;
                    self.push(Value::String(String::from_utf8_lossy(&raw).into_owned()));
                }
                b']' => self.push(Value::Array(Vec::new())),
                b')' => self.push(Value::Array(Vec::new())),
                b'\x85' => self.tuple(1)?,
                b'\x86' => self.tuple(2)?,
                b'\x87' => self.tuple(3)?,
                b't' => {
                    let items = self.pop_mark()?;
                    self.push(Value::Array(items));
                }
                b'l' => {
                    let items = self.pop_mark()?;
                    self.push(Value::Array(items));
                }
                b'}' => self.push(Value::Object(Map::new())),
                b'a' => {
                    let value = self.pop_value()?;
                    let Some(Item::Value(Value::Array(items))) = self.stack.last_mut() else {
                        return Err(PickleError::Invalid);
                    };
                    items.push(value);
                }
                b'e' => {
                    let items = self.pop_mark()?;
                    let Some(Item::Value(Value::Array(list))) = self.stack.last_mut() else {
                        return Err(PickleError::Invalid);
                    };
                    list.extend(items);
                }
                b'd' => {
                    let items = self.pop_mark()?;
                    self.push(Value::Object(pairs(items)?));
                }
                b's' => {
                    let value = self.pop_value()?;
                    let key = self.pop_value()?;
                    let Some(Item::Value(Value::Object(map))) = self.stack.last_mut() else {
                        return Err(PickleError::Invalid);
                    };
                    map.insert(object_key(key)?, value);
                }
                b'u' => {
                    let items = self.pop_mark()?;
                    let more = pairs(items)?;
                    let Some(Item::Value(Value::Object(map))) = self.stack.last_mut() else {
                        return Err(PickleError::Invalid);
                    };
                    map.extend(more);
                }
                b'q' => {
                    let index = self.byte()? as usize;
                    self.memoize(index);
                }
                b'r' => {
                    let index = u32::from_le_bytes(self.array()?) as usize;
                    self.memoize(index);
                }
                b'p' => {
                    let index = self
                        .line()?
                        .parse::<usize>()
                        .map_err(|_| PickleError::Invalid)?;
                    self.memoize(index);
                }
                b'h' => {
                    let index = self.byte()? as usize;
                    self.push(self.memo(index)?);
                }
                b'j' => {
                    let index = u32::from_le_bytes(self.array()?) as usize;
                    self.push(self.memo(index)?);
                }
                b'g' => {
                    let index = self
                        .line()?
                        .parse::<usize>()
                        .map_err(|_| PickleError::Invalid)?;
                    self.push(self.memo(index)?);
                }
                b'\x94' => {
                    let index = self.memo.len();
                    self.memoize(index);
                }
                b'0' => {
                    self.pop_value()?;
                }
                b'1' => {
                    self.pop_mark()?;
                }
                b'2' => {
                    let value = self.stack.last().ok_or(PickleError::Invalid)?;
                    let Item::Value(value) = value else {
                        return Err(PickleError::Invalid);
                    };
                    self.push(value.clone());
                }
                b'c' => {
                    let module = self.line()?;
                    let name = self.line()?;
                    self.stack.push(Item::Global(format!("{module}.{name}")));
                }
                b'\x93' => {
                    let name = self.pop_string()?;
                    let module = self.pop_string()?;
                    self.stack.push(Item::Global(format!("{module}.{name}")));
                }
                b'R' => {
                    let args = self.pop_value()?;
                    let callable = self.stack.pop();
                    let Some(Item::Global(callable)) = callable else {
                        return Err(PickleError::Unsupported);
                    };
                    let Value::Array(args) = args else {
                        return Err(PickleError::Unsupported);
                    };
                    self.push(reduce(&callable, args)?);
                }
                b'\x80' => {
                    self.byte()?;
                }
                b'\x95' => {
                    self.take(8)?;
                }
                _ => return Err(PickleError::Unsupported),
            }
        }
    }

    fn push(&mut self, value: Value) {
        self.stack.push(Item::Value(value));
    }

    fn pop_string(&mut self) -> Result<String, PickleError> {
        match self.pop_value()? {
            Value::String(text) => Ok(text),
            _ => Err(PickleError::Invalid),
        }
    }

    fn pop_value(&mut self) -> Result<Value, PickleError> {
        match self.stack.pop() {
            Some(Item::Value(value)) => Ok(value),
            _ => Err(PickleError::Invalid),
        }
    }

    fn pop_mark(&mut self) -> Result<Vec<Value>, PickleError> {
        let mut items = Vec::new();
        loop {
            match self.stack.pop() {
                Some(Item::Value(value)) => items.push(value),
                Some(Item::Mark) => break,
                Some(Item::Global(_)) | None => return Err(PickleError::Invalid),
            }
        }
        items.reverse();
        Ok(items)
    }

    fn tuple(&mut self, count: usize) -> Result<(), PickleError> {
        if self.stack.len() < count {
            return Err(PickleError::Invalid);
        }
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            items.push(match self.stack.pop() {
                Some(Item::Value(value)) => value,
                // `REDUCE` arguments may hold a callable: (builtins.list,) for defaultdict.
                Some(Item::Global(name)) => global_marker(&name),
                _ => return Err(PickleError::Invalid),
            });
        }
        items.reverse();
        self.push(Value::Array(items));
        Ok(())
    }

    fn memoize(&mut self, index: usize) {
        let value = self.stack.last().and_then(|item| match item {
            Item::Value(value) => Some(value.clone()),
            Item::Global(_) | Item::Mark => None,
        });
        if self.memo.len() <= index {
            self.memo.resize(index + 1, None);
        }
        self.memo[index] = value;
    }

    fn memo(&self, index: usize) -> Result<Value, PickleError> {
        self.memo
            .get(index)
            .and_then(Clone::clone)
            .ok_or(PickleError::Unsupported)
    }

    fn byte(&mut self) -> Result<u8, PickleError> {
        let byte = *self.input.get(self.at).ok_or(PickleError::Invalid)?;
        self.at += 1;
        Ok(byte)
    }

    fn take(&mut self, length: usize) -> Result<Vec<u8>, PickleError> {
        let end = self.at.checked_add(length).ok_or(PickleError::Invalid)?;
        let slice = self.input.get(self.at..end).ok_or(PickleError::Invalid)?;
        let owned = slice.to_vec();
        self.at = end;
        Ok(owned)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], PickleError> {
        let raw = self.take(N)?;
        let mut out = [0; N];
        out.copy_from_slice(&raw);
        Ok(out)
    }

    fn line(&mut self) -> Result<String, PickleError> {
        let rest = &self.input[self.at..];
        let end = rest
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or(PickleError::Invalid)?;
        let line = std::str::from_utf8(&rest[..end]).map_err(|_| PickleError::Invalid)?;
        let line = line.to_string();
        self.at += end + 1;
        Ok(line)
    }
}

fn integer(digits: &str) -> Result<Value, PickleError> {
    if let Ok(value) = digits.parse::<i64>() {
        return Ok(Value::Number(value.into()));
    }
    if let Ok(value) = digits.parse::<u64>() {
        return Ok(Value::Number(value.into()));
    }
    // A huge Python int serialises, but serde_json cannot hold it without arbitrary precision.
    Err(PickleError::Unsupported)
}

/// LONG1/LONG4: two's-complement little-endian, bounded to the i64 JSON can hold.
fn pickle_int(raw: &[u8]) -> Result<Value, PickleError> {
    if raw.is_empty() {
        return Ok(Value::Number(0.into()));
    }
    if raw.len() > 8 {
        return Err(PickleError::Unsupported);
    }
    let mut value: i64 = if raw[raw.len() - 1] & 0x80 != 0 {
        -1
    } else {
        0
    };
    for (shift, byte) in raw.iter().enumerate() {
        value |= i64::from(*byte) << (8 * shift);
    }
    Ok(Value::Number(value.into()))
}

fn float(line: &str) -> Result<Value, PickleError> {
    match line {
        "nan" => Ok(Value::String("NaN".to_string())),
        "inf" => Ok(Value::String("Infinity".to_string())),
        "-inf" => Ok(Value::String("-Infinity".to_string())),
        other => other
            .parse::<f64>()
            .map_err(|_| PickleError::Invalid)
            .and_then(float_value),
    }
}

/// `_json_safe` quotes non-finite floats; finite ones stay numbers.
fn float_value(value: f64) -> Result<Value, PickleError> {
    if value.is_nan() {
        return Ok(Value::String("NaN".to_string()));
    }
    if value.is_infinite() {
        return Ok(Value::String(
            if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string(),
        ));
    }
    Number::from_f64(value)
        .map(Value::Number)
        .ok_or(PickleError::Invalid)
}

fn utf8(raw: &[u8]) -> Result<String, PickleError> {
    String::from_utf8(raw.to_vec()).map_err(|_| PickleError::Unsupported)
}

/// Python's `UNICODE` opcode: escaped with `raw-unicode-escape`.
fn raw_unicode_escape(line: &str) -> String {
    let mut out = String::new();
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                match u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    Some(decoded) => out.push(decoded),
                    None => out.push_str(&format!("\\u{hex}")),
                }
            }
            Some('U') => {
                let hex: String = chars.by_ref().take(8).collect();
                match u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    Some(decoded) => out.push(decoded),
                    None => out.push_str(&format!("\\U{hex}")),
                }
            }
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/// `STRING` opcode: a single-quoted Python string literal.
fn python_string(line: &str) -> Result<String, PickleError> {
    let inner = line
        .strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))
        .ok_or(PickleError::Invalid)?;
    let mut out = String::new();
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            Some('\'') => out.push('\''),
            Some('"') => out.push('"'),
            Some('x') => {
                let hex: String = chars.by_ref().take(2).collect();
                match u8::from_str_radix(&hex, 16) {
                    Ok(byte) => out.push(char::from(byte)),
                    Err(_) => return Err(PickleError::Invalid),
                }
            }
            Some(other) => out.push(other),
            None => return Err(PickleError::Invalid),
        }
    }
    Ok(out)
}

fn pairs(items: Vec<Value>) -> Result<Map<String, Value>, PickleError> {
    if !items.len().is_multiple_of(2) {
        return Err(PickleError::Invalid);
    }
    let mut map = Map::new();
    let mut items = items.into_iter();
    while let (Some(key), Some(value)) = (items.next(), items.next()) {
        map.insert(object_key(key)?, value);
    }
    Ok(map)
}

/// `json.dumps` accepts str keys, and converts int/float/bool/None keys to strings.
/// `REDUCE` for the plain containers `json.dumps` accepts: OrderedDict and defaultdict become
/// their dict content; dict/list/tuple rebuild the same value. Everything else is unsupported.
fn reduce(callable: &str, args: Vec<Value>) -> Result<Value, PickleError> {
    match callable {
        "collections.OrderedDict" | "builtins.dict" => match args.as_slice() {
            [] => Ok(Value::Object(Map::new())),
            [Value::Object(map)] => Ok(Value::Object(map.clone())),
            [Value::Array(pairs)] => {
                let mut out = Map::new();
                for pair in pairs {
                    let Value::Array(pair) = pair else {
                        return Err(PickleError::Unsupported);
                    };
                    let [key, value] = pair.as_slice() else {
                        return Err(PickleError::Unsupported);
                    };
                    out.insert(object_key(key.clone())?, value.clone());
                }
                Ok(Value::Object(out))
            }
            _ => Err(PickleError::Unsupported),
        },
        "collections.defaultdict" => match args.as_slice() {
            // The factory only affects missing keys, which JSON cannot hold.
            [factory] if global_name(factory).is_some() => Ok(Value::Object(Map::new())),
            [_, Value::Object(map)] => Ok(Value::Object(map.clone())),
            _ => Err(PickleError::Unsupported),
        },
        "builtins.list" | "builtins.tuple" => match args.as_slice() {
            [] => Ok(Value::Array(Vec::new())),
            [Value::Array(items)] => Ok(Value::Array(items.clone())),
            _ => Err(PickleError::Unsupported),
        },
        _ => Err(PickleError::Unsupported),
    }
}

/// A callable that reached `REDUCE` arguments, carried through the JSON stack.
fn global_marker(name: &str) -> Value {
    Value::Object(Map::from_iter([(
        "__rust_pickle_global__".to_string(),
        Value::String(name.to_string()),
    )]))
}

fn global_name(value: &Value) -> Option<&str> {
    value.as_object()?.get("__rust_pickle_global__")?.as_str()
}

fn object_key(value: Value) -> Result<String, PickleError> {
    match value {
        Value::String(text) => Ok(text),
        Value::Number(number) => Ok(number.to_string()),
        Value::Bool(flag) => Ok(flag.to_string()),
        Value::Null => Ok("null".to_string()),
        _ => Err(PickleError::Unsupported),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn decodes_primitive_containers() {
        // pickle.dumps({"key_name": "value"})
        let value = loads(&hex(
            "80049517000000000000007d948c086b65795f6e616d65948c0576616c756594732e",
        ))
        .unwrap();
        assert_eq!(value, serde_json::json!({"key_name": "value"}));
        // pickle.dumps({"nested_list": [1, 2, 3], "num_float": 1.25})
        let value = loads(&hex("80049532000000000000007d94288c0b6e65737465645f6c697374945d94284b014b024b03658c096e756d5f666c6f617494473ff4000000000000752e")).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"nested_list": [1, 2, 3], "num_float": 1.25})
        );
    }

    #[test]
    fn reduce_built_objects_are_unsupported() {
        // pickle.dumps(datetime.datetime(2024, 1, 1)): json.dumps would fail in the reference too.
        assert_eq!(
            loads(&hex(
                "80049534000000000000007d948c047768656e948c086461746574696d65948c086461746574696d65949394430a07e801010000000000009485945294732e"
            )),
            Err(PickleError::Unsupported)
        );
    }

    #[test]
    fn decodes_plain_container_reduces() {
        // pickle.dumps(OrderedDict([("a", 1), ("b", [2])]))
        assert_eq!(
            loads(&hex("80049533000000000000008c0b636f6c6c656374696f6e73948c0b4f72646572656444696374949394295294288c0161944b018c0162945d944b0261752e")).unwrap(),
            serde_json::json!({"a": 1, "b": [2]})
        );
        // pickle.dumps(defaultdict(list, {"x": 1}))
        assert_eq!(
            loads(&hex("8004953e000000000000008c0b636f6c6c656374696f6e73948c0b64656661756c74646963749493948c086275696c74696e73948c046c697374949394859452948c0178944b01732e")).unwrap(),
            serde_json::json!({"x": 1})
        );
    }

    #[test]
    fn keeps_nul_characters_for_the_caller_to_strip() {
        // pickle.dumps({"a\x00b": "c\x00d", "n": ["e\x00f"]})
        assert_eq!(
            loads(&hex(
                "8004951e000000000000007d94288c03610062948c03630064948c016e945d948c036500669461752e"
            ))
            .unwrap(),
            serde_json::json!({"a\u{0}b": "c\u{0}d", "n": ["e\u{0}f"]})
        );
    }

    #[test]
    fn empty_and_protocol_zero() {
        // pickle.dumps({}) protocol 0
        assert_eq!(loads(b"(dp0\n.").unwrap(), serde_json::json!({}));
        // pickle.dumps(None)
        assert_eq!(loads(&hex("80044e2e")).unwrap(), Value::Null);
    }
}
