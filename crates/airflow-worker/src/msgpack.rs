//! Minimal MessagePack subset for the Task SDK supervisor protocol.
//!
//! The task-runner wire frames are 4-byte big-endian length + msgpack array
//! (`comms._RequestFrame` / `_ResponseFrame` in Airflow 3.4.1). This codec keeps
//! integers, binary values and ext payloads lossless so captured 3.4.1 frames can
//! be decoded and re-encoded in tests, and converts the payload maps to JSON for
//! the supervisor handlers (datetimes arrive as msgpack timestamp ext -1 and
//! become RFC 3339 strings).

use chrono::{DateTime, SecondsFormat, Utc};

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Nil,
    Bool(bool),
    Int(i64),
    UInt(u64),
    F32(f32),
    F64(f64),
    Str(String),
    Bin(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Ext(i8, Vec<u8>),
}

impl Value {
    pub fn map_get(&self, key: &str) -> Option<&Value> {
        let Value::Map(entries) = self else {
            return None;
        };
        entries
            .iter()
            .find_map(|(candidate, value)| (candidate.as_str() == Some(key)).then_some(value))
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(text) => Some(text),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(value) => Some(*value),
            Value::UInt(value) => i64::try_from(*value).ok(),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(value) => Some(*value),
            _ => None,
        }
    }

    pub fn from_json(value: &serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Value::Nil,
            serde_json::Value::Bool(value) => Value::Bool(*value),
            serde_json::Value::Number(number) => {
                if let Some(value) = number.as_i64() {
                    Value::Int(value)
                } else if let Some(value) = number.as_u64() {
                    Value::UInt(value)
                } else {
                    Value::F64(number.as_f64().unwrap_or(0.0))
                }
            }
            serde_json::Value::String(text) => Value::Str(text.clone()),
            serde_json::Value::Array(items) => {
                Value::Array(items.iter().map(Value::from_json).collect())
            }
            serde_json::Value::Object(object) => Value::Map(
                object
                    .iter()
                    .map(|(key, value)| (Value::Str(key.clone()), Value::from_json(value)))
                    .collect(),
            ),
        }
    }

    /// Convert a decoded request payload to JSON. Timestamp ext values become RFC 3339 strings;
    /// any other ext/bin value is rejected so unsupported payloads fail closed.
    pub fn to_json(&self) -> Result<serde_json::Value, String> {
        Ok(match self {
            Value::Nil => serde_json::Value::Null,
            Value::Bool(value) => serde_json::Value::Bool(*value),
            Value::Int(value) => serde_json::Value::from(*value),
            Value::UInt(value) => serde_json::Value::from(*value),
            Value::F32(value) => serde_json::Number::from_f64(f64::from(*value))
                .map(serde_json::Value::Number)
                .ok_or_else(|| "non-finite float in task message".to_string())?,
            Value::F64(value) => serde_json::Number::from_f64(*value)
                .map(serde_json::Value::Number)
                .ok_or_else(|| "non-finite float in task message".to_string())?,
            Value::Str(text) => serde_json::Value::String(text.clone()),
            Value::Bin(bytes) => {
                return Err(format!(
                    "binary value of {} bytes cannot be converted to JSON",
                    bytes.len()
                ));
            }
            Value::Array(items) => serde_json::Value::Array(
                items
                    .iter()
                    .map(Value::to_json)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            Value::Map(entries) => {
                let mut object = serde_json::Map::new();
                for (key, value) in entries {
                    let Some(key) = key.as_str() else {
                        return Err("message map key is not a string".to_string());
                    };
                    object.insert(key.to_string(), value.to_json()?);
                }
                serde_json::Value::Object(object)
            }
            Value::Ext(-1, payload) => serde_json::Value::String(timestamp_to_rfc3339(payload)?),
            Value::Ext(kind, _) => {
                return Err(format!("unsupported msgpack extension type {kind}"));
            }
        })
    }
}

fn timestamp_to_rfc3339(payload: &[u8]) -> Result<String, String> {
    let (seconds, nanos) = match payload.len() {
        4 => (
            i64::from(u32::from_be_bytes(payload.try_into().expect("4 bytes"))),
            0u32,
        ),
        8 => {
            let raw = u64::from_be_bytes(payload.try_into().expect("8 bytes"));
            ((raw & ((1u64 << 34) - 1)) as i64, (raw >> 34) as u32)
        }
        12 => {
            let nanos = u32::from_be_bytes(payload[..4].try_into().expect("4 bytes"));
            let seconds = i64::from_be_bytes(payload[4..].try_into().expect("8 bytes"));
            (seconds, nanos)
        }
        other => return Err(format!("invalid timestamp ext length {other}")),
    };
    let datetime = DateTime::<Utc>::from_timestamp(seconds, nanos)
        .ok_or_else(|| format!("invalid timestamp ({seconds}, {nanos})"))?;
    Ok(datetime.to_rfc3339_opts(SecondsFormat::AutoSi, true))
}

pub fn decode(bytes: &[u8]) -> Result<Value, String> {
    let mut cursor = Cursor { bytes, pos: 0 };
    let value = cursor.value()?;
    if cursor.pos != bytes.len() {
        return Err(format!(
            "trailing {} bytes after msgpack value",
            bytes.len() - cursor.pos
        ));
    }
    Ok(value)
}

pub fn encode(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    encode_into(value, &mut out);
    out
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Cursor<'_> {
    fn take(&mut self, size: usize) -> Result<&[u8], String> {
        let end = self
            .pos
            .checked_add(size)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| "truncated msgpack frame".to_string())?;
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn be_uint(&mut self, size: usize) -> Result<u64, String> {
        let slice = self.take(size)?;
        Ok(slice
            .iter()
            .fold(0u64, |acc, byte| (acc << 8) | u64::from(*byte)))
    }

    fn string(&mut self, size: usize) -> Result<Value, String> {
        let bytes = self.take(size)?;
        String::from_utf8(bytes.to_vec())
            .map(Value::Str)
            .map_err(|_| "msgpack string is not UTF-8".to_string())
    }

    fn array(&mut self, size: usize) -> Result<Value, String> {
        let mut items = Vec::with_capacity(size.min(1024));
        for _ in 0..size {
            items.push(self.value()?);
        }
        Ok(Value::Array(items))
    }

    fn map(&mut self, size: usize) -> Result<Value, String> {
        let mut entries = Vec::with_capacity(size.min(1024));
        for _ in 0..size {
            entries.push((self.value()?, self.value()?));
        }
        Ok(Value::Map(entries))
    }

    fn ext(&mut self, kind: i8, size: usize) -> Result<Value, String> {
        Ok(Value::Ext(kind, self.take(size)?.to_vec()))
    }

    fn value(&mut self) -> Result<Value, String> {
        let tag = self.u8()?;
        Ok(match tag {
            0x00..=0x7f => Value::Int(i64::from(tag)),
            0x80..=0x8f => self.map(usize::from(tag & 0x0f))?,
            0x90..=0x9f => self.array(usize::from(tag & 0x0f))?,
            0xa0..=0xbf => self.string(usize::from(tag & 0x1f))?,
            0xc0 => Value::Nil,
            0xc2 => Value::Bool(false),
            0xc3 => Value::Bool(true),
            0xc4 => {
                let size = usize::from(self.u8()?);
                Value::Bin(self.take(size)?.to_vec())
            }
            0xc5 => {
                let size = usize::try_from(self.be_uint(2)?).map_err(|_| "size")?;
                Value::Bin(self.take(size)?.to_vec())
            }
            0xc6 => {
                let size = usize::try_from(self.be_uint(4)?).map_err(|_| "size")?;
                Value::Bin(self.take(size)?.to_vec())
            }
            0xc7 => {
                let size = usize::from(self.u8()?);
                let kind = self.u8()? as i8;
                self.ext(kind, size)?
            }
            0xc8 => {
                let size = usize::try_from(self.be_uint(2)?).map_err(|_| "size")?;
                let kind = self.u8()? as i8;
                self.ext(kind, size)?
            }
            0xc9 => {
                let size = usize::try_from(self.be_uint(4)?).map_err(|_| "size")?;
                let kind = self.u8()? as i8;
                self.ext(kind, size)?
            }
            0xca => Value::F32(f32::from_bits(self.be_uint(4)? as u32)),
            0xcb => Value::F64(f64::from_bits(self.be_uint(8)?)),
            0xcc => Value::UInt(self.be_uint(1)?),
            0xcd => Value::UInt(self.be_uint(2)?),
            0xce => Value::UInt(self.be_uint(4)?),
            0xcf => Value::UInt(self.be_uint(8)?),
            0xd0 => Value::Int(self.be_uint(1)? as u8 as i8 as i64),
            0xd1 => Value::Int(self.be_uint(2)? as u16 as i16 as i64),
            0xd2 => Value::Int(self.be_uint(4)? as u32 as i32 as i64),
            0xd3 => Value::Int(self.be_uint(8)? as i64),
            0xd4 => {
                let kind = self.u8()? as i8;
                self.ext(kind, 1)?
            }
            0xd5 => {
                let kind = self.u8()? as i8;
                self.ext(kind, 2)?
            }
            0xd6 => {
                let kind = self.u8()? as i8;
                self.ext(kind, 4)?
            }
            0xd7 => {
                let kind = self.u8()? as i8;
                self.ext(kind, 8)?
            }
            0xd8 => {
                let kind = self.u8()? as i8;
                self.ext(kind, 16)?
            }
            0xd9 => {
                let size = usize::from(self.u8()?);
                self.string(size)?
            }
            0xda => {
                let size = usize::try_from(self.be_uint(2)?).map_err(|_| "size")?;
                self.string(size)?
            }
            0xdb => {
                let size = usize::try_from(self.be_uint(4)?).map_err(|_| "size")?;
                self.string(size)?
            }
            0xdc => {
                let size = usize::try_from(self.be_uint(2)?).map_err(|_| "size")?;
                self.array(size)?
            }
            0xdd => {
                let size = usize::try_from(self.be_uint(4)?).map_err(|_| "size")?;
                self.array(size)?
            }
            0xde => {
                let size = usize::try_from(self.be_uint(2)?).map_err(|_| "size")?;
                self.map(size)?
            }
            0xdf => {
                let size = usize::try_from(self.be_uint(4)?).map_err(|_| "size")?;
                self.map(size)?
            }
            0xe0..=0xff => Value::Int((tag as i8) as i64),
            0xc1 => return Err("reserved msgpack tag 0xc1".to_string()),
        })
    }
}

fn encode_into(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Nil => out.push(0xc0),
        Value::Bool(false) => out.push(0xc2),
        Value::Bool(true) => out.push(0xc3),
        Value::Int(value) if *value >= 0 => encode_into(&Value::UInt(*value as u64), out),
        Value::Int(value) => {
            if *value >= -32 {
                out.push((*value as i8) as u8);
            } else if let Ok(small) = i8::try_from(*value) {
                out.extend_from_slice(&[0xd0, small as u8]);
            } else if let Ok(small) = i16::try_from(*value) {
                out.push(0xd1);
                out.extend_from_slice(&small.to_be_bytes());
            } else if let Ok(small) = i32::try_from(*value) {
                out.push(0xd2);
                out.extend_from_slice(&small.to_be_bytes());
            } else {
                out.push(0xd3);
                out.extend_from_slice(&value.to_be_bytes());
            }
        }
        Value::UInt(value) => {
            if *value <= 0x7f {
                out.push(*value as u8);
            } else if *value <= u64::from(u8::MAX) {
                out.extend_from_slice(&[0xcc, *value as u8]);
            } else if *value <= u64::from(u16::MAX) {
                out.push(0xcd);
                out.extend_from_slice(&(*value as u16).to_be_bytes());
            } else if *value <= u64::from(u32::MAX) {
                out.push(0xce);
                out.extend_from_slice(&(*value as u32).to_be_bytes());
            } else {
                out.push(0xcf);
                out.extend_from_slice(&value.to_be_bytes());
            }
        }
        Value::F32(value) => {
            out.push(0xca);
            out.extend_from_slice(&value.to_bits().to_be_bytes());
        }
        Value::F64(value) => {
            out.push(0xcb);
            out.extend_from_slice(&value.to_bits().to_be_bytes());
        }
        Value::Str(text) => {
            let bytes = text.as_bytes();
            encode_len(bytes.len(), 0xa0, 31, 0xd9, 0xda, 0xdb, out);
            out.extend_from_slice(bytes);
        }
        Value::Bin(bytes) => {
            if bytes.len() <= u8::MAX as usize {
                out.extend_from_slice(&[0xc4, bytes.len() as u8]);
            } else if bytes.len() <= u16::MAX as usize {
                out.push(0xc5);
                out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
            } else {
                out.push(0xc6);
                out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            }
            out.extend_from_slice(bytes);
        }
        Value::Array(items) => {
            encode_len(items.len(), 0x90, 15, 0, 0xdc, 0xdd, out);
            for item in items {
                encode_into(item, out);
            }
        }
        Value::Map(entries) => {
            encode_len(entries.len(), 0x80, 15, 0, 0xde, 0xdf, out);
            for (key, value) in entries {
                encode_into(key, out);
                encode_into(value, out);
            }
        }
        Value::Ext(kind, payload) => {
            match payload.len() {
                1 => out.extend_from_slice(&[0xd4, *kind as u8]),
                2 => out.extend_from_slice(&[0xd5, *kind as u8]),
                4 => out.extend_from_slice(&[0xd6, *kind as u8]),
                8 => out.extend_from_slice(&[0xd7, *kind as u8]),
                16 => out.extend_from_slice(&[0xd8, *kind as u8]),
                size if size <= u8::MAX as usize => {
                    out.extend_from_slice(&[0xc7, size as u8, *kind as u8]);
                }
                size if size <= u16::MAX as usize => {
                    out.push(0xc8);
                    out.extend_from_slice(&(size as u16).to_be_bytes());
                    out.push(*kind as u8);
                }
                size => {
                    out.push(0xc9);
                    out.extend_from_slice(&(size as u32).to_be_bytes());
                    out.push(*kind as u8);
                }
            }
            out.extend_from_slice(payload);
        }
    }
}

fn encode_len(
    len: usize,
    fix_tag: u8,
    fix_max: usize,
    tag8: u8,
    tag16: u8,
    tag32: u8,
    out: &mut Vec<u8>,
) {
    if len <= fix_max {
        out.push(fix_tag | len as u8);
    } else if tag8 != 0 && len <= u8::MAX as usize {
        out.extend_from_slice(&[tag8, len as u8]);
    } else if len <= u16::MAX as usize {
        out.push(tag16);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(tag32);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_primitives_extensions_and_large_integers() {
        let cases = [
            Value::Nil,
            Value::Bool(true),
            Value::Int(-33),
            Value::Int(i64::MIN),
            Value::UInt(u64::MAX),
            Value::UInt(128),
            Value::F64(1.5),
            Value::Str("é".repeat(40)),
            Value::Bin(vec![0, 1, 2, 255]),
            Value::Ext(-1, 0u32.to_be_bytes().to_vec()),
            Value::Ext(
                -1,
                12u32
                    .to_be_bytes()
                    .iter()
                    .chain(&(0i64).to_be_bytes())
                    .copied()
                    .collect(),
            ),
            Value::Array(vec![Value::Int(1), Value::Nil]),
            Value::Map(vec![(Value::Str("a".into()), Value::Int(1))]),
        ];
        for (index, case) in cases.into_iter().enumerate() {
            let encoded = encode(&case);
            assert_eq!(
                decode(&encoded).unwrap_or_else(|err| panic!("case {index} {case:?}: {err}")),
                case
            );
            assert_eq!(
                encode(&decode(&encoded).expect("decode")),
                encoded,
                "case {index}"
            );
        }
    }

    #[test]
    fn timestamp_ext_converts_to_rfc3339() {
        let value = Value::Ext(-1, 0u32.to_be_bytes().to_vec());
        assert_eq!(value.to_json().expect("json"), "1970-01-01T00:00:00Z");
        let seconds = chrono::DateTime::parse_from_rfc3339("2026-11-19T00:00:00Z")
            .expect("date")
            .timestamp() as u32;
        let mut frame = vec![0xd6, 0xff];
        frame.extend_from_slice(&seconds.to_be_bytes());
        let value = decode(&frame).expect("frame");
        assert_eq!(value.to_json().expect("json"), "2026-11-19T00:00:00Z");
    }

    #[test]
    fn unknown_extensions_fail_closed() {
        assert!(Value::Ext(4, vec![1]).to_json().is_err());
        assert!(
            decode(&[0xd4, 0x04, 0x01])
                .expect("decode")
                .to_json()
                .is_err()
        );
    }

    #[test]
    fn round_trips_frames_captured_from_the_airflow_3_4_1_protocol() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/comms-frames.json"))
                .expect("fixture");
        let frames = fixture["frames"].as_array().expect("frames");
        assert!(frames.len() >= 16);
        for frame in frames {
            let name = frame["name"].as_str().expect("name");
            let hex = frame["hex"].as_str().expect("hex");
            let bytes = decode_hex(hex);
            assert!(bytes.len() > 4, "{name}");
            let body = &bytes[4..];
            let value = decode(body).unwrap_or_else(|err| panic!("{name}: {err}"));
            assert_eq!(
                encode(&value),
                body,
                "{name} did not round-trip byte-for-byte"
            );
            let Value::Array(items) = &value else {
                panic!("{name}: frame is not an array");
            };
            let map = items.get(1).expect("body");
            if name == "CodecTypes" {
                assert!(matches!(map.map_get("bin"), Some(Value::Bin(_))));
                assert!(matches!(map.map_get("when"), Some(Value::Ext(-1, _))));
                assert!(
                    matches!(map.map_get("big"), Some(Value::UInt(value)) if *value > i64::MAX as u64)
                );
                assert!(
                    matches!(map.map_get("neg"), Some(Value::Int(value)) if *value < -(1i64 << 32))
                );
            } else {
                let json = map.to_json().unwrap_or_else(|err| panic!("{name}: {err}"));
                assert_eq!(json["type"], name);
            }
        }
    }

    fn decode_hex(text: &str) -> Vec<u8> {
        let bytes = text.as_bytes();
        (0..bytes.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex pair"))
            .collect()
    }
}
