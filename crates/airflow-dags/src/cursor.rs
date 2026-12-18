//! Keyset cursor tokens for the Dag Run and Task Instance list routes.
//!
//! Source: `common/cursors.py:39-164` and the PostgreSQL NULL ordering rules of
//! `common/cursors.py:66-111`. Tokens are URL-safe base64 (unpadded) MessagePack lists of the
//! resolved sort-key values; the `~` prefix marks a backward page.

use base64::Engine;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use serde_json::{Map, Number, Value};
use uuid::Uuid;

use crate::api_error::ApiError;
use crate::dag_list::{Bind, Clause, clause};

/// `EXACT_COUNT_LIMIT` (`common/db/common.py:44`): cursor listings cap their count.
pub(crate) const EXACT_COUNT_LIMIT: i64 = 50_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SortKind {
    Int,
    Float,
    Text,
    Uuid,
    Timestamp,
    Json,
}

#[derive(Debug, Clone)]
pub(crate) struct SortColumn {
    /// The key used to read the boundary row's value in the route's projection.
    pub attr: String,
    /// The bare SQL sort expression (no direction).
    pub sql: String,
    pub desc: bool,
    pub kind: SortKind,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum CursorValue {
    Null,
    Bool(bool),
    Int(i128),
    Float(f64),
    Str(String),
    Timestamp(DateTime<Utc>),
    Array(Vec<CursorValue>),
    Map(Vec<(CursorValue, CursorValue)>),
}

impl CursorValue {
    pub(crate) fn from_json(value: &Value) -> Self {
        match value {
            Value::Null => CursorValue::Null,
            Value::Bool(flag) => CursorValue::Bool(*flag),
            Value::Number(number) => {
                if let Some(value) = number.as_i64() {
                    CursorValue::Int(value as i128)
                } else if let Some(value) = number.as_u64() {
                    CursorValue::Int(value as i128)
                } else {
                    CursorValue::Float(number.as_f64().unwrap_or_default())
                }
            }
            Value::String(text) => CursorValue::Str(text.clone()),
            Value::Array(items) => {
                CursorValue::Array(items.iter().map(CursorValue::from_json).collect())
            }
            Value::Object(map) => CursorValue::Map(
                map.iter()
                    .map(|(key, value)| {
                        (CursorValue::Str(key.clone()), CursorValue::from_json(value))
                    })
                    .collect(),
            ),
        }
    }

    fn to_json(&self) -> Option<Value> {
        match self {
            CursorValue::Null => Some(Value::Null),
            CursorValue::Bool(flag) => Some(Value::Bool(*flag)),
            CursorValue::Int(value) => {
                if let Ok(value) = i64::try_from(*value) {
                    Some(Value::Number(Number::from(value)))
                } else {
                    u64::try_from(*value)
                        .ok()
                        .map(|value| Value::Number(Number::from(value)))
                }
            }
            CursorValue::Float(value) => Number::from_f64(*value).map(Value::Number),
            CursorValue::Str(text) => Some(Value::String(text.clone())),
            CursorValue::Array(items) => items
                .iter()
                .map(CursorValue::to_json)
                .collect::<Option<Vec<_>>>()
                .map(Value::Array),
            CursorValue::Map(entries) => {
                let mut map = Map::new();
                for (key, value) in entries {
                    let CursorValue::Str(key) = key else {
                        return None;
                    };
                    map.insert(key.clone(), value.to_json()?);
                }
                Some(Value::Object(map))
            }
            CursorValue::Timestamp(_) => None,
        }
    }

    pub(crate) fn timestamp(value: Option<DateTime<Utc>>) -> Self {
        value.map_or(CursorValue::Null, CursorValue::Timestamp)
    }

    pub(crate) fn text(value: Option<String>) -> Self {
        value.map_or(CursorValue::Null, CursorValue::Str)
    }
}

pub(crate) fn invalid_token() -> ApiError {
    ApiError::BadRequest("Invalid cursor token".to_string())
}

pub(crate) fn invalid_structure() -> ApiError {
    ApiError::BadRequest("Invalid cursor token structure".to_string())
}

pub(crate) fn shape_mismatch() -> ApiError {
    ApiError::BadRequest("Cursor token does not match current query shape".to_string())
}

/// `parse_cursor` (`cursors.py:133-145`): strip the `~` backward marker.
pub(crate) fn parse_cursor(cursor: &str) -> (&str, bool) {
    match cursor.strip_prefix('~') {
        Some(token) => (token, true),
        None => (cursor, false),
    }
}

pub(crate) fn make_backward_cursor(token: &str) -> String {
    format!("~{token}")
}

pub(crate) fn encode_cursor(values: &[CursorValue]) -> Result<String, ApiError> {
    let mut payload = Vec::new();
    encode_array_header(values.len(), &mut payload);
    for value in values {
        encode_value(value, &mut payload).map_err(|()| invalid_token())?;
    }
    Ok(URL_SAFE_NO_PAD.encode(payload))
}

pub(crate) fn decode_cursor(token: &str) -> Result<Vec<CursorValue>, ApiError> {
    if !token.is_ascii() {
        return Err(invalid_token());
    }
    let mut padded = token.as_bytes().to_vec();
    while !padded.len().is_multiple_of(4) {
        padded.push(b'=');
    }
    let bytes = URL_SAFE.decode(padded).map_err(|_| invalid_token())?;
    let mut position = 0;
    let decoded = decode_value(&bytes, &mut position, 0).map_err(|()| invalid_token())?;
    if position != bytes.len() {
        return Err(invalid_token());
    }
    match decoded {
        CursorValue::Array(values) => Ok(values),
        _ => Err(invalid_structure()),
    }
}

pub(crate) fn order_sql(columns: &[SortColumn], backward: bool) -> String {
    columns
        .iter()
        .map(|column| {
            let descending = column.desc != backward;
            format!("{} {}", column.sql, if descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// `apply_cursor_filter` (`cursors.py:148-176`) under PostgreSQL's native null placement.
pub(crate) fn keyset_clause(
    columns: &[SortColumn],
    values: &[CursorValue],
    backward: bool,
) -> Result<Clause, ApiError> {
    if columns.is_empty() || columns.len() != values.len() {
        return Err(shape_mismatch());
    }
    let (sql, binds) = nested_predicate(columns, values, backward, 0)?;
    Ok(clause(sql, binds))
}

fn nested_predicate(
    columns: &[SortColumn],
    values: &[CursorValue],
    backward: bool,
    index: usize,
) -> Result<(String, Vec<Bind>), ApiError> {
    let column = &columns[index];
    let is_desc = column.desc != backward;
    if index + 1 == columns.len() {
        return bound_clause(column, &values[index], is_desc, true);
    }
    let (non_sql, mut non_binds) = bound_clause(column, &values[index], is_desc, false)?;
    let (strict_sql, strict_binds) = bound_clause(column, &values[index], is_desc, true)?;
    let (inner_sql, inner_binds) = nested_predicate(columns, values, backward, index + 1)?;
    non_binds.extend(strict_binds);
    non_binds.extend(inner_binds);
    Ok((
        format!("({non_sql} AND ({strict_sql} OR {inner_sql}))"),
        non_binds,
    ))
}

fn bound_clause(
    column: &SortColumn,
    value: &CursorValue,
    is_desc: bool,
    strict: bool,
) -> Result<(String, Vec<Bind>), ApiError> {
    // PostgreSQL sorts NULLS LAST for ASC and NULLS FIRST for DESC.
    let nulls_last = !is_desc;
    if matches!(value, CursorValue::Null) {
        return Ok(match (nulls_last, strict) {
            (true, false) => (format!("{} IS NULL", column.sql), Vec::new()),
            (true, true) => ("FALSE".to_string(), Vec::new()),
            (false, false) => ("TRUE".to_string(), Vec::new()),
            (false, true) => (format!("{} IS NOT NULL", column.sql), Vec::new()),
        });
    }
    let operator = match (is_desc, strict) {
        (false, false) => ">=",
        (false, true) => ">",
        (true, false) => "<=",
        (true, true) => "<",
    };
    let placeholder = match column.kind {
        SortKind::Json => "?::jsonb",
        SortKind::Uuid => "?::uuid",
        _ => "?",
    };
    let comparison = format!("{} {operator} {placeholder}", column.sql);
    let bind = bind_value(column.kind, value)?;
    if nulls_last {
        Ok((
            format!("({comparison} OR {} IS NULL)", column.sql),
            vec![bind],
        ))
    } else {
        Ok((comparison, vec![bind]))
    }
}

fn bind_value(kind: SortKind, value: &CursorValue) -> Result<Bind, ApiError> {
    match (kind, value) {
        (SortKind::Text, CursorValue::Str(text)) => Ok(Bind::Text(text.clone())),
        (SortKind::Int, CursorValue::Int(value)) => i32::try_from(*value)
            .map(Bind::Int)
            .map_err(|_| invalid_token()),
        (SortKind::Float, CursorValue::Float(value)) => Ok(Bind::Float(*value)),
        (SortKind::Float, CursorValue::Int(value)) => Ok(Bind::Float(*value as f64)),
        (SortKind::Uuid, CursorValue::Str(text)) => Uuid::parse_str(text)
            .map(|value| Bind::Text(value.to_string()))
            .map_err(|_| invalid_token()),
        (SortKind::Timestamp, CursorValue::Timestamp(value)) => Ok(Bind::Timestamp(*value)),
        (SortKind::Json, value) => {
            let json = value.to_json().ok_or_else(invalid_token)?;
            let text = serde_json::to_string(&json).map_err(|_| invalid_token())?;
            Ok(Bind::Text(text))
        }
        _ => Err(invalid_token()),
    }
}

fn encode_value(value: &CursorValue, out: &mut Vec<u8>) -> Result<(), ()> {
    match value {
        CursorValue::Null => out.push(0xc0),
        CursorValue::Bool(false) => out.push(0xc2),
        CursorValue::Bool(true) => out.push(0xc3),
        CursorValue::Int(value) => encode_int(*value, out)?,
        CursorValue::Float(value) => {
            out.push(0xcb);
            out.extend_from_slice(&value.to_be_bytes());
        }
        CursorValue::Str(text) => encode_str(text, out),
        CursorValue::Timestamp(value) => encode_timestamp(*value, out),
        CursorValue::Array(items) => {
            encode_array_header(items.len(), out);
            for item in items {
                encode_value(item, out)?;
            }
        }
        CursorValue::Map(entries) => {
            encode_map_header(entries.len(), out);
            for (key, value) in entries {
                encode_value(key, out)?;
                encode_value(value, out)?;
            }
        }
    }
    Ok(())
}

fn encode_int(value: i128, out: &mut Vec<u8>) -> Result<(), ()> {
    if value >= 0 {
        if value <= 127 {
            out.push(value as u8);
        } else if value <= u8::MAX as i128 {
            out.extend_from_slice(&[0xcc, value as u8]);
        } else if value <= u16::MAX as i128 {
            out.push(0xcd);
            out.extend_from_slice(&(value as u16).to_be_bytes());
        } else if value <= u32::MAX as i128 {
            out.push(0xce);
            out.extend_from_slice(&(value as u32).to_be_bytes());
        } else if value <= u64::MAX as i128 {
            out.push(0xcf);
            out.extend_from_slice(&(value as u64).to_be_bytes());
        } else {
            return Err(());
        }
    } else if value >= -32 {
        out.push(value as i8 as u8);
    } else if value >= i8::MIN as i128 {
        out.push(0xd0);
        out.extend_from_slice(&(value as i8).to_be_bytes());
    } else if value >= i16::MIN as i128 {
        out.push(0xd1);
        out.extend_from_slice(&(value as i16).to_be_bytes());
    } else if value >= i32::MIN as i128 {
        out.push(0xd2);
        out.extend_from_slice(&(value as i32).to_be_bytes());
    } else if value >= i64::MIN as i128 {
        out.push(0xd3);
        out.extend_from_slice(&(value as i64).to_be_bytes());
    } else {
        return Err(());
    }
    Ok(())
}

fn encode_array_header(len: usize, out: &mut Vec<u8>) {
    if len <= 15 {
        out.push(0x90 | len as u8);
    } else if len <= u16::MAX as usize {
        out.push(0xdc);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(0xdd);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

fn encode_map_header(len: usize, out: &mut Vec<u8>) {
    if len <= 15 {
        out.push(0x80 | len as u8);
    } else if len <= u16::MAX as usize {
        out.push(0xde);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(0xdf);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

fn encode_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    if bytes.len() <= 31 {
        out.push(0xa0 | bytes.len() as u8);
    } else if bytes.len() <= u8::MAX as usize {
        out.extend_from_slice(&[0xd9, bytes.len() as u8]);
    } else if bytes.len() <= u16::MAX as usize {
        out.push(0xda);
        out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    } else {
        out.push(0xdb);
        out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    }
    out.extend_from_slice(bytes);
}

fn encode_str(text: &str, out: &mut Vec<u8>) {
    encode_bytes(text.as_bytes(), out);
}

fn encode_timestamp(value: DateTime<Utc>, out: &mut Vec<u8>) {
    let seconds = value.timestamp();
    let nanos = value.timestamp_subsec_nanos();
    if nanos == 0 && (0..=u32::MAX as i64).contains(&seconds) {
        out.extend_from_slice(&[0xd6, 0xff]);
        out.extend_from_slice(&(seconds as u32).to_be_bytes());
    } else if (0..(1i64 << 34)).contains(&seconds) && nanos < (1u32 << 30) {
        out.extend_from_slice(&[0xd7, 0xff]);
        let packed = ((nanos as u64) << 34) | seconds as u64;
        out.extend_from_slice(&packed.to_be_bytes());
    } else {
        out.extend_from_slice(&[0xc7, 0x0c, 0xff]);
        out.extend_from_slice(&nanos.to_be_bytes());
        out.extend_from_slice(&seconds.to_be_bytes());
    }
}

fn take<const N: usize>(bytes: &[u8], position: &mut usize) -> Result<[u8; N], ()> {
    let end = position.checked_add(N).ok_or(())?;
    let slice = bytes.get(*position..end).ok_or(())?;
    *position = end;
    slice.try_into().map_err(|_| ())
}

fn decode_value(bytes: &[u8], position: &mut usize, depth: usize) -> Result<CursorValue, ()> {
    if depth > 64 {
        return Err(());
    }
    let tag = take::<1>(bytes, position)?[0];
    match tag {
        0x00..=0x7f => Ok(CursorValue::Int(tag as i128)),
        0xe0..=0xff => Ok(CursorValue::Int((tag as i8) as i128)),
        0x80..=0x8f => decode_map(bytes, position, (tag & 0x0f) as usize, depth),
        0x90..=0x9f => decode_array(bytes, position, (tag & 0x0f) as usize, depth),
        0xa0..=0xbf => decode_string(bytes, position, (tag & 0x1f) as usize),
        0xc0 => Ok(CursorValue::Null),
        0xc2 => Ok(CursorValue::Bool(false)),
        0xc3 => Ok(CursorValue::Bool(true)),
        0xca => Ok(CursorValue::Float(
            f32::from_be_bytes(take::<4>(bytes, position)?) as f64,
        )),
        0xcb => Ok(CursorValue::Float(f64::from_be_bytes(take::<8>(
            bytes, position,
        )?))),
        0xcc => Ok(CursorValue::Int(take::<1>(bytes, position)?[0] as i128)),
        0xcd => Ok(CursorValue::Int(
            u16::from_be_bytes(take::<2>(bytes, position)?) as i128,
        )),
        0xce => Ok(CursorValue::Int(
            u32::from_be_bytes(take::<4>(bytes, position)?) as i128,
        )),
        0xcf => Ok(CursorValue::Int(
            u64::from_be_bytes(take::<8>(bytes, position)?) as i128,
        )),
        0xd0 => Ok(CursorValue::Int(
            i8::from_be_bytes(take::<1>(bytes, position)?) as i128,
        )),
        0xd1 => Ok(CursorValue::Int(
            i16::from_be_bytes(take::<2>(bytes, position)?) as i128,
        )),
        0xd2 => Ok(CursorValue::Int(
            i32::from_be_bytes(take::<4>(bytes, position)?) as i128,
        )),
        0xd3 => Ok(CursorValue::Int(
            i64::from_be_bytes(take::<8>(bytes, position)?) as i128,
        )),
        0xd4..=0xd8 => {
            let len = 1usize << (tag - 0xd4);
            let ext = i8::from_be_bytes(take::<1>(bytes, position)?);
            let payload = take_slice(bytes, position, len)?;
            match (ext, len) {
                (-1, 4) => timestamp32(payload),
                (-1, 8) => timestamp64(payload),
                _ => Err(()),
            }
        }
        0xd9 => {
            let len = take::<1>(bytes, position)?[0] as usize;
            decode_string(bytes, position, len)
        }
        0xda => {
            let len = u16::from_be_bytes(take::<2>(bytes, position)?) as usize;
            decode_string(bytes, position, len)
        }
        0xdb => {
            let len = u32::from_be_bytes(take::<4>(bytes, position)?) as usize;
            decode_string(bytes, position, len)
        }
        0xdc => {
            let len = u16::from_be_bytes(take::<2>(bytes, position)?) as usize;
            decode_array(bytes, position, len, depth)
        }
        0xdd => {
            let len = u32::from_be_bytes(take::<4>(bytes, position)?) as usize;
            decode_array(bytes, position, len, depth)
        }
        0xde => {
            let len = u16::from_be_bytes(take::<2>(bytes, position)?) as usize;
            decode_map(bytes, position, len, depth)
        }
        0xdf => {
            let len = u32::from_be_bytes(take::<4>(bytes, position)?) as usize;
            decode_map(bytes, position, len, depth)
        }
        0xc7 => {
            let len = take::<1>(bytes, position)?[0] as usize;
            let ext = i8::from_be_bytes(take::<1>(bytes, position)?);
            let payload = take_slice(bytes, position, len)?;
            match (ext, len) {
                (-1, 4) => timestamp32(payload),
                (-1, 8) => timestamp64(payload),
                (-1, 12) => timestamp96(payload),
                _ => Err(()),
            }
        }
        0xc4 => {
            let len = take::<1>(bytes, position)?[0] as usize;
            take_slice(bytes, position, len)?;
            Err(())
        }
        0xc5 => {
            let len = u16::from_be_bytes(take::<2>(bytes, position)?) as usize;
            take_slice(bytes, position, len)?;
            Err(())
        }
        0xc6 => {
            let len = u32::from_be_bytes(take::<4>(bytes, position)?) as usize;
            take_slice(bytes, position, len)?;
            Err(())
        }
        _ => Err(()),
    }
}

fn take_slice<'a>(bytes: &'a [u8], position: &mut usize, len: usize) -> Result<&'a [u8], ()> {
    let end = position.checked_add(len).ok_or(())?;
    let slice = bytes.get(*position..end).ok_or(())?;
    *position = end;
    Ok(slice)
}

fn decode_string(bytes: &[u8], position: &mut usize, len: usize) -> Result<CursorValue, ()> {
    let payload = take_slice(bytes, position, len)?;
    let text = std::str::from_utf8(payload).map_err(|_| ())?;
    Ok(CursorValue::Str(text.to_string()))
}

fn decode_array(
    bytes: &[u8],
    position: &mut usize,
    len: usize,
    depth: usize,
) -> Result<CursorValue, ()> {
    if len > bytes.len().saturating_sub(*position) {
        return Err(());
    }
    let mut items = Vec::with_capacity(len);
    for _ in 0..len {
        items.push(decode_value(bytes, position, depth + 1)?);
    }
    Ok(CursorValue::Array(items))
}

fn decode_map(
    bytes: &[u8],
    position: &mut usize,
    len: usize,
    depth: usize,
) -> Result<CursorValue, ()> {
    if len.saturating_mul(2) > bytes.len().saturating_sub(*position) {
        return Err(());
    }
    let mut entries = Vec::with_capacity(len);
    for _ in 0..len {
        let key = decode_value(bytes, position, depth + 1)?;
        let value = decode_value(bytes, position, depth + 1)?;
        entries.push((key, value));
    }
    Ok(CursorValue::Map(entries))
}

fn timestamp_from(seconds: i64, nanos: u32) -> Result<CursorValue, ()> {
    if nanos >= 1_000_000_000 {
        return Err(());
    }
    DateTime::from_timestamp(seconds, nanos)
        .map(CursorValue::Timestamp)
        .ok_or(())
}

fn timestamp32(payload: &[u8]) -> Result<CursorValue, ()> {
    let bytes: [u8; 4] = payload.try_into().map_err(|_| ())?;
    timestamp_from(u32::from_be_bytes(bytes) as i64, 0)
}

fn timestamp64(payload: &[u8]) -> Result<CursorValue, ()> {
    let bytes: [u8; 8] = payload.try_into().map_err(|_| ())?;
    let packed = u64::from_be_bytes(bytes);
    let nanos = (packed >> 34) as u32;
    let seconds = (packed & ((1u64 << 34) - 1)) as i64;
    timestamp_from(seconds, nanos)
}

fn timestamp96(payload: &[u8]) -> Result<CursorValue, ()> {
    let nanos: [u8; 4] = payload.get(..4).ok_or(())?.try_into().map_err(|_| ())?;
    let seconds: [u8; 8] = payload.get(4..12).ok_or(())?.try_into().map_err(|_| ())?;
    timestamp_from(i64::from_be_bytes(seconds), u32::from_be_bytes(nanos))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(values: &[CursorValue]) -> String {
        encode_cursor(values).expect("encodes")
    }

    #[test]
    fn msgpack_matches_msgspec_scalar_encodings() {
        assert_eq!(token(&[CursorValue::Int(0)]), "kQA");
        assert_eq!(token(&[CursorValue::Int(127)]), "kX8");
        assert_eq!(token(&[CursorValue::Int(128)]), "kcyA");
        assert_eq!(token(&[CursorValue::Int(256)]), "kc0BAA");
        assert_eq!(token(&[CursorValue::Int(-33)]), "kdDf");
        assert_eq!(token(&[CursorValue::Int(-129)]), "kdH_fw");
        assert_eq!(token(&[CursorValue::Null]), "kcA");
        assert_eq!(token(&[CursorValue::Bool(true)]), "kcM");
        assert_eq!(token(&[CursorValue::Float(1.5)]), "kcs_-AAAAAAAAA");
        assert_eq!(token(&[CursorValue::Str("x".into())]), "kaF4");
        assert_eq!(
            token(&[CursorValue::Str(
                "11111111-1111-4111-8111-111111111111".into()
            )]),
            "kdkkMTExMTExMTEtMTExMS00MTExLTgxMTEtMTExMTExMTExMTEx"
        );
    }

    #[test]
    fn timestamps_match_msgspec_extensions_and_round_trip() {
        let utc = DateTime::from_timestamp(1_795_009_536, 0).unwrap();
        assert_eq!(token(&[CursorValue::Timestamp(utc)]), "kdb_av2sAA");
        let micro = DateTime::from_timestamp(1_795_009_536, 1_000).unwrap();
        let encoded = token(&[CursorValue::Timestamp(micro)]);
        assert_eq!(encoded, "kdf_AAAPoGr9rAA");
        let old = DateTime::from_timestamp(-315_619_200, 0).unwrap();
        let encoded = token(&[CursorValue::Timestamp(old)]);
        assert!(encoded.starts_with("kccM"));
        let decoded = decode_cursor(&encoded).unwrap();
        assert_eq!(decoded, vec![CursorValue::Timestamp(old)]);
        let decoded = decode_cursor(&token(&[CursorValue::Timestamp(micro)])).unwrap();
        assert_eq!(decoded, vec![CursorValue::Timestamp(micro)]);
    }

    #[test]
    fn decode_rejects_bad_base64_msgpack_and_non_lists() {
        assert_eq!(
            decode_cursor("this-is-not-valid").unwrap_err().body(),
            r#"{"detail":"Invalid cursor token"}"#
        );
        let raw = URL_SAFE_NO_PAD.encode(b"not-msgpack");
        assert_eq!(
            decode_cursor(&raw).unwrap_err().body(),
            r#"{"detail":"Invalid cursor token"}"#
        );
        assert_eq!(
            decode_cursor("").unwrap_err().body(),
            r#"{"detail":"Invalid cursor token"}"#
        );
        // Top-level map is valid msgpack but not a list.
        assert_eq!(
            decode_cursor("gaFhAQ").unwrap_err().body(),
            r#"{"detail":"Invalid cursor token structure"}"#
        );
        // A bare scalar token decodes as valid msgpack but fails the list shape.
        assert_eq!(
            decode_cursor("wA").unwrap_err().body(),
            r#"{"detail":"Invalid cursor token structure"}"#
        );
    }

    #[test]
    fn nested_keyset_predicates_follow_postgres_null_placement() {
        let columns = vec![
            SortColumn {
                attr: "start_date".into(),
                sql: "ti.start_date".into(),
                desc: false,
                kind: SortKind::Timestamp,
            },
            SortColumn {
                attr: "id".into(),
                sql: "ti.id".into(),
                desc: false,
                kind: SortKind::Uuid,
            },
        ];
        let stamp = DateTime::from_timestamp(1_795_009_536, 0).unwrap();
        let id = "019462ab-1234-5678-9abc-def012345678".to_string();
        let values = vec![CursorValue::Timestamp(stamp), CursorValue::Str(id.clone())];
        let clause = keyset_clause(&columns, &values, false).unwrap();
        assert_eq!(
            clause.sql,
            "((ti.start_date >= ? OR ti.start_date IS NULL) AND ((ti.start_date > ? OR ti.start_date IS NULL) OR (ti.id > ?::uuid OR ti.id IS NULL)))"
        );
        assert_eq!(clause.binds.len(), 3);
        assert!(
            matches!(&clause.binds[2], Bind::Text(value) if value == "019462ab-1234-5678-9abc-def012345678")
        );

        let backward = keyset_clause(&columns, &values, true).unwrap();
        assert_eq!(
            backward.sql,
            "(ti.start_date <= ? AND (ti.start_date < ? OR ti.id < ?::uuid))"
        );

        let desc_columns = vec![
            SortColumn {
                attr: "start_date".into(),
                sql: "ti.start_date".into(),
                desc: true,
                kind: SortKind::Timestamp,
            },
            SortColumn {
                attr: "id".into(),
                sql: "ti.id".into(),
                desc: true,
                kind: SortKind::Uuid,
            },
        ];
        let clause = keyset_clause(&desc_columns, &values, false).unwrap();
        assert_eq!(
            clause.sql,
            "(ti.start_date <= ? AND (ti.start_date < ? OR ti.id < ?::uuid))"
        );

        let null_values = vec![CursorValue::Null, CursorValue::Str(id)];
        let clause = keyset_clause(&columns, &null_values, false).unwrap();
        assert_eq!(
            clause.sql,
            "(ti.start_date IS NULL AND (FALSE OR (ti.id > ?::uuid OR ti.id IS NULL)))"
        );
        assert_eq!(clause.binds.len(), 1);
        let clause = keyset_clause(&desc_columns, &null_values, false).unwrap();
        assert_eq!(
            clause.sql,
            "(TRUE AND (ti.start_date IS NOT NULL OR ti.id < ?::uuid))"
        );
    }

    #[test]
    fn invalid_uuid_and_shape_are_400s() {
        let columns = vec![SortColumn {
            attr: "id".into(),
            sql: "ti.id".into(),
            desc: false,
            kind: SortKind::Uuid,
        }];
        let err =
            keyset_clause(&columns, &[CursorValue::Str("not-a-uuid".into())], false).unwrap_err();
        assert_eq!(err.status(), 400);
        assert_eq!(err.body(), r#"{"detail":"Invalid cursor token"}"#);
        let err = keyset_clause(&columns, &[], false).unwrap_err();
        assert_eq!(
            err.body(),
            r#"{"detail":"Cursor token does not match current query shape"}"#
        );
    }
}
