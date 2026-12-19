//! Keyset cursor tokens for the Event Log list route.
//!
//! Source: `airflow-core/src/airflow/api_fastapi/common/cursors.py` of Airflow 3.4.1 and the
//! PostgreSQL NULL ordering rules it documents. Tokens are URL-safe unpadded base64 MessagePack
//! lists; the `~` prefix marks a backward page.

use base64::Engine;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};

pub(crate) const EXACT_COUNT_LIMIT: i64 = 50_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SortKind {
    Int,
    Text,
    Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SortColumn {
    pub column: &'static str,
    pub desc: bool,
    pub kind: SortKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CursorValue {
    Null,
    Int(i128),
    Str(String),
    Timestamp(DateTime<Utc>),
    Unsupported,
}

impl CursorValue {
    pub(crate) fn text(value: Option<String>) -> Self {
        value.map_or(Self::Null, Self::Str)
    }

    pub(crate) fn timestamp(value: Option<DateTime<Utc>>) -> Self {
        value.map_or(Self::Null, Self::Timestamp)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CursorError {
    InvalidToken,
    InvalidStructure,
    ShapeMismatch,
}

impl CursorError {
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::InvalidToken => "Invalid cursor token",
            Self::InvalidStructure => "Invalid cursor token structure",
            Self::ShapeMismatch => "Cursor token does not match current query shape",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreparedCursor {
    pub backward: bool,
    pub raw_non_empty: bool,
    pub values: Vec<CursorValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CursorBind {
    Int(i64),
    Text(String),
    Timestamp(DateTime<Utc>),
}

pub(crate) fn parse_cursor(cursor: &str) -> (&str, bool) {
    match cursor.strip_prefix('~') {
        Some(token) => (token, true),
        None => (cursor, false),
    }
}

pub(crate) fn make_backward_cursor(token: &str) -> String {
    format!("~{token}")
}

pub(crate) fn prepare_cursor(
    raw: &str,
    columns: &[SortColumn],
) -> Result<PreparedCursor, CursorError> {
    if raw.is_empty() {
        return Ok(PreparedCursor {
            backward: false,
            raw_non_empty: false,
            values: Vec::new(),
        });
    }
    let (token, backward) = parse_cursor(raw);
    let values = decode_cursor(token)?;
    if values.len() != columns.len() {
        return Err(CursorError::ShapeMismatch);
    }
    for (value, column) in values.iter().zip(columns) {
        if !matches!(value, CursorValue::Null) && bind_value(column.kind, value).is_err() {
            return Err(CursorError::InvalidToken);
        }
    }
    Ok(PreparedCursor {
        backward,
        raw_non_empty: true,
        values,
    })
}

pub(crate) fn order_sql(columns: &[SortColumn], backward: bool) -> String {
    columns
        .iter()
        .map(|column| {
            let descending = column.desc != backward;
            format!(
                "{} {}",
                column.column,
                if descending { "desc" } else { "asc" }
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn keyset_predicate(
    columns: &[SortColumn],
    values: &[CursorValue],
    backward: bool,
    bind: &mut impl FnMut(CursorBind) -> String,
) -> Result<String, CursorError> {
    if columns.is_empty() || columns.len() != values.len() {
        return Err(CursorError::ShapeMismatch);
    }
    nested_predicate(columns, values, backward, 0, bind)
}

fn nested_predicate(
    columns: &[SortColumn],
    values: &[CursorValue],
    backward: bool,
    index: usize,
    bind: &mut impl FnMut(CursorBind) -> String,
) -> Result<String, CursorError> {
    let column = &columns[index];
    let is_desc = column.desc != backward;
    if index + 1 == columns.len() {
        return bound_clause(column, &values[index], is_desc, true, bind);
    }
    let non_strict = bound_clause(column, &values[index], is_desc, false, bind)?;
    let strict = bound_clause(column, &values[index], is_desc, true, bind)?;
    let inner = nested_predicate(columns, values, backward, index + 1, bind)?;
    Ok(format!("({non_strict} AND ({strict} OR {inner}))"))
}

fn bound_clause(
    column: &SortColumn,
    value: &CursorValue,
    is_desc: bool,
    strict: bool,
    bind: &mut impl FnMut(CursorBind) -> String,
) -> Result<String, CursorError> {
    // PostgreSQL sorts NULLS LAST for ASC and NULLS FIRST for DESC.
    match value {
        CursorValue::Unsupported => return Err(CursorError::InvalidToken),
        CursorValue::Null => {
            let nulls_last = !is_desc;
            return Ok(match (nulls_last, strict) {
                (true, false) => format!("{} IS NULL", column.column),
                (true, true) => "FALSE".to_string(),
                (false, false) => "TRUE".to_string(),
                (false, true) => format!("{} IS NOT NULL", column.column),
            });
        }
        _ => {}
    }
    let nulls_last = !is_desc;
    let operator = match (is_desc, strict) {
        (false, false) => ">=",
        (false, true) => ">",
        (true, false) => "<=",
        (true, true) => "<",
    };
    let placeholder = bind(bind_value(column.kind, value)?);
    let comparison = format!("{} {operator} {placeholder}", column.column);
    if nulls_last {
        Ok(format!("({comparison} OR {} IS NULL)", column.column))
    } else {
        Ok(comparison)
    }
}

fn bind_value(kind: SortKind, value: &CursorValue) -> Result<CursorBind, CursorError> {
    match (kind, value) {
        (SortKind::Int, CursorValue::Int(value)) => i64::try_from(*value)
            .map(CursorBind::Int)
            .map_err(|_| CursorError::InvalidToken),
        (SortKind::Text, CursorValue::Str(text)) => Ok(CursorBind::Text(text.clone())),
        (SortKind::Timestamp, CursorValue::Timestamp(value)) => Ok(CursorBind::Timestamp(*value)),
        _ => Err(CursorError::InvalidToken),
    }
}

pub(crate) fn encode_cursor(values: &[CursorValue]) -> String {
    let mut payload = Vec::new();
    encode_array_header(values.len(), &mut payload);
    for value in values {
        encode_value(value, &mut payload).expect("event-log cursor values always encode");
    }
    URL_SAFE_NO_PAD.encode(payload)
}

fn encode_value(value: &CursorValue, out: &mut Vec<u8>) -> Result<(), ()> {
    match value {
        CursorValue::Null => out.push(0xc0),
        CursorValue::Int(value) => encode_int(*value, out)?,
        CursorValue::Str(text) => encode_str(text, out),
        CursorValue::Timestamp(value) => encode_timestamp(*value, out),
        CursorValue::Unsupported => return Err(()),
    }
    Ok(())
}

pub(crate) fn decode_cursor(token: &str) -> Result<Vec<CursorValue>, CursorError> {
    if !token.is_ascii() {
        return Err(CursorError::InvalidToken);
    }
    let mut padded = token.as_bytes().to_vec();
    while !padded.len().is_multiple_of(4) {
        padded.push(b'=');
    }
    let bytes = URL_SAFE
        .decode(padded)
        .map_err(|_| CursorError::InvalidToken)?;
    let mut position = 0;
    let decoded = decode_raw(&bytes, &mut position, 0).map_err(|()| CursorError::InvalidToken)?;
    if position != bytes.len() {
        return Err(CursorError::InvalidToken);
    }
    match decoded {
        Raw::Array(values) => Ok(values
            .into_iter()
            .map(|value| match value {
                Raw::Null => CursorValue::Null,
                Raw::Int(value) => CursorValue::Int(value),
                Raw::Str(text) => CursorValue::Str(text),
                Raw::Timestamp(value) => CursorValue::Timestamp(value),
                Raw::Array(_) | Raw::Other => CursorValue::Unsupported,
            })
            .collect()),
        Raw::Null | Raw::Int(_) | Raw::Str(_) | Raw::Timestamp(_) | Raw::Other => {
            Err(CursorError::InvalidStructure)
        }
    }
}

enum Raw {
    Null,
    Int(i128),
    Str(String),
    Timestamp(DateTime<Utc>),
    Array(Vec<Raw>),
    Other,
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

fn encode_str(text: &str, out: &mut Vec<u8>) {
    let bytes = text.as_bytes();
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

fn take_slice<'a>(bytes: &'a [u8], position: &mut usize, len: usize) -> Result<&'a [u8], ()> {
    let end = position.checked_add(len).ok_or(())?;
    let slice = bytes.get(*position..end).ok_or(())?;
    *position = end;
    Ok(slice)
}

fn decode_raw(bytes: &[u8], position: &mut usize, depth: usize) -> Result<Raw, ()> {
    if depth > 64 {
        return Err(());
    }
    let tag = take::<1>(bytes, position)?[0];
    match tag {
        0x00..=0x7f => Ok(Raw::Int(tag as i128)),
        0xe0..=0xff => Ok(Raw::Int((tag as i8) as i128)),
        0x80..=0x8f => decode_map(bytes, position, (tag & 0x0f) as usize, depth),
        0x90..=0x9f => decode_array(bytes, position, (tag & 0x0f) as usize, depth),
        0xa0..=0xbf => decode_string(bytes, position, (tag & 0x1f) as usize),
        0xc0 => Ok(Raw::Null),
        0xc1 => Err(()),
        0xc2 | 0xc3 => Ok(Raw::Other),
        0xca => {
            take::<4>(bytes, position)?;
            Ok(Raw::Other)
        }
        0xcb => {
            take::<8>(bytes, position)?;
            Ok(Raw::Other)
        }
        0xcc => Ok(Raw::Int(take::<1>(bytes, position)?[0] as i128)),
        0xcd => Ok(Raw::Int(
            u16::from_be_bytes(take::<2>(bytes, position)?) as i128
        )),
        0xce => Ok(Raw::Int(
            u32::from_be_bytes(take::<4>(bytes, position)?) as i128
        )),
        0xcf => Ok(Raw::Int(
            u64::from_be_bytes(take::<8>(bytes, position)?) as i128
        )),
        0xd0 => Ok(Raw::Int(
            i8::from_be_bytes(take::<1>(bytes, position)?) as i128
        )),
        0xd1 => Ok(Raw::Int(
            i16::from_be_bytes(take::<2>(bytes, position)?) as i128
        )),
        0xd2 => Ok(Raw::Int(
            i32::from_be_bytes(take::<4>(bytes, position)?) as i128
        )),
        0xd3 => Ok(Raw::Int(
            i64::from_be_bytes(take::<8>(bytes, position)?) as i128
        )),
        0xd4..=0xd8 => {
            let len = 1usize << (tag - 0xd4);
            let ext = i8::from_be_bytes(take::<1>(bytes, position)?);
            let payload = take_slice(bytes, position, len)?;
            decode_ext(ext, payload)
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
        0xc4 => {
            let len = take::<1>(bytes, position)?[0] as usize;
            take_slice(bytes, position, len)?;
            Ok(Raw::Other)
        }
        0xc5 => {
            let len = u16::from_be_bytes(take::<2>(bytes, position)?) as usize;
            take_slice(bytes, position, len)?;
            Ok(Raw::Other)
        }
        0xc6 => {
            let len = u32::from_be_bytes(take::<4>(bytes, position)?) as usize;
            take_slice(bytes, position, len)?;
            Ok(Raw::Other)
        }
        0xc7 => {
            let len = take::<1>(bytes, position)?[0] as usize;
            let ext = i8::from_be_bytes(take::<1>(bytes, position)?);
            let payload = take_slice(bytes, position, len)?;
            decode_ext(ext, payload)
        }
        0xc8 => {
            let len = u16::from_be_bytes(take::<2>(bytes, position)?) as usize;
            let ext = i8::from_be_bytes(take::<1>(bytes, position)?);
            let payload = take_slice(bytes, position, len)?;
            decode_ext(ext, payload)
        }
        0xc9 => {
            let len = u32::from_be_bytes(take::<4>(bytes, position)?) as usize;
            let ext = i8::from_be_bytes(take::<1>(bytes, position)?);
            let payload = take_slice(bytes, position, len)?;
            decode_ext(ext, payload)
        }
    }
}

fn decode_ext(ext: i8, payload: &[u8]) -> Result<Raw, ()> {
    if ext != -1 {
        return Ok(Raw::Other);
    }
    match payload.len() {
        4 => {
            let bytes: [u8; 4] = payload.try_into().map_err(|_| ())?;
            Ok(Raw::Timestamp(timestamp_from(
                u32::from_be_bytes(bytes) as i64,
                0,
            )?))
        }
        8 => {
            let bytes: [u8; 8] = payload.try_into().map_err(|_| ())?;
            let packed = u64::from_be_bytes(bytes);
            let nanos = (packed >> 34) as u32;
            let seconds = (packed & ((1u64 << 34) - 1)) as i64;
            Ok(Raw::Timestamp(timestamp_from(seconds, nanos)?))
        }
        12 => {
            let nanos: [u8; 4] = payload.get(..4).ok_or(())?.try_into().map_err(|_| ())?;
            let seconds: [u8; 8] = payload.get(4..12).ok_or(())?.try_into().map_err(|_| ())?;
            Ok(Raw::Timestamp(timestamp_from(
                i64::from_be_bytes(seconds),
                u32::from_be_bytes(nanos),
            )?))
        }
        _ => Ok(Raw::Other),
    }
}

fn timestamp_from(seconds: i64, nanos: u32) -> Result<DateTime<Utc>, ()> {
    if nanos >= 1_000_000_000 {
        return Err(());
    }
    DateTime::from_timestamp(seconds, nanos).ok_or(())
}

fn decode_string(bytes: &[u8], position: &mut usize, len: usize) -> Result<Raw, ()> {
    let payload = take_slice(bytes, position, len)?;
    let text = std::str::from_utf8(payload).map_err(|_| ())?;
    Ok(Raw::Str(text.to_string()))
}

fn decode_array(bytes: &[u8], position: &mut usize, len: usize, depth: usize) -> Result<Raw, ()> {
    if len > bytes.len().saturating_sub(*position) {
        return Err(());
    }
    let mut items = Vec::with_capacity(len);
    for _ in 0..len {
        items.push(decode_raw(bytes, position, depth + 1)?);
    }
    Ok(Raw::Array(items))
}

fn decode_map(bytes: &[u8], position: &mut usize, len: usize, depth: usize) -> Result<Raw, ()> {
    if len.saturating_mul(2) > bytes.len().saturating_sub(*position) {
        return Err(());
    }
    for _ in 0..len {
        decode_raw(bytes, position, depth + 1)?;
        decode_raw(bytes, position, depth + 1)?;
    }
    Ok(Raw::Other)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(values: &[CursorValue]) -> String {
        encode_cursor(values)
    }

    #[test]
    fn msgpack_matches_msgspec_scalar_encodings() {
        assert_eq!(token(&[CursorValue::Int(0)]), "kQA");
        assert_eq!(token(&[CursorValue::Int(127)]), "kX8");
        assert_eq!(token(&[CursorValue::Int(128)]), "kcyA");
        assert_eq!(token(&[CursorValue::Int(256)]), "kc0BAA");
        assert_eq!(token(&[CursorValue::Int(600000)]), "kc4ACSfA");
        assert_eq!(token(&[CursorValue::Int(-33)]), "kdDf");
        assert_eq!(token(&[CursorValue::Int(-129)]), "kdH_fw");
        assert_eq!(token(&[CursorValue::Null]), "kcA");
        assert_eq!(token(&[CursorValue::Str("x".into())]), "kaF4");
        assert_eq!(token(&[CursorValue::Str("hello".into())]), "kaVoZWxsbw");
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
        let whole = DateTime::from_timestamp(1_768_456_800, 0).unwrap();
        assert_eq!(token(&[CursorValue::Timestamp(whole)]), "kdb_aWiCYA");
        let micro = DateTime::from_timestamp(1_768_456_810, 123_456_000).unwrap();
        assert_eq!(token(&[CursorValue::Timestamp(micro)]), "kdf_HW8oAGlogmo");
        let tiny = DateTime::from_timestamp(1_795_009_536, 1_000).unwrap();
        assert_eq!(token(&[CursorValue::Timestamp(tiny)]), "kdf_AAAPoGr9rAA");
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
            decode_cursor("this-is-not-valid"),
            Err(CursorError::InvalidToken)
        );
        assert_eq!(decode_cursor(""), Err(CursorError::InvalidToken));
        let raw = URL_SAFE_NO_PAD.encode(b"not-msgpack");
        assert_eq!(decode_cursor(&raw), Err(CursorError::InvalidToken));
        assert_eq!(decode_cursor("gaFhAQ"), Err(CursorError::InvalidStructure));
        assert_eq!(decode_cursor("wA"), Err(CursorError::InvalidStructure));
        assert_eq!(decode_cursor("AA"), Err(CursorError::InvalidStructure));
    }

    #[test]
    fn unsupported_elements_decode_but_are_not_valid_bind_values() {
        let values = decode_cursor("k8PCwA").unwrap();
        assert_eq!(
            values,
            vec![
                CursorValue::Unsupported,
                CursorValue::Unsupported,
                CursorValue::Null
            ]
        );
        let columns = vec![SortColumn {
            column: r#"l."id""#,
            desc: false,
            kind: SortKind::Int,
        }];
        assert_eq!(
            prepare_cursor("kcM", &columns),
            Err(CursorError::InvalidToken)
        );
        let valid = vec![CursorValue::Str("a".into()), CursorValue::Int(7)];
        assert_eq!(decode_cursor("kqFhBw").unwrap(), valid);
    }

    #[test]
    fn prepare_cursor_validates_empty_backward_shape_and_types() {
        let columns = vec![
            SortColumn {
                column: r#"l."owner_display_name""#,
                desc: false,
                kind: SortKind::Text,
            },
            SortColumn {
                column: r#"l."id""#,
                desc: false,
                kind: SortKind::Int,
            },
        ];
        assert_eq!(
            prepare_cursor("", &columns).unwrap(),
            PreparedCursor {
                backward: false,
                raw_non_empty: false,
                values: Vec::new(),
            }
        );
        let valid = encode_cursor(&[CursorValue::Str("a".into()), CursorValue::Int(7)]);
        let prepared = prepare_cursor(&valid, &columns).unwrap();
        assert!(!prepared.backward);
        assert!(prepared.raw_non_empty);
        assert_eq!(
            prepared.values,
            vec![CursorValue::Str("a".into()), CursorValue::Int(7)]
        );
        let backward = format!("~{valid}");
        let prepared = prepare_cursor(&backward, &columns).unwrap();
        assert!(prepared.backward);
        assert_eq!(
            prepare_cursor("~", &columns),
            Err(CursorError::InvalidToken)
        );
        let one = encode_cursor(&[CursorValue::Str("a".into())]);
        assert_eq!(
            prepare_cursor(&one, &columns),
            Err(CursorError::ShapeMismatch)
        );
        let swapped = encode_cursor(&[CursorValue::Int(1), CursorValue::Str("a".into())]);
        assert_eq!(
            prepare_cursor(&swapped, &columns),
            Err(CursorError::InvalidToken)
        );
    }

    #[test]
    fn nested_keyset_predicates_follow_postgres_null_placement() {
        let columns = vec![
            SortColumn {
                column: r#"l."owner_display_name""#,
                desc: false,
                kind: SortKind::Text,
            },
            SortColumn {
                column: r#"l."id""#,
                desc: false,
                kind: SortKind::Int,
            },
        ];
        let mut bind = |value: CursorBind| match value {
            CursorBind::Int(value) => format!("?int:{value}"),
            CursorBind::Text(value) => format!("?text:{value}"),
            CursorBind::Timestamp(value) => format!("?ts:{value}"),
        };
        let values = vec![CursorValue::Null, CursorValue::Int(7)];
        let sql = keyset_predicate(&columns, &values, false, &mut bind).unwrap();
        assert_eq!(
            sql,
            r#"(l."owner_display_name" IS NULL AND (FALSE OR (l."id" > ?int:7 OR l."id" IS NULL)))"#
        );
        let sql = keyset_predicate(&columns, &values, true, &mut bind).unwrap();
        assert_eq!(
            sql,
            r#"(TRUE AND (l."owner_display_name" IS NOT NULL OR l."id" < ?int:7))"#
        );
        let values = vec![CursorValue::Str("b".into()), CursorValue::Int(7)];
        let sql = keyset_predicate(&columns, &values, false, &mut bind).unwrap();
        assert_eq!(
            sql,
            r#"((l."owner_display_name" >= ?text:b OR l."owner_display_name" IS NULL) AND ((l."owner_display_name" > ?text:b OR l."owner_display_name" IS NULL) OR (l."id" > ?int:7 OR l."id" IS NULL)))"#
        );
        let descending = vec![
            SortColumn {
                desc: true,
                ..columns[0]
            },
            SortColumn {
                desc: true,
                ..columns[1]
            },
        ];
        let sql = keyset_predicate(&descending, &values, false, &mut bind).unwrap();
        assert_eq!(
            sql,
            r#"(l."owner_display_name" <= ?text:b AND (l."owner_display_name" < ?text:b OR l."id" < ?int:7))"#
        );
        let sql = keyset_predicate(
            &[SortColumn {
                column: r#"l."dttm""#,
                desc: false,
                kind: SortKind::Timestamp,
            }],
            &[CursorValue::Null],
            false,
            &mut bind,
        )
        .unwrap();
        assert_eq!(sql, "FALSE");
        let columns = vec![SortColumn {
            column: r#"l."id""#,
            desc: false,
            kind: SortKind::Int,
        }];
        assert_eq!(
            keyset_predicate(&columns, &[], false, &mut bind),
            Err(CursorError::ShapeMismatch)
        );
    }

    #[test]
    fn order_sql_flips_for_backward_pages() {
        let columns = vec![
            SortColumn {
                column: r#"l."event""#,
                desc: true,
                kind: SortKind::Text,
            },
            SortColumn {
                column: r#"l."id""#,
                desc: true,
                kind: SortKind::Int,
            },
        ];
        assert_eq!(order_sql(&columns, false), r#"l."event" desc, l."id" desc"#);
        assert_eq!(order_sql(&columns, true), r#"l."event" asc, l."id" asc"#);
    }
}
