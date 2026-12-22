//! FAB/Flask-compatible CSRF tokens, session cookies, msgpack sessions and database storage.
//!
//! Sources: Flask-WTF 1.3 (`flask_wtf/csrf.py`), Flask 3.1 session interface (`flask/sessions.py`),
//! Flask-Session 0.8 (`flask_session/base.py`, `flask_session/sqlalchemy`) and itsdangerous 2.2
//! (`signer.py`, `timed.py`, `url_safe.py`). Keeping the exact signing format lets a session or
//! CSRF token minted by the Rust front door be read by the reference Python FAB app and back.

use std::io::{Read, Write};

use base64::Engine;
use chrono::{DateTime, NaiveDateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use sha1::{Digest, Sha1};

use airflow_auth::constant_time_eq;

const SESSION_SIGNER_SALT: &str = "flask-session";
const COOKIE_SESSION_SALT: &str = "cookie-session";
const CSRF_SALT: &str = "wtf-csrf-token";

fn b64_encode(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn b64_decode(text: &str) -> Option<Vec<u8>> {
    let trimmed = text.trim_end_matches('=');
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(trimmed)
        .ok()
}

/// itsdangerous `Signer.derive_key`: `django-concat` (the default) or `hmac`.
fn derive_key(secret: &str, salt: &str, hmac: bool) -> Vec<u8> {
    if hmac {
        let mut mac =
            Hmac::<Sha1>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key");
        mac.update(salt.as_bytes());
        mac.finalize().into_bytes().to_vec()
    } else {
        let mut hasher = Sha1::new();
        hasher.update(salt.as_bytes());
        hasher.update(b"signer");
        hasher.update(secret.as_bytes());
        hasher.finalize().to_vec()
    }
}

fn sign_bytes(secret: &str, salt: &str, hmac_key: bool, value: &str) -> String {
    let key = derive_key(secret, salt, hmac_key);
    let mut mac = Hmac::<Sha1>::new_from_slice(&key).expect("HMAC accepts any key");
    mac.update(value.as_bytes());
    format!("{value}.{}", b64_encode(&mac.finalize().into_bytes()))
}

fn verify_bytes(secret: &str, salt: &str, hmac_key: bool, signed: &str) -> Option<String> {
    let (value, signature) = signed.rsplit_once('.')?;
    let signature = b64_decode(signature)?;
    let key = derive_key(secret, salt, hmac_key);
    let mut mac = Hmac::<Sha1>::new_from_slice(&key).ok()?;
    mac.update(value.as_bytes());
    mac.verify_slice(&signature).ok()?;
    Some(value.to_string())
}

/// `itsdangerous.encoding.int_to_bytes`: big-endian u64 with leading zero bytes stripped.
fn timestamp_bytes(now: i64) -> Vec<u8> {
    let raw = (now.max(0) as u64).to_be_bytes();
    let start = raw.iter().position(|byte| *byte != 0).unwrap_or(raw.len());
    raw[start..].to_vec()
}

fn bytes_timestamp(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() || bytes.len() > 8 {
        return None;
    }
    let mut raw = [0u8; 8];
    raw[8 - bytes.len()..].copy_from_slice(bytes);
    Some(u64::from_be_bytes(raw) as i64)
}

/// `URLSafeTimedSerializer` (`itsdangerous.timed`): compressed/base64 payload, base64 timestamp and
/// HMAC-SHA1 signature.
pub fn timed_dumps(secret: &str, salt: &str, json: &[u8], hmac_key: bool, now: i64) -> String {
    let compressed = zlib_compress(json).unwrap_or_default();
    let payload = if compressed.len() + 1 < json.len() {
        format!(".{}", b64_encode(&compressed))
    } else {
        b64_encode(json)
    };
    let timestamp = b64_encode(&timestamp_bytes(now));
    let value = format!("{payload}.{timestamp}");
    sign_bytes(secret, salt, hmac_key, &value)
}

#[derive(Debug, PartialEq, Eq)]
pub enum TimedError {
    Invalid,
    Expired,
}

impl TimedError {
    pub fn csrf_message(&self) -> &'static str {
        match self {
            TimedError::Invalid => "The CSRF token is invalid.",
            TimedError::Expired => "The CSRF token has expired.",
        }
    }
}

/// `URLSafeTimedSerializer.loads`: checks signature, timestamp age (`max_age` in seconds) and
/// returns the decoded JSON bytes.
pub fn timed_loads(
    secret: &str,
    salt: &str,
    hmac_key: bool,
    token: &str,
    now: i64,
    max_age: Option<i64>,
) -> Result<Vec<u8>, TimedError> {
    let value = verify_bytes(secret, salt, hmac_key, token).ok_or(TimedError::Invalid)?;
    let (payload, timestamp) = value.rsplit_once('.').ok_or(TimedError::Invalid)?;
    let timestamp = bytes_timestamp(&b64_decode(timestamp).ok_or(TimedError::Invalid)?)
        .ok_or(TimedError::Invalid)?;
    if let Some(max_age) = max_age {
        let age = now - timestamp;
        if age > max_age || age < 0 {
            return Err(TimedError::Expired);
        }
    }
    let (compressed, encoded) = match payload.strip_prefix('.') {
        Some(rest) => (true, rest),
        None => (false, payload),
    };
    let bytes = b64_decode(encoded).ok_or(TimedError::Invalid)?;
    let bytes = if compressed {
        zlib_decompress(&bytes).ok_or(TimedError::Invalid)?
    } else {
        bytes
    };
    Ok(bytes)
}

fn zlib_compress(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(bytes).ok()?;
    encoder.finish().ok()
}

fn zlib_decompress(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut decoder = flate2::read::ZlibDecoder::new(bytes);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out).ok()?;
    Some(out)
}

/// Flask-WTF's session nonce: `sha1(os.urandom(64)).hexdigest()` (40 lowercase hex characters).
pub fn random_csrf_nonce() -> Result<String, String> {
    let mut bytes = [0u8; 64];
    getrandom::fill(&mut bytes).map_err(|_| "random source unavailable".to_string())?;
    let mut hasher = Sha1::new();
    hasher.update(bytes);
    Ok(hex::encode(hasher.finalize()))
}

/// Flask-WTF `generate_csrf`: JSON string payload signed with the `wtf-csrf-token` salt.
pub fn csrf_token(secret: &str, nonce: &str, now: i64) -> Result<String, String> {
    let json = serde_json::to_vec(nonce).map_err(|err| err.to_string())?;
    Ok(timed_dumps(secret, CSRF_SALT, &json, false, now))
}

#[derive(Debug, PartialEq, Eq)]
pub enum CsrfError {
    Missing,
    SessionMissing,
    Invalid,
    Expired,
    Mismatch,
}

impl CsrfError {
    pub fn message(&self) -> &'static str {
        match self {
            CsrfError::Missing => "The CSRF token is missing.",
            CsrfError::SessionMissing => "The CSRF session token is missing.",
            CsrfError::Invalid => "The CSRF token is invalid.",
            CsrfError::Expired => "The CSRF token has expired.",
            CsrfError::Mismatch => "The CSRF tokens do not match.",
        }
    }
}

/// Flask-WTF `validate_csrf`: the form/header token must decode to the nonce stored in the
/// session and be signed by this secret within `max_age` (None disables expiry).
pub fn validate_csrf(
    secret: &str,
    token: Option<&str>,
    session_nonce: Option<&str>,
    now: i64,
    max_age: Option<i64>,
) -> Result<(), CsrfError> {
    let Some(token) = token.filter(|value| !value.is_empty()) else {
        return Err(CsrfError::Missing);
    };
    let Some(session_nonce) = session_nonce else {
        return Err(CsrfError::SessionMissing);
    };
    let payload =
        timed_loads(secret, CSRF_SALT, false, token, now, max_age).map_err(|err| match err {
            TimedError::Invalid => CsrfError::Invalid,
            TimedError::Expired => CsrfError::Expired,
        })?;
    let Ok(serde_json::Value::String(value)) =
        serde_json::from_slice::<serde_json::Value>(&payload)
    else {
        return Err(CsrfError::Invalid);
    };
    if !constant_time_eq(value.as_bytes(), session_nonce.as_bytes()) {
        return Err(CsrfError::Mismatch);
    }
    Ok(())
}

/// Flask-Session's signed database session id (`Signer(secret, salt="flask-session",
/// key_derivation="hmac")`).
pub fn sign_session_id(secret: &str, sid: &str) -> String {
    sign_bytes(secret, SESSION_SIGNER_SALT, true, sid)
}

pub fn unsign_session_id(secret: &str, cookie: &str) -> Option<String> {
    verify_bytes(secret, SESSION_SIGNER_SALT, true, cookie)
}

/// `URLSafeTimedSerializer(secret, salt="cookie-session", signer_kwargs={"key_derivation":
/// "hmac"})` for the securecookie session backend.
pub fn sign_cookie_session(secret: &str, json: &[u8], now: i64) -> String {
    timed_dumps(secret, COOKIE_SESSION_SALT, json, true, now)
}

pub fn load_cookie_session(
    secret: &str,
    cookie: &str,
    now: i64,
    max_age: Option<i64>,
) -> Result<serde_json::Value, TimedError> {
    let payload = timed_loads(secret, COOKIE_SESSION_SALT, true, cookie, now, max_age)?;
    serde_json::from_slice(&payload).map_err(|_| TimedError::Invalid)
}

/// Base64url `secrets.token_urlsafe(32)`: the Flask-Session session id (43 characters).
pub fn random_session_id() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| "random source unavailable".to_string())?;
    Ok(b64_encode(&bytes))
}

/// Python `hashlib.sha1(os.urandom(64)).hexdigest()` style random id used by Flask-Login `_id`.
pub fn flask_login_id(remote_addr: &str, user_agent: Option<&str>) -> String {
    use sha2::{Digest as _, Sha512};
    let ua = user_agent.unwrap_or("None");
    let mut hasher = Sha512::new();
    hasher.update(format!("{remote_addr}|{ua}").as_bytes());
    hex::encode(hasher.finalize())
}

fn uuid_v4() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// The Flask session dict with insertion order preserved (msgspec encodes maps in dict order).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SessionMap {
    entries: Vec<(String, SessionValue)>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SessionValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Array(Vec<SessionValue>),
    Map(Vec<(String, SessionValue)>),
}

impl SessionMap {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Flask-Session's `ServerSideSession.__bool__`: `_permanent` alone is an empty session.
    pub fn has_content(&self) -> bool {
        self.entries.iter().any(|(key, _)| key != "_permanent")
    }

    pub fn get(&self, key: &str) -> Option<&SessionValue> {
        self.entries
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }

    pub fn get_str(&self, key: &str) -> Option<&str> {
        match self.get(key) {
            Some(SessionValue::Str(value)) => Some(value),
            _ => None,
        }
    }

    pub fn get_i64(&self, key: &str) -> Option<i64> {
        match self.get(key) {
            Some(SessionValue::Int(value)) => Some(*value),
            _ => None,
        }
    }

    pub fn get_f64(&self, key: &str) -> Option<f64> {
        match self.get(key) {
            Some(SessionValue::Float(value)) => Some(*value),
            Some(SessionValue::Int(value)) => Some(*value as f64),
            _ => None,
        }
    }

    pub fn set(&mut self, key: &str, value: SessionValue) {
        if let Some((_, existing)) = self.entries.iter_mut().find(|(name, _)| name == key) {
            *existing = value;
            return;
        }
        self.entries.push((key.to_string(), value));
    }

    pub fn set_str(&mut self, key: &str, value: impl Into<String>) {
        self.set(key, SessionValue::Str(value.into()));
    }

    pub fn set_bool(&mut self, key: &str, value: bool) {
        self.set(key, SessionValue::Bool(value));
    }

    pub fn set_i64(&mut self, key: &str, value: i64) {
        self.set(key, SessionValue::Int(value));
    }

    pub fn set_f64(&mut self, key: &str, value: f64) {
        self.set(key, SessionValue::Float(value));
    }

    pub fn remove(&mut self, key: &str) -> Option<SessionValue> {
        let index = self.entries.iter().position(|(name, _)| name == key)?;
        Some(self.entries.remove(index).1)
    }

    pub fn contains(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    pub fn take_flashes(&mut self) -> Vec<(String, String)> {
        let Some(value) = self.remove("_flashes") else {
            return Vec::new();
        };
        let SessionValue::Array(items) = value else {
            return Vec::new();
        };
        items
            .into_iter()
            .filter_map(|item| {
                let SessionValue::Array(pair) = item else {
                    return None;
                };
                let mut parts = pair.into_iter();
                let category = match parts.next()? {
                    SessionValue::Str(value) => value,
                    _ => return None,
                };
                let message = match parts.next()? {
                    SessionValue::Str(value) => value,
                    _ => return None,
                };
                Some((category, message))
            })
            .collect()
    }

    pub fn push_flash(&mut self, category: &str, message: &str) {
        let mut flashes = match self.remove("_flashes") {
            Some(SessionValue::Array(items)) => items,
            _ => Vec::new(),
        };
        flashes.push(SessionValue::Array(vec![
            SessionValue::Str(category.to_string()),
            SessionValue::Str(message.to_string()),
        ]));
        self.set("_flashes", SessionValue::Array(flashes));
    }

    pub fn to_json(&self) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        for (key, value) in &self.entries {
            map.insert(key.clone(), value.to_json());
        }
        serde_json::Value::Object(map)
    }

    pub fn from_json(value: &serde_json::Value) -> Option<Self> {
        let serde_json::Value::Object(map) = value else {
            return None;
        };
        let mut session = Self::default();
        for (key, value) in map {
            session.set(key, SessionValue::from_json(value)?);
        }
        Some(session)
    }

    /// `msgpack.encode(dict(session))` as msgspec emits it.
    pub fn to_msgpack(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let items: Vec<&(String, SessionValue)> = self.entries.iter().collect();
        write_map_len(&mut out, items.len());
        for (key, value) in items {
            write_str(&mut out, key);
            write_value(&mut out, value);
        }
        out
    }

    pub fn from_msgpack(bytes: &[u8]) -> Option<Self> {
        let mut reader = MsgReader { bytes, pos: 0 };
        let count = reader.read_map_len()?;
        let mut session = Self::default();
        for _ in 0..count {
            let key = reader.read_str()?;
            let value = reader.read_value()?;
            session.set(&key, value);
        }
        (reader.pos == bytes.len()).then_some(session)
    }

    /// `self.sid = str(uuid.uuid4())` on successful login (`_rotate_session_id`).
    pub fn rotate_sid(sid: &mut String) {
        *sid = uuid_v4();
    }
}

impl SessionValue {
    fn to_json(&self) -> serde_json::Value {
        match self {
            SessionValue::Null => serde_json::Value::Null,
            SessionValue::Bool(value) => serde_json::Value::Bool(*value),
            SessionValue::Int(value) => serde_json::Value::from(*value),
            SessionValue::Float(value) => serde_json::Number::from_f64(*value)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            SessionValue::Str(value) => serde_json::Value::String(value.clone()),
            SessionValue::Array(items) => {
                serde_json::Value::Array(items.iter().map(SessionValue::to_json).collect())
            }
            SessionValue::Map(entries) => {
                let mut map = serde_json::Map::new();
                for (key, value) in entries {
                    map.insert(key.clone(), value.to_json());
                }
                serde_json::Value::Object(map)
            }
        }
    }

    fn from_json(value: &serde_json::Value) -> Option<Self> {
        Some(match value {
            serde_json::Value::Null => SessionValue::Null,
            serde_json::Value::Bool(value) => SessionValue::Bool(*value),
            serde_json::Value::Number(number) => {
                if let Some(value) = number.as_i64() {
                    SessionValue::Int(value)
                } else {
                    SessionValue::Float(number.as_f64()?)
                }
            }
            serde_json::Value::String(value) => SessionValue::Str(value.clone()),
            serde_json::Value::Array(items) => SessionValue::Array(
                items
                    .iter()
                    .map(SessionValue::from_json)
                    .collect::<Option<Vec<_>>>()?,
            ),
            serde_json::Value::Object(map) => SessionValue::Map(
                map.iter()
                    .map(|(key, value)| Some((key.clone(), SessionValue::from_json(value)?)))
                    .collect::<Option<Vec<_>>>()?,
            ),
        })
    }
}

fn write_map_len(out: &mut Vec<u8>, len: usize) {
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

fn write_array_len(out: &mut Vec<u8>, len: usize) {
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

fn write_str(out: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    if bytes.len() <= 31 {
        out.push(0xa0 | bytes.len() as u8);
    } else if bytes.len() <= u8::MAX as usize {
        out.push(0xd9);
        out.push(bytes.len() as u8);
    } else if bytes.len() <= u16::MAX as usize {
        out.push(0xda);
        out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    } else {
        out.push(0xdb);
        out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    }
    out.extend_from_slice(bytes);
}

fn write_int(out: &mut Vec<u8>, value: i64) {
    if value >= 0 {
        if value <= 0x7f {
            out.push(value as u8);
        } else if value <= u8::MAX as i64 {
            out.push(0xcc);
            out.push(value as u8);
        } else if value <= u16::MAX as i64 {
            out.push(0xcd);
            out.extend_from_slice(&(value as u16).to_be_bytes());
        } else if value <= u32::MAX as i64 {
            out.push(0xce);
            out.extend_from_slice(&(value as u32).to_be_bytes());
        } else {
            out.push(0xcf);
            out.extend_from_slice(&(value as u64).to_be_bytes());
        }
    } else if value >= -32 {
        out.push(value as i8 as u8);
    } else if value >= i8::MIN as i64 {
        out.push(0xd0);
        out.push(value as i8 as u8);
    } else if value >= i16::MIN as i64 {
        out.push(0xd1);
        out.extend_from_slice(&(value as i16).to_be_bytes());
    } else if value >= i32::MIN as i64 {
        out.push(0xd2);
        out.extend_from_slice(&(value as i32).to_be_bytes());
    } else {
        out.push(0xd3);
        out.extend_from_slice(&value.to_be_bytes());
    }
}

fn write_value(out: &mut Vec<u8>, value: &SessionValue) {
    match value {
        SessionValue::Null => out.push(0xc0),
        SessionValue::Bool(false) => out.push(0xc2),
        SessionValue::Bool(true) => out.push(0xc3),
        SessionValue::Int(value) => write_int(out, *value),
        SessionValue::Float(value) => {
            out.push(0xcb);
            out.extend_from_slice(&value.to_be_bytes());
        }
        SessionValue::Str(value) => write_str(out, value),
        SessionValue::Array(items) => {
            write_array_len(out, items.len());
            for item in items {
                write_value(out, item);
            }
        }
        SessionValue::Map(entries) => {
            write_map_len(out, entries.len());
            for (key, value) in entries {
                write_str(out, key);
                write_value(out, value);
            }
        }
    }
}

struct MsgReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl MsgReader<'_> {
    fn byte(&mut self) -> Option<u8> {
        let byte = *self.bytes.get(self.pos)?;
        self.pos += 1;
        Some(byte)
    }

    fn slice(&mut self, len: usize) -> Option<&[u8]> {
        let end = self.pos.checked_add(len)?;
        let slice = self.bytes.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.slice(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.slice(4)?.try_into().ok()?))
    }

    fn read_str(&mut self) -> Option<String> {
        let tag = self.byte()?;
        let len = match tag {
            0xa0..=0xbf => (tag & 0x1f) as usize,
            0xd9 => self.byte()? as usize,
            0xda => self.u16()? as usize,
            0xdb => self.u32()? as usize,
            _ => return None,
        };
        String::from_utf8(self.slice(len)?.to_vec()).ok()
    }

    fn read_map_len(&mut self) -> Option<usize> {
        let tag = self.byte()?;
        Some(match tag {
            0x80..=0x8f => (tag & 0x0f) as usize,
            0xde => self.u16()? as usize,
            0xdf => self.u32()? as usize,
            _ => return None,
        })
    }

    fn read_array_len(&mut self) -> Option<usize> {
        let tag = self.byte()?;
        Some(match tag {
            0x90..=0x9f => (tag & 0x0f) as usize,
            0xdc => self.u16()? as usize,
            0xdd => self.u32()? as usize,
            _ => return None,
        })
    }

    fn read_value(&mut self) -> Option<SessionValue> {
        let tag = self.byte()?;
        Some(match tag {
            0x00..=0x7f => SessionValue::Int(tag as i64),
            0xe0..=0xff => SessionValue::Int(tag as i8 as i64),
            0xc0 => SessionValue::Null,
            0xc2 => SessionValue::Bool(false),
            0xc3 => SessionValue::Bool(true),
            0xca => SessionValue::Float(f32::from_be_bytes(self.slice(4)?.try_into().ok()?) as f64),
            0xcb => SessionValue::Float(f64::from_be_bytes(self.slice(8)?.try_into().ok()?)),
            0xcc => SessionValue::Int(self.byte()? as i64),
            0xcd => SessionValue::Int(self.u16()? as i64),
            0xce => SessionValue::Int(self.u32()? as i64),
            0xcf => SessionValue::Int(u64::from_be_bytes(self.slice(8)?.try_into().ok()?) as i64),
            0xd0 => SessionValue::Int(self.byte()? as i8 as i64),
            0xd1 => SessionValue::Int(i16::from_be_bytes(self.slice(2)?.try_into().ok()?) as i64),
            0xd2 => SessionValue::Int(i32::from_be_bytes(self.slice(4)?.try_into().ok()?) as i64),
            0xd3 => SessionValue::Int(i64::from_be_bytes(self.slice(8)?.try_into().ok()?)),
            0xa0..=0xbf | 0xd9 | 0xda | 0xdb => {
                self.pos -= 1;
                SessionValue::Str(self.read_str()?)
            }
            0x90..=0x9f | 0xdc | 0xdd => {
                self.pos -= 1;
                let len = self.read_array_len()?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(self.read_value()?);
                }
                SessionValue::Array(items)
            }
            0x80..=0x8f | 0xde | 0xdf => {
                self.pos -= 1;
                let len = self.read_map_len()?;
                let mut entries = Vec::with_capacity(len);
                for _ in 0..len {
                    entries.push((self.read_str()?, self.read_value()?));
                }
                SessionValue::Map(entries)
            }
            _ => return None,
        })
    }
}

/// Loads `session.data` from the `session` table; an expired row is removed and treated as absent.
pub async fn db_load_session(sid: &str) -> Result<Option<SessionMap>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let row = sqlx::query("select data, expiry from session where session_id = $1 limit 1")
        .bind(sid)
        .fetch_optional(pool)
        .await
        .map_err(|err| err.to_string())?;
    let Some(row) = row else {
        return Ok(None);
    };
    use sqlx::Row;
    let expiry: NaiveDateTime = row.try_get("expiry").map_err(|err| err.to_string())?;
    if expiry <= Utc::now().naive_utc() {
        let _ = db_delete_session(sid).await;
        return Ok(None);
    }
    let data: Option<Vec<u8>> = row.try_get("data").map_err(|err| err.to_string())?;
    let Some(data) = data else {
        return Ok(None);
    };
    let session = SessionMap::from_msgpack(&data)
        .ok_or_else(|| "session data is not a valid msgpack map".to_string())?;
    Ok(Some(session))
}

pub async fn db_save_session(
    sid: &str,
    session: &SessionMap,
    expires_at: i64,
) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let expiry = DateTime::from_timestamp(expires_at, 0)
        .ok_or_else(|| "invalid session expiry".to_string())?
        .naive_utc();
    let data = session.to_msgpack();
    sqlx::query(
        "insert into session (session_id, data, expiry) values ($1, $2, $3) \
         on conflict (session_id) do update set data = excluded.data, expiry = excluded.expiry",
    )
    .bind(sid)
    .bind(data)
    .bind(expiry)
    .execute(pool)
    .await
    .map_err(|err| err.to_string())?;
    Ok(())
}

pub async fn db_delete_session(sid: &str) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query("delete from session where session_id = $1")
        .bind(sid)
        .execute(pool)
        .await
        .map_err(|err| err.to_string())?;
    Ok(())
}

/// The `session` cookie's `Expires` value: `now + permanent_lifetime` in HTTP date format.
pub fn cookie_expiry(now: i64, lifetime_seconds: i64) -> String {
    DateTime::from_timestamp(now + lifetime_seconds, 0)
        .unwrap_or_else(Utc::now)
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

pub fn session_expiry_timestamp(now: i64, lifetime_seconds: i64) -> i64 {
    now + lifetime_seconds
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "K2c/wGMUjNji1wyN8YUQjQ==";

    #[test]
    fn csrf_token_matches_flask_wtf_bytes() {
        // Reference: URLSafeTimedSerializer(secret, salt="wtf-csrf-token").dumps("abc") at
        // timestamp 1797940577.
        let token = csrf_token(SECRET, "abc", 1_797_940_577).unwrap();
        assert_eq!(token, "ImFiYyI.ayplYQ.vB36lR8sOhFCiTHlOl8Js34-u48");
        assert_eq!(csrf_token(SECRET, "abc", 1_797_940_577).unwrap(), token);
        assert_eq!(
            validate_csrf(SECRET, Some(&token), Some("abc"), 1_797_940_600, Some(3600)),
            Ok(())
        );
        assert_eq!(
            validate_csrf(
                SECRET,
                Some(&token),
                Some("other"),
                1_797_940_600,
                Some(3600)
            ),
            Err(CsrfError::Mismatch)
        );
        assert_eq!(
            validate_csrf(SECRET, Some(&token), Some("abc"), 1_798_000_000, Some(3600)),
            Err(CsrfError::Expired)
        );
        assert_eq!(
            validate_csrf(SECRET, None, Some("abc"), 1_797_940_600, Some(3600)),
            Err(CsrfError::Missing)
        );
        assert_eq!(
            validate_csrf(SECRET, Some("bad"), Some("abc"), 1_797_940_600, Some(3600)),
            Err(CsrfError::Invalid)
        );
    }

    #[test]
    fn session_id_signing_matches_flask_session() {
        // itsdangerous Signer(secret, salt="flask-session", key_derivation="hmac").sign("abc")
        let signed = sign_session_id(SECRET, "abc");
        assert_eq!(signed, "abc.MzOPZklBOE0e886KWRIuwvukotA");
        assert_eq!(unsign_session_id(SECRET, &signed).as_deref(), Some("abc"));
        assert_eq!(unsign_session_id(SECRET, "abc.bad"), None);
    }

    #[test]
    fn msgpack_matches_msgspec_and_round_trips() {
        let mut session = SessionMap::default();
        session.set_bool("_permanent", true);
        session.set_str("csrf_token", "d59fddc915248b4c8609f224789774d3cf1b6f96");
        session.set_str("locale", "en");
        let bytes = session.to_msgpack();
        assert_eq!(
            hex::encode(&bytes),
            concat!(
                "83aa5f7065726d616e656e74c3aa637372665f746f6b656ed928643539",
                "6664646339313532343862346338363039663232343738393737346433",
                "6366316236663936a66c6f63616c65a2656e"
            )
        );
        assert_eq!(SessionMap::from_msgpack(&bytes), Some(session));
        let mut nested = SessionMap::default();
        nested.set_bool("_permanent", true);
        nested.push_flash("warning", "Invalid login. Please try again.");
        nested.set_i64("_token_generation", 0);
        nested.set_f64("_login_at", 1_797_940_577.5);
        let bytes = nested.to_msgpack();
        assert_eq!(SessionMap::from_msgpack(&bytes), Some(nested));
    }

    #[test]
    fn cookie_session_signs_and_loads_like_flask() {
        let payload = br#"{"_permanent":true,"locale":"en"}"#;
        let signed = sign_cookie_session(SECRET, payload, 1_797_940_577);
        let loaded = load_cookie_session(SECRET, &signed, 1_797_940_600, Some(30 * 86400)).unwrap();
        assert_eq!(loaded["locale"], "en");
        assert_eq!(
            load_cookie_session(SECRET, &signed, 1_801_000_000, Some(30 * 86400)),
            Err(TimedError::Expired)
        );
    }
}
