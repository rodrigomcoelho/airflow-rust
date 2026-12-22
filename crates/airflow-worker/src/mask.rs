//! Secret masking for supervisor-written task logs (Airflow 3.4.1 `SecretsMasker` subset).
//!
//! The supervisor masks every JSON log record before writing it: registered secrets
//! (`GetConnection` password/extra, sensitive `GetVariable`, `MaskSecret`), multi-line
//! adaptations of a secret, key-name based redaction, and JWT-shaped strings. Registered
//! secrets never pass through unmasked.

use std::collections::HashSet;

use serde_json::{Map, Value};

const DEFAULT_SENSITIVE_FIELDS: &[&str] = &[
    "access_key",
    "access_token",
    "api_key",
    "apikey",
    "auth_header",
    "authorization",
    "bearer",
    "connection_string",
    "dsn",
    "passphrase",
    "passwd",
    "password",
    "private_key",
    "proxy",
    "proxy_password",
    "proxies",
    "secret",
    "service_account",
    "service_key",
    "token",
    "keyfile_dict",
    "webhook_url",
];

const DEFAULT_SENSITIVE_FIELD_NAMES: &[&str] = &[
    "app_key",
    "certificate",
    "credential",
    "keytab",
    "kube_config",
    "oauth",
    "routing_key",
    "thumbprint",
    "write_key",
];

#[derive(Debug, Clone)]
pub struct Masker {
    min_length: usize,
    hide_sensitive_names: bool,
    sensitive_fields: Vec<String>,
    patterns: Vec<String>,
    seen: HashSet<String>,
}

impl Default for Masker {
    fn default() -> Self {
        Self {
            min_length: 5,
            hide_sensitive_names: true,
            sensitive_fields: DEFAULT_SENSITIVE_FIELDS
                .iter()
                .map(|name| name.to_string())
                .collect(),
            patterns: Vec::new(),
            seen: HashSet::new(),
        }
    }
}

impl Masker {
    pub fn from_config() -> Self {
        let mut masker = Self::default();
        if let Some(value) = airflow_config::get("logging", "min_length_masked_secret")
            .and_then(|value| value.trim().parse::<usize>().ok())
        {
            masker.min_length = value;
        }
        if let Some(value) = airflow_config::get("core", "hide_sensitive_var_conn_fields") {
            masker.hide_sensitive_names = !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "false" | "0" | "no" | "off"
            );
        }
        if let Some(value) = airflow_config::get("core", "sensitive_var_conn_names") {
            for name in value
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
            {
                masker.sensitive_fields.push(name.to_ascii_lowercase());
            }
        }
        masker
    }

    pub fn add_mask(&mut self, secret: &Value, name: Option<&str>) {
        match secret {
            Value::String(text) => self.add_string(text, name),
            Value::Object(object) => {
                for (key, value) in object {
                    self.add_mask(value, Some(key));
                }
            }
            Value::Array(items) => {
                for item in items {
                    self.add_mask(item, name);
                }
            }
            _ => {}
        }
    }

    fn add_string(&mut self, secret: &str, name: Option<&str>) {
        if secret.is_empty()
            || secret.eq_ignore_ascii_case("airflow")
            || secret.chars().count() < self.min_length
        {
            return;
        }
        if let Some(name) = name
            && !self.should_hide_for_key(name)
        {
            return;
        }
        let mut candidates: Vec<String> = vec![secret.to_string()];
        let lines: Vec<&str> = secret.lines().collect();
        if lines.len() > 1 {
            for line in lines {
                let line = line.trim();
                if !line.is_empty() {
                    candidates.push(line.to_string());
                }
            }
        }
        for candidate in candidates {
            if candidate.is_empty()
                || candidate.chars().count() < self.min_length
                || candidate.eq_ignore_ascii_case("airflow")
            {
                continue;
            }
            if self.seen.insert(candidate.clone()) {
                self.patterns.push(candidate);
            }
        }
        self.patterns
            .sort_by_key(|pattern| std::cmp::Reverse(pattern.len()));
    }

    fn should_hide_for_key(&self, name: &str) -> bool {
        if !self.hide_sensitive_names {
            return false;
        }
        let normalized = normalize_words(&name.trim().to_ascii_lowercase());
        let split = normalize_words(&camel_to_snake(name.trim()));
        for form in [&normalized, &split] {
            let tail = form.rsplit("__").next().unwrap_or(form);
            if DEFAULT_SENSITIVE_FIELD_NAMES.contains(&tail) {
                return true;
            }
        }
        self.sensitive_fields
            .iter()
            .any(|field| normalized.contains(field) || split.contains(field))
    }

    pub fn redact(&self, value: &Value) -> Value {
        self.redact_named(value, None, 0)
    }

    fn redact_named(&self, value: &Value, name: Option<&str>, depth: usize) -> Value {
        if let Some(name) = name
            && self.should_hide_for_key(name)
        {
            return self.redact_all(value, depth);
        }
        match value {
            Value::String(text) => Value::String(redact_jwt(&self.replace(text))),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|item| self.redact_named(item, None, depth + 1))
                    .collect(),
            ),
            Value::Object(object) => {
                let mut out = Map::new();
                for (key, item) in object {
                    out.insert(key.clone(), self.redact_named(item, Some(key), depth + 1));
                }
                Value::Object(out)
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => value.clone(),
        }
    }

    fn redact_all(&self, value: &Value, depth: usize) -> Value {
        if depth > 5 {
            return Value::String("***".to_string());
        }
        match value {
            Value::String(_) => Value::String("***".to_string()),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|item| self.redact_all(item, depth + 1))
                    .collect(),
            ),
            Value::Object(object) => {
                let mut out = Map::new();
                for (key, item) in object {
                    out.insert(key.clone(), self.redact_all(item, depth + 1));
                }
                Value::Object(out)
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => value.clone(),
        }
    }

    pub fn replace(&self, text: &str) -> String {
        if self.patterns.is_empty() || text.is_empty() {
            return text.to_string();
        }
        let mut out = String::with_capacity(text.len());
        let mut position = 0;
        while position < text.len() {
            let rest = &text[position..];
            if let Some(pattern) = self.patterns.iter().find(|p| rest.starts_with(p.as_str())) {
                out.push_str("***");
                position += pattern.len();
            } else {
                let ch = rest.chars().next().expect("non-empty rest");
                out.push(ch);
                position += ch.len_utf8();
            }
        }
        out
    }
}

pub fn redact_jwt(text: &str) -> String {
    if !text.contains("eyJ") {
        return text.to_string();
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut index = 0;
    while index < bytes.len() {
        if text[index..].starts_with("eyJ") {
            out.push_str("eyJ***");
            index += 3;
            while index < bytes.len()
                && matches!(bytes[index], b'.' | b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-')
            {
                index += 1;
            }
        } else {
            let ch = text[index..].chars().next().expect("char");
            out.push(ch);
            index += ch.len_utf8();
        }
    }
    out
}

fn normalize_words(text: &str) -> String {
    let mut out = String::new();
    let mut in_separator = false;
    for ch in text.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            out.push(ch);
            in_separator = false;
        } else if !in_separator {
            out.push('_');
            in_separator = true;
        }
    }
    out
}

fn camel_to_snake(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    for (index, ch) in chars.iter().enumerate() {
        if index > 0 && ch.is_uppercase() {
            let prev = chars[index - 1];
            let next_lower = chars.get(index + 1).is_some_and(|next| next.is_lowercase());
            if prev.is_lowercase() || prev.is_ascii_digit() || (prev.is_uppercase() && next_lower) {
                out.push('_');
            }
        }
        out.push(ch.to_ascii_lowercase());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn registered_secrets_and_sensitive_fields_are_redacted() {
        let mut masker = Masker::default();
        masker.add_mask(&json!("s3cret-pa:ss"), None);
        masker.add_mask(&json!("{\"host\":\"db\",\"token\":\"x\"}"), None);
        masker.add_mask(&json!("value-of-secret-var"), Some("my_password"));
        masker.add_mask(&json!("plain-variable"), Some("plain_key"));
        masker.add_mask(&json!("line-one-secret\nline-two-secret"), None);
        let record = json!({
            "event": "connect s3cret-pa:ss and {\"host\":\"db\",\"token\":\"x\"}",
            "password": "anything",
            "nested": {"token": "abc", "ok": 1},
            "escaped": "line-one-secret / line-two-secret",
            "variable": "value-of-secret-var",
            "plain": "plain-variable",
            "url": "eyJhbGciOiJI.abc.def",
        });
        let redacted = masker.redact(&record).to_string();
        for forbidden in [
            "s3cret-pa:ss",
            "line-one-secret",
            "line-two-secret",
            "value-of-secret-var",
            "anything",
            "eyJhbGciOiJI.abc.def",
        ] {
            assert!(
                !redacted.contains(forbidden),
                "{forbidden} leaked in {redacted}"
            );
        }
        assert!(redacted.contains("plain-variable"));
        assert!(!redacted.contains("abc"));
        assert!(redacted.contains("\"ok\":1"));
        assert!(redacted.contains("***"));
    }

    #[test]
    fn masking_is_global_across_multiline_strings_and_exceptions() {
        let mut masker = Masker::default();
        masker.add_mask(&json!("hunter2-secret"), None);
        let line = json!({
            "event": "boom",
            "error_detail": {"message": "first\nhunter2-secret\nthird", "traceback": "x hunter2-secret y"},
        });
        let text = masker.redact(&line).to_string();
        assert!(!text.contains("hunter2-secret"), "{text}");
        assert!(text.contains("first\\n***\\nthird") || text.contains("first\\n***"));
    }

    #[test]
    fn sensitive_name_detection_matches_camel_and_sanitized_forms() {
        let masker = Masker::default();
        assert!(masker.should_hide_for_key("password"));
        assert!(masker.should_hide_for_key("privateKey"));
        assert!(masker.should_hide_for_key("extra__postgres__api_key"));
        assert!(masker.should_hide_for_key("write_key"));
        assert!(!masker.should_hide_for_key("username"));
    }
}
