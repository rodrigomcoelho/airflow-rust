//! `[celery_broker_transport_options] global_keyprefix`: kombu prefixes the key arguments of
//! every broker command (`GlobalKeyPrefixMixin`, `kombu/transport/redis.py:191-260`, kombu 5.6.2
//! in `apache/airflow:3.4.1`) and removes the prefix from the `BRPOP` answer. The prefix is one
//! per process, like the transport's.

use std::sync::OnceLock;

static PREFIX: OnceLock<String> = OnceLock::new();

/// Reads the option once at start; an empty value is no prefix.
pub fn set_prefix(prefix: &str) {
    let _ = PREFIX.set(prefix.to_string());
}

pub fn prefix() -> &'static str {
    PREFIX.get().map(String::as_str).unwrap_or_default()
}

/// The prefixed form of one broker key: a queue, the unacked hash, a binding set, a pidbox
/// topic or reply list.
pub fn prefixed(name: &str) -> String {
    with_prefix(prefix(), name)
}

/// The key Redis answered with, prefix removed (`GlobalKeyPrefixMixin.parse_response`).
pub fn stripped(key: &str) -> &str {
    without_prefix(prefix(), key)
}

fn with_prefix(prefix: &str, name: &str) -> String {
    format!("{prefix}{name}")
}

fn without_prefix<'a>(prefix: &str, key: &'a str) -> &'a str {
    key.strip_prefix(prefix).unwrap_or(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_keeps_its_name_once_the_prefix_is_removed() {
        assert_eq!(with_prefix("airflow_", "default"), "airflow_default");
        assert_eq!(with_prefix("", "default"), "default");
        assert_eq!(without_prefix("airflow_", "airflow_default"), "default");
        assert_eq!(without_prefix("", "default"), "default");
        // A key from another prefix is left as it is, like kombu slicing a shorter string.
        assert_eq!(
            without_prefix("other_", "airflow_default"),
            "airflow_default"
        );
    }
}
