//! Redis over TLS from `[celery] ssl_*` (`default_celery.py:194-255`): rustls only, one-way or
//! mutual TLS. 3.4.1 hands `broker_use_ssl` to the redis transport, so `ssl_active = true` also
//! applies to a plain `redis://` URL; the host name is always checked (redis-py 6.4.0 defaults
//! `ssl_check_hostname` to true), so a certificate for another name is refused.
//! Stricter than 3.4.1 in two places (WK-10): `rediss://` without `ssl_active` is verified too,
//! and `ssl_cacert` replaces the system CAs instead of adding to them. `ssl_*` parameters in the
//! broker URL are refused at start (`airflow_config::validate_redis_broker`).

use std::borrow::Cow;
use std::sync::OnceLock;

use redis::{Client, TlsCertificates};

/// The process-wide material, installed once at start like the transport's own settings.
static TLS: OnceLock<RedisTls> = OnceLock::new();

/// The broker TLS material, read once at start.
#[derive(Clone, Debug, Default)]
pub struct RedisTls {
    active: bool,
    client_cert: Option<Vec<u8>>,
    client_key: Option<Vec<u8>>,
    root_cert: Option<Vec<u8>>,
}

impl RedisTls {
    /// `[celery] ssl_active`, `ssl_mutual_tls`, `ssl_cert`, `ssl_key`, `ssl_cacert`. A missing
    /// certificate pair with mutual TLS on, or an unreadable file, stops the start with the
    /// option name.
    pub fn from_config() -> Result<Self, String> {
        let active = match airflow_config::get("celery", "ssl_active") {
            Some(value) => airflow_config::parse_bool(&value)
                .ok_or_else(|| format!("[celery] ssl_active = {value:?} is not a boolean"))?,
            None => false,
        };
        if !active {
            return Ok(Self::default());
        }
        let mutual = match airflow_config::get("celery", "ssl_mutual_tls") {
            Some(value) => airflow_config::parse_bool(&value)
                .ok_or_else(|| format!("[celery] ssl_mutual_tls = {value:?} is not a boolean"))?,
            None => true,
        };
        let cert = airflow_config::get("celery", "ssl_cert").unwrap_or_default();
        let key = airflow_config::get("celery", "ssl_key").unwrap_or_default();
        let cacert = airflow_config::get("celery", "ssl_cacert").unwrap_or_default();
        if let Some(cert_reqs) = airflow_config::get("celery", "ssl_cert_reqs")
            && !cert_reqs.trim().eq_ignore_ascii_case("CERT_REQUIRED")
        {
            eprintln!(
                "[celery] ssl_cert_reqs = {cert_reqs:?} is ignored: the Rust broker always \
                 verifies the server certificate and its host name (CERT_REQUIRED)"
            );
        }
        let read = |path: &str, option: &str| -> Result<Vec<u8>, String> {
            std::fs::read(path)
                .map_err(|err| format!("[celery] {option} = {path:?} cannot be read: {err}"))
        };
        let (client_cert, client_key) = if mutual {
            if cert.is_empty() || key.is_empty() {
                return Err(
                    "[celery] ssl_mutual_tls is true but ssl_cert and/or ssl_key is not set; set \
                     both for mutual TLS or set ssl_mutual_tls = false"
                        .to_string(),
                );
            }
            (Some(read(&cert, "ssl_cert")?), Some(read(&key, "ssl_key")?))
        } else {
            if !cert.is_empty() || !key.is_empty() {
                eprintln!("[celery] ssl_mutual_tls is false; ssl_cert/ssl_key are not used");
            }
            (None, None)
        };
        let root_cert = if cacert.is_empty() {
            None
        } else {
            Some(read(&cacert, "ssl_cacert")?)
        };
        Ok(Self {
            active,
            client_cert,
            client_key,
            root_cert,
        })
    }

    /// The URL to connect to: `ssl_active = true` makes a plain `redis://` URL `rediss://`, like
    /// Celery passing `broker_use_ssl` to the redis transport.
    pub fn url<'a>(&self, url: &'a str) -> Cow<'a, str> {
        if self.active {
            let lower = url.to_ascii_lowercase();
            if lower.starts_with("redis://") && !lower.starts_with("rediss://") {
                return Cow::Owned(format!("rediss://{}", &url["redis://".len()..]));
            }
        }
        url.into()
    }

    /// Reads the options once at start; a worker, scheduler or API process calls this before
    /// its first broker connection.
    pub fn install() -> Result<(), String> {
        let tls = Self::from_config()?;
        let _ = TLS.set(tls);
        Ok(())
    }

    /// The client every broker connection goes through, with the installed material.
    pub fn broker_client(url: &str) -> Result<Client, redis::RedisError> {
        match TLS.get() {
            Some(tls) => tls.client(url),
            None => {
                airflow_config::ensure_rustls_provider();
                Client::open(url)
            }
        }
    }

    pub fn client(&self, url: &str) -> Result<Client, redis::RedisError> {
        airflow_config::ensure_rustls_provider();
        let url = self.url(url);
        if self.client_cert.is_none() && self.root_cert.is_none() {
            return Client::open(url.as_ref());
        }
        Client::build_with_tls(
            url.as_ref(),
            TlsCertificates {
                client_tls: match (&self.client_cert, &self.client_key) {
                    (Some(cert), Some(key)) => Some(redis::ClientTlsConfig {
                        client_cert: cert.clone(),
                        client_key: key.clone(),
                    }),
                    _ => None,
                },
                root_cert: self.root_cert.clone(),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssl_active_upgrades_a_plain_redis_url() {
        let tls = RedisTls {
            active: true,
            ..Default::default()
        };
        assert_eq!(tls.url("redis://host:6379/0"), "rediss://host:6379/0");
        assert_eq!(tls.url("rediss://host:6379/0"), "rediss://host:6379/0");
        assert_eq!(
            RedisTls::default().url("redis://host:6379/0"),
            "redis://host:6379/0"
        );
    }

    #[test]
    fn ssl_active_upgrades_scheme_case_insensitively() {
        let tls = RedisTls {
            active: true,
            ..Default::default()
        };
        assert_eq!(tls.url("REDIS://host:6379/0"), "rediss://host:6379/0");
        assert_eq!(tls.url("Redis://host:6379/0"), "rediss://host:6379/0");
        // already TLS, any case: leave it alone
        assert_eq!(tls.url("REDISS://host:6379/0"), "REDISS://host:6379/0");
    }
}
