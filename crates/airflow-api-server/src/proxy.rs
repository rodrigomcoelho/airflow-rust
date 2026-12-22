//! Effective request scheme/client behind a reverse proxy.
//!
//! Mirrors uvicorn's `ProxyHeadersMiddleware` (the `api-server --proxy-headers` flag, trusting
//! `FORWARDED_ALLOW_IPS`): forwarded headers are ignored unless the TCP peer is trusted, and
//! `X-Forwarded-For` selects the first untrusted address from the right. Otherwise the front
//! door forwards the request exactly as received.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::OnceLock;

use axum::extract::{ConnectInfo, Request};
use axum::http::HeaderMap;

#[derive(Debug, Clone)]
struct TrustedHosts {
    always: bool,
    hosts: Vec<IpAddr>,
    networks: Vec<(IpAddr, u8)>,
    literals: HashSet<String>,
}

impl TrustedHosts {
    fn parse(value: &str) -> Self {
        let parts: Vec<&str> = value.split(',').map(str::trim).collect();
        if parts.len() == 1 && parts[0] == "*" {
            return Self {
                always: true,
                hosts: Vec::new(),
                networks: Vec::new(),
                literals: HashSet::new(),
            };
        }
        let mut hosts = Vec::new();
        let mut networks = Vec::new();
        let mut literals = HashSet::new();
        for part in parts {
            if let Some((address, prefix)) = part.split_once('/') {
                if let (Ok(address), Ok(prefix)) = (address.parse::<IpAddr>(), prefix.parse::<u8>())
                    && valid_network(address, prefix)
                {
                    networks.push((address, prefix));
                    continue;
                }
            } else if let Ok(address) = part.parse::<IpAddr>() {
                hosts.push(address);
                continue;
            }
            literals.insert(part.to_string());
        }
        Self {
            always: false,
            hosts,
            networks,
            literals,
        }
    }

    fn matches(&self, host: &str) -> bool {
        if self.always {
            return true;
        }
        if host.is_empty() {
            return false;
        }
        let Ok(address) = host.parse::<IpAddr>() else {
            return self.literals.contains(host);
        };
        self.hosts.contains(&address)
            || self
                .networks
                .iter()
                .any(|(network, prefix)| in_network(address, *network, *prefix))
    }
}

fn valid_network(address: IpAddr, prefix: u8) -> bool {
    match address {
        IpAddr::V4(address) => {
            if prefix > 32 {
                return false;
            }
            let bits = u32::from(address);
            let mask = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix)
            };
            bits & !mask == 0
        }
        IpAddr::V6(address) => {
            if prefix > 128 {
                return false;
            }
            let bits = u128::from(address);
            let mask = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix)
            };
            bits & !mask == 0
        }
    }
}

fn in_network(address: IpAddr, network: IpAddr, prefix: u8) -> bool {
    match (address, network) {
        (IpAddr::V4(address), IpAddr::V4(network)) => {
            if prefix == 0 {
                return true;
            }
            let mask = u32::MAX << (32 - prefix);
            u32::from(address) & mask == u32::from(network) & mask
        }
        (IpAddr::V6(address), IpAddr::V6(network)) => {
            if prefix == 0 {
                return true;
            }
            let mask = u128::MAX << (128 - prefix);
            u128::from(address) & mask == u128::from(network) & mask
        }
        _ => false,
    }
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub proxy_headers: bool,
    trusted: TrustedHosts,
}

impl ProxyConfig {
    pub fn new(proxy_headers: bool, forwarded_allow_ips: &str) -> Self {
        Self {
            proxy_headers,
            trusted: TrustedHosts::parse(forwarded_allow_ips),
        }
    }

    pub fn effective(&self, peer: IpAddr, peer_port: u16, headers: &HeaderMap) -> EffectiveRequest {
        let mut effective = EffectiveRequest {
            scheme: "http".to_string(),
            client: peer.to_string(),
            port: peer_port,
        };
        if !self.proxy_headers || !self.trusted.matches(&peer.to_string()) {
            return effective;
        }
        if let Some(value) = last_header(headers, "x-forwarded-proto") {
            let scheme = value.trim();
            if matches!(scheme, "http" | "https" | "ws" | "wss") {
                effective.scheme = scheme.to_string();
            }
        }
        let forwarded: Vec<String> = headers
            .get_all("x-forwarded-for")
            .iter()
            .map(latin1)
            .collect();
        if !forwarded.is_empty() {
            let joined = forwarded.join(", ");
            let hosts: Vec<&str> = joined.split(',').map(str::trim).collect();
            let selected = if self.trusted.always {
                hosts.first().map(|host| parse_host_port(host))
            } else {
                hosts
                    .iter()
                    .rev()
                    .map(|host| parse_host_port(host))
                    .find(|(host, _)| !self.trusted.matches(host))
                    .or_else(|| hosts.first().map(|host| parse_host_port(host)))
            };
            if let Some((host, port)) = selected
                && !host.is_empty()
            {
                effective.client = host;
                effective.port = port;
            }
        }
        effective
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveRequest {
    pub scheme: String,
    pub client: String,
    pub port: u16,
}

fn last_header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get_all(name).iter().next_back().map(latin1)
}

fn latin1(value: &axum::http::HeaderValue) -> String {
    value.as_bytes().iter().map(|byte| *byte as char).collect()
}

fn parse_host_port(value: &str) -> (String, u16) {
    if let Some(rest) = value.strip_prefix('[') {
        let Some(end) = rest.find(']') else {
            return (value.to_string(), 0);
        };
        let host = &rest[..end];
        let remainder = &rest[end + 1..];
        if remainder.is_empty() {
            return (host.to_string(), 0);
        }
        let Some(port) = remainder.strip_prefix(':') else {
            return (value.to_string(), 0);
        };
        return match port.parse::<u16>() {
            Ok(port) => (host.to_string(), port),
            Err(_) => (host.to_string(), 0),
        };
    }
    if value.matches(':').count() == 1 {
        let (host, port) = value.rsplit_once(':').unwrap_or_default();
        return match port.parse::<u16>() {
            Ok(port) => (host.to_string(), port),
            Err(_) => (value.to_string(), 0),
        };
    }
    (value.to_string(), 0)
}

fn proxy_headers_flag() -> bool {
    std::env::args_os()
        .skip(1)
        .any(|arg| arg == "--proxy-headers")
        || std::env::var("RUST_ORIGINAL_COMMAND").is_ok_and(|command| {
            command
                .split_whitespace()
                .any(|word| word == "--proxy-headers")
        })
}

static CONFIG: OnceLock<ProxyConfig> = OnceLock::new();

pub fn config() -> &'static ProxyConfig {
    CONFIG.get_or_init(|| {
        let ips = std::env::var("FORWARDED_ALLOW_IPS").unwrap_or_else(|_| "127.0.0.1,::1".into());
        ProxyConfig::new(proxy_headers_flag(), &ips)
    })
}

pub fn proxy_headers() -> bool {
    config().proxy_headers
}

/// `[fab] enable_proxy_fix`: its Flask `ProxyFix` settings change scheme/host/prefix semantics,
/// so the native Flask login handlers fall back to the reference FAB views.
pub fn enable_proxy_fix() -> bool {
    airflow_config::get("fab", "enable_proxy_fix")
        .and_then(|value| airflow_config::parse_bool(&value))
        .unwrap_or(false)
}

fn peer_from_extensions(extensions: &axum::http::Extensions) -> (IpAddr, u16) {
    extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(address)| (address.ip(), address.port()))
        .unwrap_or((IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
}

impl ProxyConfig {
    pub fn effective_from_parts(
        &self,
        extensions: &axum::http::Extensions,
        headers: &HeaderMap,
    ) -> EffectiveRequest {
        let (peer, port) = peer_from_extensions(extensions);
        self.effective(peer, port, headers)
    }
}

pub fn effective(req: &Request) -> EffectiveRequest {
    config().effective_from_parts(req.extensions(), req.headers())
}

/// The front door rewrites `X-Forwarded-For`/`Proto` for the Python child when uvicorn's
/// `--proxy-headers` is enabled (without Flask `ProxyFix`), so the loopback peer of the child
/// cannot make spoofed client headers trusted.
pub fn forward_to_child() -> bool {
    proxy_headers() && !enable_proxy_fix()
}

/// Header value for `X-Forwarded-For` given to the child (uvicorn is configured to always trust
/// the loopback child connection and extracts this single effective address).
pub fn child_forwarded_for(effective: &EffectiveRequest) -> Option<axum::http::HeaderValue> {
    axum::http::HeaderValue::from_str(&effective.client).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(values: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in values {
            map.append(
                axum::http::HeaderName::from_bytes(name.as_bytes()).expect("name"),
                HeaderValue::from_str(value).expect("value"),
            );
        }
        map
    }

    #[test]
    fn forwarded_headers_require_a_trusted_peer() {
        let config = ProxyConfig::new(true, "127.0.0.1,::1");
        let request_headers = headers(&[
            ("x-forwarded-for", "203.0.113.9"),
            ("x-forwarded-proto", "https"),
        ]);
        let peer: IpAddr = "192.0.2.10".parse().expect("peer");
        let effective = config.effective(peer, 40000, &request_headers);
        assert_eq!(effective.scheme, "http");
        assert_eq!(effective.client, "192.0.2.10");

        let trusted: IpAddr = "127.0.0.1".parse().expect("peer");
        let effective = config.effective(trusted, 40000, &request_headers);
        assert_eq!(effective.scheme, "https");
        assert_eq!(effective.client, "203.0.113.9");
    }

    #[test]
    fn untrusted_x_forwarded_for_picks_first_untrusted_from_right() {
        let config = ProxyConfig::new(true, "10.0.0.1, 10.0.0.0/8");
        let request_headers = headers(&[("x-forwarded-for", "spoofed, 198.51.100.2, 10.0.0.9")]);
        let peer: IpAddr = "10.0.0.1".parse().expect("peer");
        let effective = config.effective(peer, 1234, &request_headers);
        assert_eq!(effective.client, "198.51.100.2");
        assert_eq!(effective.port, 0);
    }

    #[test]
    fn wildcard_trusts_the_leftmost_forwarded_address() {
        let config = ProxyConfig::new(true, "*");
        let request_headers = headers(&[
            ("x-forwarded-for", "198.51.100.7, 10.0.0.2"),
            ("x-forwarded-proto", "https"),
        ]);
        let peer: IpAddr = "192.0.2.10".parse().expect("peer");
        let effective = config.effective(peer, 1234, &request_headers);
        assert_eq!(effective.client, "198.51.100.7");
        assert_eq!(effective.scheme, "https");
    }

    #[test]
    fn proxy_headers_disabled_ignores_forwarded_headers() {
        let config = ProxyConfig::new(false, "*");
        let request_headers = headers(&[
            ("x-forwarded-for", "203.0.113.9"),
            ("x-forwarded-proto", "https"),
        ]);
        let peer: IpAddr = "127.0.0.1".parse().expect("peer");
        let effective = config.effective(peer, 1234, &request_headers);
        assert_eq!(effective.scheme, "http");
        assert_eq!(effective.client, "127.0.0.1");
    }

    #[test]
    fn invalid_proto_is_ignored_and_empty_forwarded_for_keeps_the_peer() {
        let config = ProxyConfig::new(true, "*");
        let request_headers = headers(&[("x-forwarded-for", ""), ("x-forwarded-proto", "ftp")]);
        let peer: IpAddr = "127.0.0.1".parse().expect("peer");
        let effective = config.effective(peer, 1234, &request_headers);
        assert_eq!(effective.scheme, "http");
        assert_eq!(effective.client, "127.0.0.1");
    }

    #[test]
    fn ipv6_host_and_network_are_parsed_like_uvicorn() {
        let config = ProxyConfig::new(true, "::1, 2001:db8::/32");
        let request_headers = headers(&[("x-forwarded-for", "[2001:db8::5]:8080, 2001:db8::9")]);
        let peer: IpAddr = "::1".parse().expect("peer");
        let effective = config.effective(peer, 1234, &request_headers);
        assert_eq!(effective.client, "2001:db8::5");
        assert_eq!(effective.port, 8080);
    }
}
