//! Parse the mihomo fleet YAML into native MASQUE lane definitions.
//!
//! The live Go stand runs one mihomo process with an HTTP/SOCKS listener per
//! MASQUE profile (`wN`) and an upstream proxy (`fN`, selected through
//! `dialer-proxy`). This module extracts the same pairing so the Rust
//! wrouter can terminate every tunnel in-process.

use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr};

use base64::Engine as _;
use serde_yaml::Value;

use crate::masque::MasqueConfig;
use crate::upstream::{spec_from_mihomo, UpstreamSpec};

#[derive(Clone, Debug)]
pub struct FleetLane {
    pub name: String,
    pub upstream_name: String,
    pub masque: MasqueConfig,
    pub upstream: UpstreamSpec,
    pub mtu: usize,
    pub original_http_port: Option<u16>,
    pub original_socks_port: Option<u16>,
}

#[derive(Clone, Debug, Default)]
pub struct ParsedFleet {
    pub lanes: Vec<FleetLane>,
    /// One human-readable line per skipped profile (unsupported upstream,
    /// missing key, etc.). Kept for startup logs, not fatal.
    pub skipped: Vec<String>,
}

fn decode_key(value: &str, what: &str) -> Result<Vec<u8>, String> {
    let value = value.trim();
    let b64 = if value.starts_with("-----BEGIN") {
        value
            .lines()
            .filter(|line| !line.starts_with("-----"))
            .collect::<Vec<_>>()
            .join("")
    } else {
        value.to_string()
    };
    base64::engine::general_purpose::STANDARD
        .decode(b64.split_whitespace().collect::<String>())
        .map_err(|e| format!("{what}: base64: {e}"))
}

fn strip_prefix<'a>(value: &'a str, prefix: &str) -> &'a str {
    value.trim().strip_suffix(prefix).unwrap_or(value.trim())
}

fn parse_v4(value: &str) -> Result<Ipv4Addr, String> {
    strip_prefix(value, "/32")
        .parse::<Ipv4Addr>()
        .map_err(|e| format!("ip {value:?}: {e}"))
}

fn parse_v6(value: &str) -> Result<Ipv6Addr, String> {
    let raw = value.trim();
    let raw = raw
        .split_once('/')
        .map(|(addr, _)| addr)
        .unwrap_or(raw);
    raw.parse::<Ipv6Addr>()
        .map_err(|e| format!("ipv6 {value:?}: {e}"))
}

fn as_str(proxy: &Value, key: &str) -> Option<String> {
    proxy.get(key).and_then(Value::as_str).map(str::to_string)
}

fn as_u64(proxy: &Value, key: &str) -> Option<u64> {
    proxy.get(key).and_then(Value::as_u64)
}

/// Parse `proxies` and `listeners` from a mihomo YAML document.
pub fn parse_mihomo_fleet(yaml: &str) -> Result<ParsedFleet, String> {
    let root: Value = serde_yaml::from_str(yaml).map_err(|e| format!("parse fleet yaml: {e}"))?;
    let proxies = root
        .get("proxies")
        .and_then(Value::as_sequence)
        .ok_or_else(|| "fleet yaml has no proxies list".to_string())?;

    let mut by_name: HashMap<String, &Value> = HashMap::new();
    for proxy in proxies {
        if let Some(name) = as_str(proxy, "name") {
            by_name.insert(name, proxy);
        }
    }

    let mut listener_ports: HashMap<String, (Option<u16>, Option<u16>)> = HashMap::new();
    if let Some(listeners) = root.get("listeners").and_then(Value::as_sequence) {
        for listener in listeners {
            let Some(proxy) = as_str(listener, "proxy") else {
                continue;
            };
            let Some(port) = as_u64(listener, "port").and_then(|p| u16::try_from(p).ok()) else {
                continue;
            };
            let entry = listener_ports.entry(proxy).or_default();
            match as_str(listener, "type").as_deref() {
                Some("http") => entry.0 = Some(port),
                Some("socks") | Some("socks5") => entry.1 = Some(port),
                _ => {}
            }
        }
    }

    let mut out = ParsedFleet::default();
    for proxy in proxies {
        let Some(name) = as_str(proxy, "name") else {
            continue;
        };
        if as_str(proxy, "type").as_deref() != Some("masque") {
            continue;
        }
        let parsed = (|| -> Result<FleetLane, String> {
            let network = as_str(proxy, "network").unwrap_or_else(|| "h2".into());
            if !network.eq_ignore_ascii_case("h2") {
                return Err(format!("masque network {network:?} is unsupported (need h2)"));
            }
            let server_host = as_str(proxy, "server").ok_or("missing server")?;
            let server_port = as_u64(proxy, "port")
                .and_then(|p| u16::try_from(p).ok())
                .ok_or("missing/invalid port")?;
            let sni = as_str(proxy, "sni")
                .unwrap_or_else(|| "consumer-masque.cloudflareclient.com".into());
            let private_key_der = decode_key(
                &as_str(proxy, "private-key").ok_or("missing private-key")?,
                "private-key",
            )?;
            let server_pubkey_spki = decode_key(
                &as_str(proxy, "public-key").ok_or("missing public-key")?,
                "public-key",
            )?;
            let ipv4 = parse_v4(&as_str(proxy, "ip").unwrap_or_else(|| "172.16.0.2/32".into()))?;
            let ipv6 = parse_v6(
                &as_str(proxy, "ipv6").ok_or("missing ipv6")?,
            )?;
            let masque = MasqueConfig {
                server_host,
                server_port,
                private_key_der,
                server_pubkey_spki,
                sni,
                ipv4,
                ipv6,
            };
            let upstream_name = as_str(proxy, "dialer-proxy").unwrap_or_else(|| "direct".into());
            let upstream = if upstream_name.eq_ignore_ascii_case("direct") {
                UpstreamSpec::Direct
            } else {
                let upstream_proxy = by_name
                    .get(&upstream_name)
                    .ok_or_else(|| format!("dialer-proxy {upstream_name:?} not found"))?;
                spec_from_mihomo(upstream_proxy)?
            };
            let mtu = as_u64(proxy, "mtu").unwrap_or(1280) as usize;
            let ports = listener_ports.get(&name).copied().unwrap_or_default();
            Ok(FleetLane {
                name: name.clone(),
                upstream_name,
                masque,
                upstream,
                mtu,
                original_http_port: ports.0,
                original_socks_port: ports.1,
            })
        })();
        match parsed {
            Ok(lane) => out.lanes.push(lane),
            Err(err) => out.skipped.push(format!("{name}: {err}")),
        }
    }
    Ok(out)
}
