//! Custom standard-WireGuard lane (route64).
//!
//! Unlike [`crate::lane::WarpLane`], this lane is not tied to a Cloudflare
//! WARP registration: it speaks plain WireGuard through boringtun from raw
//! base64 keys and a direct UDP endpoint, and routes packets through an
//! IPv6-only smoltcp stack. The configured `/56` (256 full local IPv6
//! addresses, one per `/64`) is rotated in-process by the stack's source
//! slot pool: each outbound dial reserves the next idle source slot and
//! recycles it to the next address before connecting. Active connections
//! keep their source address; the WireGuard session and the local SOCKS5 /
//! HTTP listeners stay up for the whole lane lifetime (no per-rotation
//! restart, no port rebind).

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::lane::{
    bind_with_retry, group64, http_body, parse_trace, EgressInfo,
};
use crate::netstack::{self, DialFn, NetStackHandle};
use crate::path::TransportPath;

const DEFAULT_TCP_BUFFER: usize = 64 * 1024;
const BIND_ATTEMPTS: u32 = 10;
const BIND_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Configuration for one route64 WireGuard lane.
#[derive(Clone, Debug)]
pub struct Route64Config {
    /// Direct UDP endpoint of the WireGuard peer (`ip:port` or `host:port`).
    pub endpoint: String,
    /// Base64 WireGuard private key.
    pub private_key: String,
    /// Base64 WireGuard peer public key.
    pub peer_public_key: String,
    /// Up to 256 full local IPv6 addresses (one per `/64` in the routed
    /// `/56`). The stack keeps a small ring of them as source slots.
    pub addresses: Vec<Ipv6Addr>,
    pub socks_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub mtu: usize,
    pub keepalive_s: Option<u16>,
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub dial_timeout: Duration,
    pub probe_timeout: Duration,
}

struct LaneRuntime {
    stack: NetStackHandle,
    stack_task: tokio::task::JoinHandle<()>,
    front_tasks: Vec<tokio::task::JoinHandle<()>>,
    cancel: CancellationToken,
}

impl LaneRuntime {
    fn abort(&self) {
        self.cancel.cancel();
        for task in &self.front_tasks {
            task.abort();
        }
        self.stack_task.abort();
    }
}

/// One in-process route64 lane: standard WireGuard tunnel + IPv6-only stack
/// with rotating source `/64` slots + local SOCKS5 and HTTP proxy fronts.
pub struct Route64Lane {
    cfg: Route64Config,
    socks_addr: SocketAddr,
    http_addr: SocketAddr,
    runtime: Mutex<Option<LaneRuntime>>,
    last_egress: Mutex<Option<EgressInfo>>,
}

impl Route64Lane {
    /// Handshake, bind the proxy fronts and start the stack task.
    pub async fn start(cfg: Route64Config) -> Result<Self, String> {
        validate_addresses(&cfg.addresses)?;
        let started = Instant::now();
        let (tunn, transport, handshake) = crate::transport::handshake_raw(
            &cfg.private_key,
            &cfg.peer_public_key,
            &cfg.endpoint,
            cfg.keepalive_s,
            cfg.handshake_timeout,
            &TransportPath::Direct,
        )
        .await
        .map_err(|e| format!("route64 handshake {}: {e}", cfg.endpoint))?;
        let handshake_ms = handshake.as_millis() as u64;

        // Bind both fronts before spawning the stack so a failed bind leaves
        // no orphan task behind.
        let socks_listener =
            bind_with_retry(cfg.socks_addr, BIND_ATTEMPTS, BIND_RETRY_DELAY)
                .await
                .map_err(|e| format!("route64 socks bind {}: {e}", cfg.socks_addr))?;
        let socks_addr = socks_listener
            .local_addr()
            .map_err(|e| format!("route64 socks local_addr: {e}"))?;
        let http_listener =
            bind_with_retry(cfg.http_addr, BIND_ATTEMPTS, BIND_RETRY_DELAY)
                .await
                .map_err(|e| format!("route64 http bind {}: {e}", cfg.http_addr))?;
        let http_addr = http_listener
            .local_addr()
            .map_err(|e| format!("route64 http local_addr: {e}"))?;

        let (stack, stack_task) = netstack::spawn_route64(
            tunn,
            transport,
            cfg.addresses.clone(),
            cfg.mtu,
            DEFAULT_TCP_BUFFER,
            cfg.dial_timeout,
            cfg.max_connections,
            handshake_ms,
            cfg.endpoint.clone(),
        )
        .map_err(|e| format!("route64 stack: {e}"))?;

        let dial: DialFn = {
            let stack = stack.clone();
            std::sync::Arc::new(move |host: String, port: u16| {
                let stack = stack.clone();
                Box::pin(async move { stack.dial(host, port).await })
            })
        };
        let cancel = CancellationToken::new();
        let socks_task =
            crate::proxy::spawn_socks5(socks_listener, dial.clone(), cancel.clone());
        let http_task = crate::proxy::spawn_http(http_listener, dial, cancel.clone());

        info!(
            endpoint = %cfg.endpoint,
            socks = %socks_addr,
            http = %http_addr,
            addresses = cfg.addresses.len(),
            handshake_ms,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "route64 lane started"
        );
        Ok(Self {
            cfg,
            socks_addr,
            http_addr,
            runtime: Mutex::new(Some(LaneRuntime {
                stack,
                stack_task,
                front_tasks: vec![socks_task, http_task],
                cancel,
            })),
            last_egress: Mutex::new(None),
        })
    }

    pub fn socks_addr(&self) -> SocketAddr {
        self.socks_addr
    }

    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    pub fn is_alive(&self) -> bool {
        match self.runtime.lock() {
            Ok(guard) => guard
                .as_ref()
                .map(|runtime| runtime.stack.is_alive())
                .unwrap_or(false),
            Err(_) => false,
        }
    }

    /// Probe the tunnel with an IPv6 HTTP echo / trace request. The egress
    /// address on this lane is the local source IPv6 address, so the echo
    /// only has to prove the tunnel carries traffic. WARP-specific trace
    /// fields are optional.
    pub async fn probe(&self) -> Result<EgressInfo, String> {
        let stack = {
            let guard = self
                .runtime
                .lock()
                .map_err(|_| "route64 lane lock poisoned".to_string())?;
            let runtime = guard
                .as_ref()
                .ok_or_else(|| "route64 lane stopped".to_string())?;
            if !runtime.stack.is_alive() {
                return Err("route64 lane stack is gone".into());
            }
            runtime.stack.clone()
        };
        let timeout = self.cfg.probe_timeout;
        match tokio::time::timeout(timeout, self.probe_inner(&stack, timeout)).await {
            Ok(result) => result,
            Err(_) => Err(format!("route64 probe timeout ({timeout:?})")),
        }
    }

    async fn probe_inner(&self, stack: &NetStackHandle, timeout: Duration) -> Result<EgressInfo, String> {
        let started = Instant::now();
        let deadline = tokio::time::Instant::now() + timeout;
        let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
        // IPv6 literal of Cloudflare's trace endpoint: no host resolver can
        // stall the probe, and it reports ip/colo/loc in one request. Cap it
        // at half the budget so the api64.ipify.org echo fallback still has
        // time to run; neither endpoint requires `warp=on`.
        const TRACE_IP: Ipv6Addr = Ipv6Addr::new(0x2606, 0x4700, 0x4700, 0, 0, 0, 0, 0x1111);
        let mut info = EgressInfo::default();
        let trace_budget = remaining().min(timeout / 2);
        if !trace_budget.is_zero() {
            match stack
                .http_get_addr(
                    IpAddr::V6(TRACE_IP),
                    "cloudflare.com",
                    80,
                    "/cdn-cgi/trace",
                    trace_budget,
                )
                .await
            {
                Ok(raw) => {
                    if let Ok(body) = http_body(&raw) {
                        info = parse_trace(&body);
                    }
                }
                Err(trace_error) => {
                    debug!(error = %trace_error, "route64 trace failed; trying ipify");
                }
            }
        }
        if info.public_ip.is_none() {
            let budget = remaining();
            if budget.is_zero() {
                return Err("route64 probe timeout".into());
            }
            let raw = stack
                .http_get("api64.ipify.org", 80, "/", budget)
                .await
                .map_err(|e| format!("route64 ip echo: {e}"))?;
            let body = http_body(&raw).map_err(|e| format!("route64 ip echo body: {e}"))?;
            let ip = String::from_utf8_lossy(&body).trim().to_string();
            if !ip.is_empty() {
                info.public_ip = Some(ip);
            }
        }
        let public_ip = info
            .public_ip
            .clone()
            .ok_or_else(|| "route64 probe returned no public ip".to_string())?;
        info.group64 = group64(&public_ip);
        info.endpoint = Some(stack.endpoint().to_string());
        info.path = Some("route64".into());
        info.direct = Some(true);
        info.handshake_ms = stack.handshake_ms();
        info.latency_ms = started.elapsed().as_millis() as u64;
        if let Ok(mut slot) = self.last_egress.lock() {
            *slot = Some(info.clone());
        }
        Ok(info)
    }

    /// Stop the stack and both fronts. Safe to call more than once.
    pub fn stop(&self) {
        let runtime = match self.runtime.lock() {
            Ok(mut guard) => guard.take(),
            Err(mut poisoned) => poisoned.get_mut().take(),
        };
        if let Some(runtime) = runtime {
            runtime.abort();
        }
    }
}

impl Drop for Route64Lane {
    fn drop(&mut self) {
        self.stop();
    }
}

fn validate_addresses(addresses: &[Ipv6Addr]) -> Result<(), String> {
    if addresses.is_empty() {
        return Err("route64: at least one IPv6 source address is required".into());
    }
    if addresses.len() > 256 {
        return Err(format!(
            "route64: too many IPv6 source addresses ({}; max 256)",
            addresses.len()
        ));
    }
    if addresses
        .iter()
        .any(|addr| addr.is_unspecified() || addr.is_loopback() || addr.is_multicast())
    {
        return Err(
            "route64: source addresses must be non-loopback IPv6 unicast".into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route64_addr(byte: u8) -> Ipv6Addr {
        // 2a11:6c7:1105:daXX::2 (one address per /64 in da00::/56)
        Ipv6Addr::new(0x2a11, 0x06c7, 0x1105, 0xda00 | byte as u16, 0, 0, 0, 2)
    }

    #[test]
    fn validate_addresses_accepts_prefix_and_rejects_bad_lists() {
        let addrs: Vec<Ipv6Addr> = (0..=255).map(route64_addr).collect();
        assert!(validate_addresses(&addrs).is_ok());
        assert!(validate_addresses(&[]).is_err());
        let too_many = vec![route64_addr(0); 257];
        assert!(validate_addresses(&too_many).is_err());
        assert!(validate_addresses(&[Ipv6Addr::LOCALHOST]).is_err());
        assert!(validate_addresses(&[Ipv6Addr::UNSPECIFIED]).is_err());
        assert!(validate_addresses(&["ff02::1".parse().unwrap()]).is_err());
    }

    #[test]
    fn prefix_64_groups_distinct_slots_into_one_subnet() {
        let groups: Vec<String> = (0u16..256)
            .map(|i| group64(&route64_addr(i as u8).to_string()).unwrap())
            .collect();
        assert_eq!(groups[0], "2a11:6c7:1105:da00::/64");
        assert_eq!(groups[0xa2], "2a11:6c7:1105:daa2::/64");
        assert_eq!(groups[0xff], "2a11:6c7:1105:daff::/64");
        assert_eq!(groups.iter().collect::<std::collections::HashSet<_>>().len(), 256);
    }
}
