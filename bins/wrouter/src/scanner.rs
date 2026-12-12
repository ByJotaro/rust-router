//! WARP endpoint scanner and cache.
//!
//! The scan mirrors the Go scanner (`warp-router/.worktrees/impl/internal/
//! scanner/scanner.go` + vendored `ipscanner`): candidate addresses come from
//! Cloudflare AS13335 CIDR prefixes, every address is probed over the Go
//! `ScannerPorts()` port list, and only a successful WireGuard handshake
//! produces a cache row. Deep mode widens the IPv4 prefixes to the broader
//! ranges the Go scanner appends in `deepPrefixes`. IPv4 and IPv6 are both
//! supported (`ipv4=false` selects the IPv6 prefixes, exactly like the Go
//! `useV4/useV6` pair).
//!
//! Probing is bounded by a fixed worker pool (64 by default) and by the scan
//! deadline, not by a truncated candidate list: the plan is generated lazily
//! from the prefixes, so a focused scan covers every host of the focused `/24`
//! set and a deep scan covers every `/24` of the Go `deepPrefixes` ranges
//! (`DEFAULT_MAX_PROBES = 0` means "the whole plan"). Tests and callers can
//! still set an explicit probe cap through `with_scan_config`. The deadline,
//! an optional [`ScanControl`], and plan exhaustion all stop the workers
//! promptly. Progress is time based and reported through the existing
//! `ProgressFn` used by the control API, so the panel/job shape is unchanged.
//!
//! Colo enrichment: the real probe (`WarpEndpointProbe`) handshakes first,
//! then — when trace enrichment is enabled — opens a short-lived `WarpLane`
//! against that exact endpoint and reads `colo=`/`loc=` from the live
//! `/cdn-cgi/trace` page, like the Go `enrichColos` pass. Anycast labels are
//! never invented: an endpoint whose trace fails simply carries no colo.
//!
//! Scans only run when the control API asks (`/api/v1/servers/scan[/deep]`);
//! constructing the scanner never touches the network. Results persist in the
//! Go-shaped `data_dir/endpoints.json` cache and are merged (first measured
//! RTT per address, colo carried forward) instead of replacing the file.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rand::Rng;
use rr_pool::api::{ProgressFn, ServerEndpoint, ServerScanner};
use rr_warp::{probe_endpoint, Identity, LaneConfig, WarpLane};

/// Go `cloudflare/network.ScannerPorts()` — the exact list the Go scanner
/// probes for every candidate address
/// (`vendor/github.com/shahradelahi/cloudflare-warp/cloudflare/network/endpoint.go:44`).
pub const SCAN_PORTS: &[u16] = &[
    443, 500, 854, 859, 864, 878, 880, 890, 891, 894, 903, 908, 928, 934, 939, 942, 943, 945, 946,
    955, 968, 987, 988, 1002, 1010, 1014, 1018, 1070, 1074, 1180, 1387, 1701, 1843, 2371, 2408,
    2506, 3138, 3476, 3581, 3854, 4177, 4198, 4233, 4443, 4500, 5279, 5956, 7103, 7152, 7156, 7281,
    7559, 8095, 8319, 8443, 8742, 8854, 8886,
];

/// Go `scanPrefixes()` focused set: the vendored `/24` and `2606:4700:d0/d1`
/// prefixes plus the explicit `162.159.19x`, `172.64.3x` and `d2/d3` extras
/// (`internal/scanner/scanner.go:374-404`).
const FOCUSED_V4: &[&str] = &[
    "162.159.192.0/24",
    "162.159.195.0/24",
    "188.114.96.0/24",
    "188.114.97.0/24",
    "188.114.98.0/24",
    "188.114.99.0/24",
    "162.159.193.0/24",
    "162.159.194.0/24",
    "162.159.196.0/24",
    "162.159.197.0/24",
    "162.159.198.0/24",
    "162.159.199.0/24",
    "172.64.36.0/24",
    "172.64.37.0/24",
];
const FOCUSED_V6: &[&str] = &[
    "2606:4700:d0::/48",
    "2606:4700:d1::/48",
    "2606:4700:d2::/48",
    "2606:4700:d3::/48",
];

/// Go `deepPrefixes()`: broader Cloudflare ranges known to carry WARP
/// endpoints, expanded by the Go scanner to `/24`s. Sampling happens inside
/// the prefix here, which is what the Go random IP generator does before it
/// walks the ports.
const DEEP_V4: &[&str] = &[
    "162.159.0.0/18",
    "188.114.96.0/20",
    "172.64.0.0/18",
    "104.16.0.0/18",
];

/// Go `ipscanner` default `MaxDesirableRTT` is 400 ms; the daemon passes the
/// configured `scan_max_rtt_ms`, so the cap stays a parameter.
const DEFAULT_WORKERS: usize = 64;
const MAX_WORKERS: usize = 256;
/// 0 = no truncation: the lazy plan covers the whole selected prefix set and
/// the scan timeout is the bound. The Go scanner likewise walks the whole
/// generated stream until its context deadline.
const DEFAULT_MAX_PROBES: usize = 0;
const MAX_PROBE_TIME: Duration = Duration::from_secs(4);
const PROGRESS_INTERVAL: Duration = Duration::from_millis(250);

/// One successful handshake, optionally enriched with the real serving colo.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProbeReply {
    pub rtt_ms: u64,
    pub colo: Option<String>,
    pub country: Option<String>,
}

impl ProbeReply {
    /// Convenience for tests and callers that only measure RTT.
    pub fn rtt(rtt_ms: u64) -> Self {
        Self {
            rtt_ms,
            ..Self::default()
        }
    }
}

pub type ProbeFn = Arc<dyn Fn(&str, Duration) -> Result<ProbeReply, String> + Send + Sync>;

/// Cooperative cancellation for a running scan. The scanner is synchronous
/// (it runs on a blocking worker); cancel from another thread is safe.
#[derive(Clone, Debug, Default)]
pub struct ScanControl {
    stop: Arc<AtomicBool>,
}

impl ScanControl {
    pub fn new() -> Self {
        Self::default()
    }

    #[allow(dead_code)] // public cancellation seam for API/job callers
    pub fn cancel(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Prefix {
    V4 { base: u32, bits: u8 },
    V6 { base: u128, bits: u8 },
}

fn mask_v4(bits: u8) -> u32 {
    if bits == 0 {
        0
    } else if bits >= 32 {
        u32::MAX
    } else {
        u32::MAX << (32 - bits)
    }
}

fn mask_v6(bits: u8) -> u128 {
    if bits == 0 {
        0
    } else if bits >= 128 {
        u128::MAX
    } else {
        u128::MAX << (128 - bits)
    }
}

impl Prefix {
    fn parse(value: &str) -> Option<Self> {
        let (addr, bits) = value.trim().split_once('/')?;
        let bits: u8 = bits.parse().ok()?;
        match addr.parse::<IpAddr>().ok()? {
            IpAddr::V4(ip) => {
                let bits = bits.min(32);
                Some(Self::V4 {
                    base: u32::from(ip) & mask_v4(bits),
                    bits,
                })
            }
            IpAddr::V6(ip) => {
                let bits = bits.min(128);
                Some(Self::V6 {
                    base: u128::from(ip) & mask_v6(bits),
                    bits,
                })
            }
        }
    }

    fn host_bits(&self) -> u8 {
        match self {
            Self::V4 { bits, .. } => 32 - bits,
            Self::V6 { bits, .. } => 128 - bits,
        }
    }

    /// Total host addresses when the prefix is small enough to enumerate
    /// (at most 256). Larger prefixes are sampled instead of materialized.
    fn enumerable_len(&self) -> Option<u64> {
        let host = self.host_bits();
        (host <= 8).then(|| 1u64 << host)
    }

    fn nth(&self, n: u64) -> IpAddr {
        match *self {
            Self::V4 { base, .. } => {
                let value = base.wrapping_add(n as u32);
                IpAddr::V4(Ipv4Addr::from(value))
            }
            Self::V6 { base, .. } => {
                let value = base.wrapping_add(n as u128);
                IpAddr::V6(Ipv6Addr::from(value))
            }
        }
    }

    fn sample(&self, rng: &mut impl Rng) -> IpAddr {
        match *self {
            Self::V4 { base, bits } => {
                let host = 32 - bits;
                if host == 0 {
                    return IpAddr::V4(Ipv4Addr::from(base));
                }
                let span = 1u64 << host;
                IpAddr::V4(Ipv4Addr::from(
                    base.wrapping_add(rng.gen_range(0..span) as u32),
                ))
            }
            Self::V6 { base, bits } => {
                let host = 128 - bits;
                let offset = if host == 0 {
                    0
                } else if host >= 128 {
                    rng.gen::<u128>()
                } else {
                    rng.gen::<u128>() & ((1u128 << host) - 1)
                };
                IpAddr::V6(Ipv6Addr::from(base.wrapping_add(offset)))
            }
        }
    }

    fn contains_prefix(&self, other: &Prefix) -> bool {
        match (*self, *other) {
            (
                Self::V4 { base, bits },
                Self::V4 {
                    base: ob,
                    bits: obits,
                },
            ) => obits >= bits && (ob & mask_v4(bits)) == base,
            (
                Self::V6 { base, bits },
                Self::V6 {
                    base: ob,
                    bits: obits,
                },
            ) => obits >= bits && (ob & mask_v6(bits)) == base,
            _ => false,
        }
    }

    #[cfg(test)]
    fn contains(&self, ip: IpAddr) -> bool {
        match (*self, ip) {
            (Self::V4 { base, bits }, IpAddr::V4(ip)) => u32::from(ip) & mask_v4(bits) == base,
            (Self::V6 { base, bits }, IpAddr::V6(ip)) => u128::from(ip) & mask_v6(bits) == base,
            _ => false,
        }
    }
}

fn parse_prefixes(values: &[&str]) -> Result<Vec<Prefix>, String> {
    values
        .iter()
        .map(|value| Prefix::parse(value).ok_or_else(|| format!("invalid scan prefix {value:?}")))
        .collect()
}

/// Go `deepPrefixes` expanded to the `/24` granularity the scanner walks.
fn deep_v4_prefixes() -> Vec<Prefix> {
    let mut out = Vec::new();
    for value in DEEP_V4 {
        let Some(prefix) = Prefix::parse(value) else {
            continue;
        };
        let Prefix::V4 { base, bits } = prefix else {
            continue;
        };
        let host = 32 - bits;
        if host < 8 {
            out.push(prefix);
            continue;
        }
        let count = 1u64 << (host - 8);
        for n in 0..count {
            out.push(Prefix::V4 {
                base: base.wrapping_add((n as u32) << 8),
                bits: 24,
            });
        }
    }
    out
}

/// Remove prefixes contained in another selected prefix so an overlapping
/// focused `/24` (or a narrower `/32`) is never probed twice. Sorted by
/// prefix length: a broader prefix wins.
fn dedupe_prefixes(prefixes: Vec<Prefix>) -> Vec<Prefix> {
    let mut sorted = prefixes;
    sorted.sort_by_key(|prefix| match prefix {
        Prefix::V4 { base, bits } => (0u8, *bits, *base as u128),
        Prefix::V6 { base, bits } => (1u8, *bits, *base),
    });
    let mut kept: Vec<Prefix> = Vec::new();
    for prefix in sorted {
        if kept.iter().any(|known| known.contains_prefix(&prefix)) {
            continue;
        }
        kept.push(prefix);
    }
    kept.sort_by_key(|prefix| match prefix {
        Prefix::V4 { base, bits } => (0u8, *bits, *base as u128),
        Prefix::V6 { base, bits } => (1u8, *bits, *base),
    });
    kept
}

#[derive(Clone, Debug)]
struct ScanTargets {
    v4: Vec<Prefix>,
    v6: Vec<Prefix>,
    ports: Vec<u16>,
    workers: usize,
    max_probes: usize,
}

impl Default for ScanTargets {
    fn default() -> Self {
        Self {
            v4: parse_prefixes(FOCUSED_V4).expect("built-in IPv4 scan prefixes are valid"),
            v6: parse_prefixes(FOCUSED_V6).expect("built-in IPv6 scan prefixes are valid"),
            ports: SCAN_PORTS.to_vec(),
            workers: DEFAULT_WORKERS,
            max_probes: DEFAULT_MAX_PROBES,
        }
    }
}

impl ScanTargets {
    fn for_mode(&self, ipv4: bool, deep: bool) -> Vec<Prefix> {
        let mut prefixes = if ipv4 {
            self.v4.clone()
        } else {
            self.v6.clone()
        };
        if deep && ipv4 {
            // Go `deepPrefixes` returns broad ranges which the ipscanner
            // expands into /24s (`internal/scanner/scanner.go:406-436`).
            // Expanding here is what makes the deep scan an AS13335 sweep
            // instead of a four-address sample.
            prefixes.extend(deep_v4_prefixes());
        }
        dedupe_prefixes(prefixes)
    }
}

/// One probe target. `ip` keys the success dedupe (Go keeps one endpoint per
/// probed address, even though every port is attempted).
#[derive(Clone, Debug)]
struct ScanTask {
    endpoint: String,
    ip: IpAddr,
}

/// One selected prefix plus the cursor information needed to derive its
/// `round`-th address without materializing every host.
struct PlanUnit {
    prefix: Prefix,
    first: u64,
    count: u64,
    samples: Vec<IpAddr>,
}

impl PlanUnit {
    fn ip_count(&self) -> u64 {
        if self.samples.is_empty() {
            self.count
        } else {
            self.samples.len() as u64
        }
    }

    fn ip_at(&self, step: u64) -> Option<IpAddr> {
        if !self.samples.is_empty() {
            return self.samples.get(step as usize).copied();
        }
        (step < self.count).then(|| self.prefix.nth(self.first + step))
    }
}

/// Lazy (address, port) stream. Only per-prefix cursors and per-round active
/// unit lists are stored, so the deep AS13335 sweep is O(prefixes x rounds)
/// metadata rather than millions of strings.
struct ScanPlan {
    explicit: Vec<ScanTask>,
    units: Vec<PlanUnit>,
    ports: Vec<u16>,
    round_offsets: Vec<usize>,
    round_units: Vec<Vec<u32>>,
    generated: usize,
}

impl ScanPlan {
    fn new(
        explicit: Vec<ScanTask>,
        prefixes: &[Prefix],
        ports: &[u16],
        generated_cap: usize,
    ) -> Self {
        let mut units = Vec::new();
        if !ports.is_empty() && generated_cap > 0 {
            let mut rng = rand::thread_rng();
            for prefix in prefixes {
                let unit = if let Some(total) = prefix.enumerable_len() {
                    let usable_start = if total > 2 { 1 } else { 0 };
                    let usable_end = if total > 2 { total - 1 } else { total };
                    PlanUnit {
                        prefix: *prefix,
                        first: usable_start,
                        count: usable_end.saturating_sub(usable_start),
                        samples: Vec::new(),
                    }
                } else {
                    // Large prefix: a bounded random sample, one entry per
                    // round, matching the Go ipscanner's random generator.
                    let mut samples = Vec::new();
                    let mut seen = HashSet::new();
                    for _ in 0..256 {
                        let ip = prefix.sample(&mut rng);
                        if seen.insert(ip) {
                            samples.push(ip);
                        }
                    }
                    PlanUnit {
                        prefix: *prefix,
                        first: 0,
                        count: 0,
                        samples,
                    }
                };
                if unit.ip_count() > 0 {
                    units.push(unit);
                }
            }
        }
        let max_ips = units.iter().map(PlanUnit::ip_count).max().unwrap_or(0);
        let mut round_offsets = vec![0usize];
        let mut round_units: Vec<Vec<u32>> = Vec::new();
        let mut acc = 0usize;
        for round in 0..max_ips {
            let active: Vec<u32> = units
                .iter()
                .enumerate()
                .filter(|(_, unit)| unit.ip_count() > round)
                .map(|(idx, _)| idx as u32)
                .collect();
            if active.is_empty() {
                break;
            }
            acc = acc.saturating_add(active.len().saturating_mul(ports.len()));
            round_offsets.push(acc);
            round_units.push(active);
            if acc >= generated_cap {
                break;
            }
        }
        let generated = acc.min(generated_cap);
        Self {
            explicit,
            units,
            ports: ports.to_vec(),
            round_offsets,
            round_units,
            generated,
        }
    }

    fn len(&self) -> usize {
        self.explicit.len().saturating_add(self.generated)
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get(&self, index: usize) -> Option<ScanTask> {
        if index < self.explicit.len() {
            return self.explicit.get(index).cloned();
        }
        let index = index - self.explicit.len();
        if index >= self.generated || self.ports.is_empty() || self.round_units.is_empty() {
            return None;
        }
        let round = self.round_offsets.partition_point(|&off| off <= index) - 1;
        let local = index - self.round_offsets[round];
        let unit_slot = local / self.ports.len();
        let port = self.ports[local % self.ports.len()];
        let unit_idx = *self.round_units.get(round)?.get(unit_slot)? as usize;
        let unit = self.units.get(unit_idx)?;
        let ip = unit.ip_at(round as u64)?;
        Some(ScanTask {
            endpoint: format_endpoint(ip, port),
            ip,
        })
    }
}

pub struct EndpointScanner {
    cache_path: PathBuf,
    selected_path: PathBuf,
    endpoints: Mutex<Vec<ServerEndpoint>>,
    probe: ProbeFn,
    max_rtt_ms: u64,
    configured: Vec<String>,
    targets: ScanTargets,
}

impl EndpointScanner {
    pub fn new(
        cache_path: PathBuf,
        selected_path: PathBuf,
        configured: Vec<String>,
        max_rtt_ms: u64,
        probe: ProbeFn,
    ) -> Self {
        let endpoints = fs::read(&cache_path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<Vec<ServerEndpoint>>(&raw).ok())
            .unwrap_or_default();
        Self {
            cache_path,
            selected_path,
            endpoints: Mutex::new(sort_endpoints(endpoints)),
            probe,
            max_rtt_ms,
            configured,
            targets: ScanTargets::default(),
        }
    }

    /// Replace the CIDR/port/worker plan (tests and operator overrides). No
    /// network I/O happens here.
    #[allow(dead_code, clippy::too_many_arguments)] // operator/test scan plan override
    pub fn with_scan_config(
        mut self,
        v4: &[&str],
        v6: &[&str],
        ports: &[u16],
        workers: usize,
        max_probes: usize,
    ) -> Result<Self, String> {
        if ports.is_empty() {
            return Err("scan port list is empty".to_string());
        }
        let workers = workers.clamp(1, MAX_WORKERS);
        self.targets = ScanTargets {
            v4: parse_prefixes(v4)?,
            v6: parse_prefixes(v6)?,
            ports: {
                let mut ports = ports.to_vec();
                ports.sort_unstable();
                ports.dedup();
                ports
            },
            workers,
            max_probes: max_probes.max(1),
        };
        Ok(self)
    }

    fn persist_locked(&self, endpoints: &[ServerEndpoint]) -> Result<(), String> {
        if let Some(parent) = self.cache_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("create endpoint cache dir {}: {err}", parent.display()))?;
        }
        let data = serde_json::to_vec_pretty(endpoints)
            .map_err(|err| format!("serialize endpoint cache: {err}"))?;
        let tmp = self.cache_path.with_extension("json.tmp");
        fs::write(&tmp, data).map_err(|err| format!("write {}: {err}", tmp.display()))?;
        fs::rename(&tmp, &self.cache_path)
            .map_err(|err| format!("rename {}: {err}", self.cache_path.display()))?;
        Ok(())
    }

    /// Build a lazy probe plan: explicit configured/cached endpoints first
    /// (they are the best-known servers), then an interleaved walk of the
    /// selected CIDR prefixes. The plan materializes only one IP per prefix
    /// per round; `get(i)` derives the address and port, so a full AS13335
    /// sweep does not allocate millions of `(ip, port)` strings up front.
    fn build_plan(&self, prefixes: &[Prefix]) -> ScanPlan {
        let mut explicit = Vec::new();
        let mut seen_endpoints = HashSet::new();

        let cached = self
            .endpoints
            .lock()
            .map(|eps| eps.iter().map(|e| e.addr.clone()).collect::<Vec<_>>())
            .unwrap_or_default();
        let cap = if self.targets.max_probes == 0 {
            usize::MAX
        } else {
            self.targets.max_probes
        };
        for addr in self.configured.iter().chain(cached.iter()) {
            if explicit.len() >= cap {
                break;
            }
            let addr = addr.trim();
            if addr.is_empty() || !seen_endpoints.insert(addr.to_string()) {
                continue;
            }
            let Some(ip) = split_endpoint(addr) else {
                continue;
            };
            explicit.push(ScanTask {
                endpoint: addr.to_string(),
                ip,
            });
        }

        let explicit_len = explicit.len();
        ScanPlan::new(
            explicit,
            prefixes,
            &self.targets.ports,
            cap.saturating_sub(explicit_len.min(cap)),
        )
    }

    fn merge_found(&self, found: Vec<ServerEndpoint>) -> Result<Vec<ServerEndpoint>, String> {
        let merged = {
            let mut cache = self
                .endpoints
                .lock()
                .map_err(|_| "endpoint cache lock poisoned".to_string())?;
            for row in found.iter() {
                if let Some(existing) = cache.iter_mut().find(|e| e.addr == row.addr) {
                    existing.rtt_ms = row.rtt_ms;
                    existing.scanned_at = row.scanned_at.clone();
                    existing.dead = false;
                    existing.fail_count = 0;
                    existing.last_probe = Some(row.scanned_at.clone());
                    existing.last_ok = Some(row.scanned_at.clone());
                    if row.colo.is_some() {
                        existing.colo = row.colo.clone();
                    }
                    if row.country.is_some() {
                        existing.country = row.country.clone();
                    }
                    if row.lat.is_some() {
                        existing.lat = row.lat;
                    }
                    if row.lon.is_some() {
                        existing.lon = row.lon;
                    }
                } else {
                    cache.push(row.clone());
                }
            }
            *cache = sort_endpoints(std::mem::take(&mut *cache));
            self.persist_locked(&cache)?;
            cache.clone()
        };
        Ok(merged)
    }

    /// Scan with an external cancellation handle. Returns the merged cache
    /// when at least one handshake succeeded; a cancelled scan with no
    /// measured endpoint is an honest error, exactly like a scan that never
    /// completed a handshake.
    pub fn scan_cancellable(
        &self,
        timeout: Duration,
        ipv4: bool,
        deep: bool,
        progress: ProgressFn,
        cancel: &ScanControl,
    ) -> Result<Vec<ServerEndpoint>, String> {
        let prefixes = self.targets.for_mode(ipv4, deep);
        let plan = self.build_plan(&prefixes);
        if plan.is_empty() {
            return Err("no endpoint candidates configured".to_string());
        }
        let timeout = timeout.max(Duration::from_millis(1));
        let started = Instant::now();
        let cursor = AtomicUsize::new(0);
        let stop = AtomicBool::new(false);
        let attempts = AtomicUsize::new(0);
        let handshakes = AtomicUsize::new(0);
        let found: Mutex<HashMap<IpAddr, ServerEndpoint>> = Mutex::new(HashMap::new());
        let last_error = Mutex::new(None::<String>);
        let last_progress = Mutex::new(Instant::now() - PROGRESS_INTERVAL);
        let workers = self.targets.workers.clamp(1, MAX_WORKERS).min(plan.len());

        progress(
            0,
            &format!(
                "scanning {} candidate(s) over {} port(s) with {} worker(s)",
                plan.len(),
                self.targets.ports.len(),
                workers
            ),
        );

        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| loop {
                    if cancel.is_cancelled() || stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let index = cursor.fetch_add(1, Ordering::Relaxed);
                    let Some(task) = plan.get(index) else {
                        break;
                    };
                    if found
                        .lock()
                        .map(|rows| rows.contains_key(&task.ip))
                        .unwrap_or(false)
                    {
                        continue;
                    }
                    let remaining = timeout.saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        stop.store(true, Ordering::Relaxed);
                        break;
                    }
                    {
                        let mut last = match last_progress.lock() {
                            Ok(last) => last,
                            Err(poison) => poison.into_inner(),
                        };
                        if last.elapsed() >= PROGRESS_INTERVAL {
                            *last = Instant::now();
                            let elapsed = started.elapsed().as_millis() as i64;
                            let total = timeout.as_millis().max(1) as i64;
                            let pct = ((elapsed * 100) / total).clamp(0, 99) as i32;
                            let probed = attempts.load(Ordering::Relaxed);
                            let hits = handshakes.load(Ordering::Relaxed);
                            progress(
                                pct,
                                &format!("probed {probed} candidate(s), {hits} handshake(s)"),
                            );
                        }
                    }
                    attempts.fetch_add(1, Ordering::Relaxed);
                    let per_probe = remaining.min(MAX_PROBE_TIME);
                    match (self.probe)(&task.endpoint, per_probe) {
                        Ok(reply) => {
                            handshakes.fetch_add(1, Ordering::Relaxed);
                            if self.max_rtt_ms > 0 && reply.rtt_ms > self.max_rtt_ms {
                                continue;
                            }
                            let row = ServerEndpoint {
                                addr: task.endpoint.clone(),
                                rtt_ms: reply.rtt_ms as i64,
                                scanned_at: rr_pool::control::rfc3339_now(),
                                colo: reply.colo,
                                country: reply.country,
                                ..ServerEndpoint::default()
                            };
                            if let Ok(mut rows) = found.lock() {
                                rows.entry(task.ip).or_insert(row);
                            }
                        }
                        Err(err) => {
                            if let Ok(mut slot) = last_error.lock() {
                                *slot = Some(err);
                            }
                        }
                    }
                });
            }
        });

        let attempts = attempts.load(Ordering::Relaxed);
        let handshakes = handshakes.load(Ordering::Relaxed);
        if handshakes == 0 {
            let mut detail = last_error
                .lock()
                .ok()
                .and_then(|slot| slot.clone())
                .map(|err| format!("; last error: {err}"))
                .unwrap_or_default();
            if cancel.is_cancelled() {
                detail.push_str("; scan cancelled");
            }
            return Err(format!(
                "endpoint scan failed: no WARP handshake succeeded in {attempts} attempt(s){detail}"
            ));
        }
        let mut found: Vec<ServerEndpoint> = found
            .into_inner()
            .unwrap_or_default()
            .into_values()
            .collect();
        found.sort_by(|a, b| a.addr.cmp(&b.addr));
        let merged = self.merge_found(found)?;
        progress(100, &format!("found {} endpoints", merged.len()));
        Ok(merged)
    }

    fn select_inner(&self, addr: &str) -> Result<(), String> {
        let addr = addr.trim();
        if addr.is_empty() {
            return Err("addr required".to_string());
        }
        let known = self
            .endpoints
            .lock()
            .map_err(|_| "endpoint cache lock poisoned".to_string())?
            .iter()
            .any(|e| e.addr == addr);
        if !known {
            return Err(format!("unknown server: {addr}"));
        }
        if let Some(parent) = self.selected_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("create state dir {}: {err}", parent.display()))?;
        }
        let tmp = self.selected_path.with_extension("tmp");
        fs::write(&tmp, format!("{addr}\n")).map_err(|err| format!("write selection: {err}"))?;
        fs::rename(&tmp, &self.selected_path).map_err(|err| format!("save selection: {err}"))?;
        Ok(())
    }
}

fn split_endpoint(addr: &str) -> Option<IpAddr> {
    let (host, _) = if let Some(rest) = addr.strip_prefix('[') {
        let end = rest.find(']')?;
        (&rest[..end], &rest[end + 1..])
    } else {
        addr.rsplit_once(':')?
    };
    host.parse().ok()
}

fn format_endpoint(ip: IpAddr, port: u16) -> String {
    match ip {
        IpAddr::V4(ip) => format!("{ip}:{port}"),
        IpAddr::V6(ip) => format!("[{ip}]:{port}"),
    }
}

fn sort_endpoints(mut endpoints: Vec<ServerEndpoint>) -> Vec<ServerEndpoint> {
    endpoints.sort_by(|a, b| {
        a.dead
            .cmp(&b.dead)
            .then(a.rtt_ms.cmp(&b.rtt_ms))
            .then(a.addr.cmp(&b.addr))
    });
    endpoints
}

impl ServerScanner for EndpointScanner {
    fn list(&self) -> Result<Vec<ServerEndpoint>, String> {
        self.endpoints
            .lock()
            .map(|eps| eps.clone())
            .map_err(|_| "endpoint cache lock poisoned".to_string())
    }

    fn scan(
        &self,
        timeout: Duration,
        ipv4: bool,
        deep: bool,
        progress: ProgressFn,
    ) -> Result<Vec<ServerEndpoint>, String> {
        self.scan_cancellable(timeout, ipv4, deep, progress, &ScanControl::new())
    }

    fn select(&self, addr: &str) -> Result<(), String> {
        self.select_inner(addr)
    }
}

/// Real endpoint probe: one WireGuard handshake against the candidate using a
/// registered account identity. On success it optionally opens a short-lived
/// lane to the same endpoint and traces the live serving colo. No account
/// means the scan fails honestly.
pub struct WarpEndpointProbe {
    accounts_dir: PathBuf,
    identity: Mutex<Option<(PathBuf, Identity)>>,
    trace_colos: bool,
    /// Colo traces start a real lane, so never more than a few at once.
    trace_slots: Arc<tokio::sync::Semaphore>,
}

thread_local! {
    static PROBE_RUNTIME: RefCell<Option<tokio::runtime::Runtime>> =
        const { RefCell::new(None) };
}

fn with_probe_runtime<T>(
    run: impl FnOnce(&tokio::runtime::Runtime) -> Result<T, String>,
) -> Result<T, String> {
    PROBE_RUNTIME.with(|slot| {
        let mut slot = slot
            .try_borrow_mut()
            .map_err(|_| "probe runtime already borrowed".to_string())?;
        if slot.is_none() {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| format!("probe runtime: {err}"))?;
            *slot = Some(runtime);
        }
        run(slot.as_ref().expect("probe runtime initialized"))
    })
}

impl WarpEndpointProbe {
    pub fn new(accounts_dir: PathBuf) -> Self {
        Self {
            accounts_dir,
            identity: Mutex::new(None),
            trace_colos: true,
            trace_slots: Arc::new(tokio::sync::Semaphore::new(4)),
        }
    }

    /// Disable the trace enrichment (handshake-only probes, useful for load
    /// tests where starting a lane per hit would distort the measurement).
    #[allow(dead_code)] // load-test/operator switch
    pub fn without_trace(mut self) -> Self {
        self.trace_colos = false;
        self
    }

    fn account_identity(&self) -> Result<(PathBuf, Identity), String> {
        let mut slot = self
            .identity
            .lock()
            .map_err(|_| "identity cache lock poisoned".to_string())?;
        if let Some(cached) = slot.as_ref() {
            return Ok(cached.clone());
        }
        let account = rr_warp::list_accounts(&self.accounts_dir)
            .map_err(|err| format!("read accounts {}: {err}", self.accounts_dir.display()))?
            .into_iter()
            .next()
            .ok_or_else(|| {
                format!(
                    "no WARP account registered under {} (register an account first)",
                    self.accounts_dir.display()
                )
            })?;
        let identity =
            Identity::load(&account.path).map_err(|err| format!("load identity: {err}"))?;
        let cached = (account.path, identity);
        *slot = Some(cached.clone());
        Ok(cached)
    }

    fn trace_endpoint(
        runtime: &tokio::runtime::Runtime,
        account_dir: &std::path::Path,
        endpoint: &str,
        timeout: Duration,
    ) -> Option<(String, Option<String>)> {
        {
            let mut cfg = LaneConfig::new(
                account_dir.to_path_buf(),
                SocketAddr::from(([127, 0, 0, 1], 0)),
                SocketAddr::from(([127, 0, 0, 1], 0)),
            );
            cfg.endpoint = Some(endpoint.to_string());
            cfg.endpoints.clear();
            cfg.require_ipv6 = false;
            cfg.handshake_timeout = timeout;
            cfg.dial_timeout = timeout;
            cfg.probe_timeout = timeout;
            let traced = runtime.block_on(async {
                let traced = async {
                    let mut lane = WarpLane::start(cfg).await.ok()?;
                    let egress = lane.probe().await.ok();
                    let _ = tokio::time::timeout(Duration::from_secs(2), lane.stop()).await;
                    egress
                };
                tokio::time::timeout(timeout, traced).await.ok().flatten()
            });
            traced.and_then(|egress| {
                let colo = egress.colo?;
                Some((colo, egress.country))
            })
        }
    }
}

impl WarpEndpointProbe {
    pub fn as_fn(self: Arc<Self>) -> ProbeFn {
        Arc::new(move |endpoint: &str, timeout: Duration| {
            let (account_dir, identity) = self.account_identity()?;
            with_probe_runtime(|runtime| {
                let health = runtime.block_on(probe_endpoint(&identity, endpoint, timeout));
                if !health.ok {
                    return Err(format!("handshake failed for {endpoint}"));
                }
                let mut reply = ProbeReply::rtt(health.rtt_ms);
                if self.trace_colos {
                    let budget = timeout.min(Duration::from_secs(2));
                    if let Ok(_slot) = self.trace_slots.try_acquire() {
                        if let Some((colo, country)) =
                            Self::trace_endpoint(runtime, &account_dir, endpoint, budget)
                        {
                            reply.colo = Some(colo);
                            reply.country = country;
                        }
                    }
                }
                Ok(reply)
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn scratch(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "rr-wrouter-scan-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn root_path(root: &std::path::Path, name: &str) -> PathBuf {
        root.join(name)
    }

    fn scanner_with(
        label: &str,
        v4: &[&str],
        v6: &[&str],
        ports: &[u16],
        workers: usize,
        max_probes: usize,
        probe: ProbeFn,
    ) -> (EndpointScanner, PathBuf) {
        let root = scratch(label);
        let scanner = EndpointScanner::new(
            root.join("endpoints.json"),
            root.join("selected.txt"),
            Vec::new(),
            800,
            probe,
        )
        .with_scan_config(v4, v6, ports, workers, max_probes)
        .unwrap();
        (scanner, root)
    }

    #[test]
    fn cidr_expansion_skips_network_and_broadcast() {
        let prefix = Prefix::parse("192.0.2.0/30").unwrap();
        assert_eq!(prefix.enumerable_len(), Some(4));
        let ips: Vec<IpAddr> = (1..3).map(|n| prefix.nth(n)).collect();
        assert_eq!(
            ips,
            vec![
                "192.0.2.1".parse::<IpAddr>().unwrap(),
                "192.0.2.2".parse::<IpAddr>().unwrap()
            ]
        );
        assert!(prefix.contains(ips[0]));
        assert!(!prefix.contains("192.0.3.1".parse().unwrap()));

        let v6 = Prefix::parse("2606:4700:d0::/126").unwrap();
        assert!(v6.contains("2606:4700:d0::2".parse().unwrap()));
        assert!(!v6.contains("2606:4700:d1::1".parse().unwrap()));
    }

    #[test]
    fn scan_probes_each_candidate_once_with_bounded_workers() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let counts = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
        let active_probe = active.clone();
        let peak_probe = peak.clone();
        let counts_probe = counts.clone();
        let probe: ProbeFn = Arc::new(move |addr, _| {
            let now = active_probe.fetch_add(1, Ordering::SeqCst) + 1;
            peak_probe.fetch_max(now, Ordering::SeqCst);
            *counts_probe
                .lock()
                .unwrap()
                .entry(addr.to_string())
                .or_default() += 1;
            std::thread::sleep(Duration::from_millis(10));
            active_probe.fetch_sub(1, Ordering::SeqCst);
            Ok(ProbeReply::rtt(50))
        });
        let (scanner, root) = scanner_with(
            "workers",
            &["192.0.2.0/29"],
            &[],
            &[2408, 443],
            3,
            64,
            probe,
        );
        let progress: ProgressFn = Arc::new(|_, _| {});
        let found = scanner
            .scan(Duration::from_secs(5), true, false, progress)
            .unwrap();
        assert_eq!(found.len(), 6, "{found:?}");
        assert_eq!(peak.load(Ordering::SeqCst), 3);
        assert!(counts.lock().unwrap().values().all(|count| *count == 1));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn overlapping_prefixes_do_not_double_probe() {
        let order = Arc::new(Mutex::new(Vec::<String>::new()));
        let order_probe = order.clone();
        let probe: ProbeFn = Arc::new(move |addr, _| {
            order_probe.lock().unwrap().push(addr.to_string());
            Ok(ProbeReply::rtt(20))
        });
        let (scanner, root) = scanner_with(
            "dedupe",
            &["192.0.2.0/30", "192.0.2.1/32"],
            &[],
            &[2408],
            2,
            16,
            probe,
        );
        let progress: ProgressFn = Arc::new(|_, _| {});
        let found = scanner
            .scan(Duration::from_secs(5), true, false, progress)
            .unwrap();
        assert_eq!(found.len(), 2);
        let probed = order.lock().unwrap().clone();
        assert_eq!(probed.len(), 2, "{probed:?}");
        let mut unique = probed.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), 2);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn ipv6_scan_is_accepted_and_formatted() {
        let probe: ProbeFn = Arc::new(|addr, _| {
            assert!(addr.starts_with("[2606:4700:d0::"), "{addr}");
            Ok(ProbeReply::rtt(42))
        });
        let (scanner, root) =
            scanner_with("ipv6", &[], &["2606:4700:d0::/126"], &[2408], 2, 16, probe);
        let progress: ProgressFn = Arc::new(|_, _| {});
        let found = scanner
            .scan(Duration::from_secs(5), false, false, progress)
            .unwrap();
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found.iter().all(|row| row.addr.ends_with(":2408")));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn cancellation_stops_a_long_scan_with_partial_results() {
        let probe: ProbeFn = Arc::new(|_, _| {
            std::thread::sleep(Duration::from_millis(15));
            Ok(ProbeReply::rtt(30))
        });
        let (scanner, root) =
            scanner_with("cancel", &["162.159.0.0/16"], &[], &[2408], 4, 5_000, probe);
        let progress: ProgressFn = Arc::new(|_, _| {});
        let control = ScanControl::new();
        let cancel = control.clone();
        let started = Instant::now();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(250));
            cancel.cancel();
        });
        let found = scanner
            .scan_cancellable(Duration::from_secs(10), true, false, progress, &control)
            .unwrap();
        handle.join().unwrap();
        assert!(!found.is_empty());
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "cancel took {:?}",
            started.elapsed()
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn timeout_without_handshake_is_an_error_not_an_empty_success() {
        let probe: ProbeFn = Arc::new(|_, _| {
            std::thread::sleep(Duration::from_millis(25));
            Err("unreachable".to_string())
        });
        let (scanner, root) = scanner_with(
            "timeout",
            &["162.159.0.0/16"],
            &[],
            &[2408],
            2,
            100_000,
            probe,
        );
        let progress: ProgressFn = Arc::new(|_, _| {});
        let started = Instant::now();
        let err = scanner
            .scan(Duration::from_millis(120), true, false, progress)
            .unwrap_err();
        assert!(err.contains("no WARP handshake succeeded"), "{err}");
        assert!(err.contains("unreachable"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(2));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scan_ranks_by_real_probe_rtt_and_persists() {
        let root = scratch("rank");
        let cache = root.join("endpoints.json");
        let probes = Arc::new(AtomicUsize::new(0));
        let probe_count = probes.clone();
        let probe: ProbeFn = Arc::new(move |addr, _| {
            probe_count.fetch_add(1, Ordering::Relaxed);
            match addr {
                "162.159.192.1:2408" => Ok(ProbeReply::rtt(180)),
                "188.114.96.2:908" => Ok(ProbeReply {
                    rtt_ms: 40,
                    colo: Some("KIV".into()),
                    country: Some("MD".into()),
                }),
                _ => Err("unreachable".to_string()),
            }
        });
        let scanner = EndpointScanner::new(
            cache.clone(),
            root.join("selected.txt"),
            vec!["162.159.192.1:2408".into(), "188.114.96.2:908".into()],
            800,
            probe,
        )
        .with_scan_config(&[], &[], &[2408], 2, 2)
        .unwrap();
        let progress: ProgressFn = Arc::new(|_, _| {});
        let found = scanner
            .scan(Duration::from_secs(30), true, false, progress)
            .unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].addr, "188.114.96.2:908");
        assert_eq!(found[0].colo.as_deref(), Some("KIV"));
        assert!(probes.load(Ordering::Relaxed) >= 2);

        let cache_on_disk: Vec<ServerEndpoint> =
            serde_json::from_slice(&fs::read(&cache).unwrap()).unwrap();
        assert_eq!(cache_on_disk.len(), 2);

        let reloaded = EndpointScanner::new(
            cache,
            root.join("selected.txt"),
            vec![],
            800,
            Arc::new(|_, _| Err("unreachable".into())),
        );
        assert_eq!(reloaded.list().unwrap().len(), 2);
        reloaded.select("188.114.96.2:908").unwrap();
        assert!(reloaded.select("203.0.113.9:2408").is_err());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scan_without_any_handshake_is_an_error_not_an_empty_success() {
        let root = scratch("nohandshake");
        let probe: ProbeFn = Arc::new(|_, _| Err("no WARP account registered".to_string()));
        let scanner = EndpointScanner::new(
            root.join("endpoints.json"),
            root.join("selected.txt"),
            vec!["162.159.192.1:2408".into()],
            800,
            probe,
        )
        .with_scan_config(&[], &[], &[2408], 1, 1)
        .unwrap();
        let err = scanner
            .scan(Duration::from_secs(1), true, false, Arc::new(|_, _| {}))
            .unwrap_err();
        assert!(err.contains("no WARP handshake succeeded"), "{err}");
        assert!(err.contains("no WARP account registered"), "{err}");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn probe_without_accounts_fails_honestly() {
        let root = scratch("noacct");
        let probe = Arc::new(WarpEndpointProbe::new(root.join("accounts"))).as_fn();
        let err = probe("162.159.192.1:2408", Duration::from_secs(1)).unwrap_err();
        assert!(err.contains("no WARP account registered"), "{err}");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn lazy_plan_covers_the_whole_focused_and_deep_sets() {
        let root = scratch("plan-coverage");
        let (scanner, root) = {
            let scanner = EndpointScanner::new(
                root_path(&root, "endpoints.json"),
                root_path(&root, "selected.txt"),
                Vec::new(),
                800,
                Arc::new(|_, _| Err("unreachable".into())),
            );
            (scanner, root)
        };
        let focused = scanner.build_plan(&scanner.targets.for_mode(true, false));
        assert_eq!(
            focused.len(),
            14 * 254 * 58,
            "every focused /24 host x every Go scan port"
        );
        let first = focused.get(0).unwrap();
        assert_eq!(first.endpoint, "162.159.192.1:443");
        let deep = scanner.build_plan(&scanner.targets.for_mode(true, true));
        assert_eq!(
            deep.len(),
            216 * 254 * 58,
            "deep sweep spans the whole 216-prefix /24 set"
        );
        for index in [0usize, 1, deep.len() / 2, deep.len() - 1] {
            let task = deep.get(index).expect("task");
            let (host, _) = task.endpoint.rsplit_once(':').unwrap();
            let ip: IpAddr = host.trim_matches(['[', ']']).parse().unwrap();
            assert!(matches!(ip, IpAddr::V4(_)));
            let last = match ip {
                IpAddr::V4(ip) => u32::from(ip) & 0xff,
                IpAddr::V6(_) => unreachable!(),
            };
            assert!(
                last != 0 && last != 255,
                "network/broadcast probed: {task:?}"
            );
        }
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn explicit_probe_cap_truncates_without_materializing_past_it() {
        let probe: ProbeFn = Arc::new(|_, _| Ok(ProbeReply::rtt(10)));
        let (scanner, root) =
            scanner_with("cap", &["192.0.2.0/24"], &[], &[2408, 443], 2, 7, probe);
        let plan = scanner.build_plan(&scanner.targets.for_mode(true, false));
        assert_eq!(plan.len(), 7);
        assert!(plan.get(6).is_some());
        assert!(plan.get(7).is_none());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn default_targets_match_go_prefixes_and_ports() {
        let targets = ScanTargets::default();
        assert_eq!(targets.v4.len(), 14);
        assert_eq!(targets.v6.len(), 4);
        assert_eq!(targets.ports.len(), 58);
        assert_eq!(targets.ports[0], 443);
        assert_eq!(targets.ports[34], 2408);
        let deep = targets.for_mode(true, true);
        // Go deep = focused prefixes + the four deep ranges expanded to /24:
        // 208 /24 in the deep ranges; the 8 focused 162.159.19x /24s sit
        // outside 162.159.0.0/18, so the union is 216.
        assert_eq!(deep.len(), 216, "Go deep ranges expand to 216 /24s");
        assert!(deep
            .iter()
            .any(|p| p.contains("104.16.0.1".parse().unwrap())));
        assert!(deep
            .iter()
            .all(|p| matches!(p, Prefix::V4 { bits: 24, .. })));
        assert_eq!(targets.for_mode(false, true).len(), 4);
    }
}
