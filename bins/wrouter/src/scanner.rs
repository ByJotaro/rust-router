//! WARP endpoint scanner and cache.
//!
//! The scan measures a real WireGuard handshake per candidate through
//! `rr_warp::probe_endpoint` and ranks by measured RTT. Colo/country are left
//! absent unless a live trace supplied them: Cloudflare WARP endpoints are
//! anycast, so a GeoIP label would be fiction. Results persist in the Go-shaped
//! `data_dir/endpoints.json` cache and are merged (best RTT per address)
//! rather than replaced, so a partial scan never loses known servers.

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rr_pool::api::{ProgressFn, ServerEndpoint, ServerScanner};
use rr_warp::{probe_endpoint, Identity};

pub type ProbeFn = Arc<dyn Fn(&str, Duration) -> Result<u64, String> + Send + Sync>;

/// Focused candidate list: the Rust transport defaults plus the additional
/// anycast addresses the Go scanner calls out (162.159.19x / 188.114.9x /
/// 172.64.3x blocks). Every entry is probed for real; unreachable addresses
/// simply produce no cache row.
const KNOWN_ENDPOINTS: &[&str] = &[
    "162.159.192.1:2408",
    "162.159.192.2:2408",
    "162.159.192.6:2408",
    "162.159.192.10:2408",
    "162.159.192.1:908",
    "162.159.193.1:2408",
    "162.159.194.1:2408",
    "162.159.195.1:2408",
    "162.159.196.1:2408",
    "162.159.197.1:2408",
    "162.159.198.1:2408",
    "162.159.199.1:2408",
    "188.114.96.2:908",
    "188.114.96.2:2408",
    "188.114.97.2:908",
    "188.114.98.2:908",
    "188.114.99.2:908",
    "172.64.36.1:2408",
    "172.64.37.1:2408",
];

/// Deep scan adds more hosts from the same ranges (bounded: this is not the
/// Go full-AS13335 sweep, and the job says how many candidates it probed).
const DEEP_ENDPOINTS: &[&str] = &[
    "162.159.192.3:2408",
    "162.159.192.4:2408",
    "162.159.192.5:2408",
    "162.159.192.7:2408",
    "162.159.192.8:2408",
    "162.159.192.9:2408",
    "162.159.193.2:2408",
    "162.159.194.2:2408",
    "162.159.195.2:2408",
    "188.114.96.3:908",
    "188.114.97.3:908",
    "188.114.98.3:908",
    "188.114.99.3:908",
    "172.64.36.2:2408",
    "172.64.37.2:2408",
];

pub struct EndpointScanner {
    cache_path: PathBuf,
    selected_path: PathBuf,
    endpoints: Mutex<Vec<ServerEndpoint>>,
    probe: ProbeFn,
    max_rtt_ms: u64,
    configured: Vec<String>,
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
        }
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

    fn candidates(&self, deep: bool) -> Vec<String> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        let cached = self
            .endpoints
            .lock()
            .map(|eps| eps.iter().map(|e| e.addr.clone()).collect::<Vec<_>>())
            .unwrap_or_default();
        for addr in self.configured.iter().map(String::as_str) {
            let addr = addr.trim();
            if !addr.is_empty() && seen.insert(addr.to_string()) {
                out.push(addr.to_string());
            }
        }
        for addr in cached.iter().map(String::as_str) {
            let addr = addr.trim();
            if !addr.is_empty() && seen.insert(addr.to_string()) {
                out.push(addr.to_string());
            }
        }
        for addr in KNOWN_ENDPOINTS {
            if seen.insert((*addr).to_string()) {
                out.push((*addr).to_string());
            }
        }
        if deep {
            for addr in DEEP_ENDPOINTS {
                if seen.insert((*addr).to_string()) {
                    out.push((*addr).to_string());
                }
            }
        }
        out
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
        if !ipv4 {
            return Err(
                "IPv6 endpoint scanning is not implemented; probe explicit IPv4 endpoints"
                    .to_string(),
            );
        }
        let candidates = self.candidates(deep);
        if candidates.is_empty() {
            return Err("no endpoint candidates configured".to_string());
        }
        let started = Instant::now();
        let mut found = Vec::new();
        let mut attempts = 0usize;
        let mut handshakes = 0usize;
        let mut last_error = None;
        for (index, addr) in candidates.iter().enumerate() {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                break;
            }
            progress(
                ((index * 100) / candidates.len()) as i32,
                &format!("probing {addr}"),
            );
            let per_probe = remaining.min(Duration::from_secs(4));
            attempts += 1;
            match (self.probe)(addr, per_probe) {
                Ok(rtt_ms) => {
                    handshakes += 1;
                    if self.max_rtt_ms > 0 && rtt_ms > self.max_rtt_ms {
                        continue;
                    }
                    found.push(ServerEndpoint {
                        addr: addr.clone(),
                        rtt_ms: rtt_ms as i64,
                        scanned_at: rr_pool::control::rfc3339_now(),
                        ..ServerEndpoint::default()
                    });
                }
                Err(err) => last_error = Some(err),
            }
        }
        if handshakes == 0 {
            return Err(format!(
                "endpoint scan failed: no WARP handshake succeeded in {attempts} attempt(s){}",
                last_error
                    .map(|err| format!("; last error: {err}"))
                    .unwrap_or_default()
            ));
        }
        // Merge: a measured row replaces the cached row for the same address;
        // rows that were not probed in this window stay untouched.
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
                } else {
                    cache.push(row.clone());
                }
            }
            *cache = sort_endpoints(std::mem::take(&mut *cache));
            self.persist_locked(&cache)?;
            cache.clone()
        };
        progress(100, &format!("found {} endpoints", found.len()));
        Ok(merged)
    }

    fn select(&self, addr: &str) -> Result<(), String> {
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

/// Real endpoint probe: one WireGuard handshake against the candidate using a
/// registered account identity. No account means the scan fails honestly.
pub struct WarpEndpointProbe {
    accounts_dir: PathBuf,
    identity: Mutex<Option<Identity>>,
}

impl WarpEndpointProbe {
    pub fn new(accounts_dir: PathBuf) -> Self {
        Self {
            accounts_dir,
            identity: Mutex::new(None),
        }
    }

    fn identity(&self) -> Result<Identity, String> {
        let mut slot = self
            .identity
            .lock()
            .map_err(|_| "identity cache lock poisoned".to_string())?;
        if let Some(identity) = slot.as_ref() {
            return Ok(identity.clone());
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
        *slot = Some(identity.clone());
        Ok(identity)
    }
}

impl WarpEndpointProbe {
    pub fn as_fn(self: Arc<Self>) -> ProbeFn {
        Arc::new(move |endpoint: &str, timeout: Duration| {
            let identity = self.identity()?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| format!("probe runtime: {err}"))?;
            let health = runtime.block_on(probe_endpoint(&identity, endpoint, timeout));
            if health.ok {
                Ok(health.rtt_ms)
            } else {
                Err(format!("handshake failed for {endpoint}"))
            }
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
        );
        let err = scanner
            .scan(Duration::from_secs(1), true, false, Arc::new(|_, _| {}))
            .unwrap_err();
        assert!(err.contains("no WARP handshake succeeded"), "{err}");
        assert!(err.contains("no WARP account registered"), "{err}");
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
                "162.159.192.1:2408" => Ok(180),
                "188.114.96.2:908" => Ok(40),
                _ => Err("unreachable".to_string()),
            }
        });
        let scanner = EndpointScanner::new(
            cache.clone(),
            root.join("selected.txt"),
            vec!["162.159.192.1:2408".into(), "188.114.96.2:908".into()],
            800,
            probe,
        );
        let progress: ProgressFn = Arc::new(|_, _| {});
        let found = scanner
            .scan(Duration::from_secs(30), true, false, progress)
            .unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].addr, "188.114.96.2:908");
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
    fn ipv6_scan_is_an_explicit_error_not_a_fake_result() {
        let root = scratch("ipv6");
        let scanner = EndpointScanner::new(
            root.join("endpoints.json"),
            root.join("selected.txt"),
            vec!["162.159.192.1:2408".into()],
            800,
            Arc::new(|_, _| Ok(1)),
        );
        let progress: ProgressFn = Arc::new(|_, _| {});
        let err = scanner
            .scan(Duration::from_secs(1), false, false, progress)
            .unwrap_err();
        assert!(err.contains("IPv6"), "{err}");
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
}
