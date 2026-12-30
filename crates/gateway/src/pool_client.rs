//! Client for the wrouter v1/v2 pool control API.
//!
//! The gateway leases one lane per gated upstream attempt. A day-scale or
//! session refusal releases that lease, asks the pool to redraw/rotate the
//! burned lane, and retries the same request body on a different egress.
//! Snapshot reads feed the panel; when no pool is configured the caller keeps
//! its direct/mock path.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

use bytes::Bytes;
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::Deserialize;
use serde_json::json;

use crate::ui_api::{LaneView, PoolView};

type HttpClient = Client<HttpConnector, Full<Bytes>>;

/// What a pool redraw bound: the lane may come back `down` and on the same
/// `/64`, in which case it is not a fresh window yet.
#[derive(Clone, Debug, Default)]
pub struct RedrawOutcome {
    pub lane_id: String,
    /// HTTP CONNECT front of the lane the redraw actually bound. A redraw of
    /// a busy lane returns the replacement's proxy, not the old one.
    pub proxy_url: String,
    pub state: String,
    pub public_ip: String,
    /// The pool confirmed a new identity. A 2xx alone is not enough: the Go
    /// stand answers `{"rotated":0}`, and the Rust pool answers
    /// `{"redrawn":false}` / `{"state":"down"}` for a redraw that did not
    /// bind. Treating those as success probed the old proxy forever.
    pub rotated: bool,
}

#[derive(Clone, Debug)]
pub struct PoolLane {
    pub id: String,
    pub lease_id: String,
    pub proxy_url: String,
    pub public_ip: String,
    /// Respawn/redraw count of the lane. Changes when the pool moves the
    /// lane to a new egress behind the same proxy port, so session pins
    /// keyed by egress must include it (Go `rotations`).
    pub rotation: u64,
    /// IPv6 /64 group when the pool reports one for the lease.
    pub group64: Option<String>,
    pub country: String,
    pub anycast: bool,
    /// Bound WARP identity when the pool reports it.
    pub account: Option<String>,
    /// Releases the pool lease when the last clone of this lane is dropped.
    /// Without it, a cancelled request future drops the lane silently while
    /// its heartbeat keeps the lease (and pool slot/drain state) alive for up
    /// to 35 minutes.
    #[allow(dead_code)]
    pub(crate) lease_ref: Option<Arc<LeaseRef>>,
}

/// Owns one acquired pool lease. Clones of `PoolLane` share the same `Arc`;
/// the release runs once when the last owner disappears. Explicit
/// `PoolClient::release` clears the active-lease entry first, so the later
/// drop is a no-op.
pub(crate) struct LeaseRef {
    pool: Arc<PoolClient>,
    lease_id: String,
    token: u64,
}

impl std::fmt::Debug for LeaseRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseRef")
            .field("lease_id", &self.lease_id)
            .finish()
    }
}

impl Drop for LeaseRef {
    fn drop(&mut self) {
        let pool = self.pool.clone();
        let lease_id = self.lease_id.clone();
        pool.release_after_drop(lease_id, self.token);
    }
}

#[derive(Debug, Default)]
pub struct SnapshotOutcome {
    pub view: PoolView,
    pub warning: Option<String>,
}

/// One in-flight lease handed out from `/api/v1/pool`. Kept locally so the
/// selector can spread concurrent turns across distinct /64 groups even when
/// the list-only pool has no lease table of its own.
#[derive(Clone, Debug)]
struct ListingLease {
    group: String,
    lane: String,
    /// A cancelled client can drop a non-stream lease without release; expire
    /// the local accounting so one leaked entry cannot pin a /64 forever.
    expires_at: Instant,
}

pub struct PoolClient {
    base: String,
    token: Option<String>,
    /// A pool that only publishes `/api/v1/pool` (the Go warp-router stand)
    /// has no lease endpoint. In that mode the gateway picks a listed `up`
    /// backend round-robin itself; leases are synthetic and release/mark are
    /// local no-ops.
    listing: AtomicBool,
    listing_cursor: AtomicUsize,
    listing_leases: Mutex<HashMap<String, ListingLease>>,
    listing_seq: AtomicU64,
    /// `v1` (legacy per-request lease) or `v2` (TTL lease table). The live
    /// Go config names it `pool_api`; v2 is additive and leaves every other
    /// control-plane call on v1.
    api: String,
    /// Default deadline for control-plane calls (acquire/mark/release/list).
    /// Redraw/rotate/set-size use `call_with_timeout` with their own budgets.
    timeout: Duration,
    client: HttpClient,
    /// One keep-alive task per v2 lease. A turn can outlive the lease TTL
    /// (measured OMP turns above five minutes); without a heartbeat the pool
    /// would hand the same lane to a second turn while the first still streams.
    heartbeats: Mutex<HashMap<String, (u64, JoinHandle<()>)>>,
    /// Current owner token for each lease id. Wire lease ids are only unique
    /// per pool process (and v1 reuses the lane id), so a token fences an old
    /// `PoolLane` from releasing or aborting a lease reissued after a pool
    /// restart.
    active_leases: Mutex<HashMap<String, u64>>,
    next_lease_token: AtomicU64,
}

impl PoolClient {
    pub fn new(base: impl Into<String>, token: Option<String>) -> Arc<Self> {
        Self::new_with_api(base, token, "v1")
    }

    pub fn new_with_api(
        base: impl Into<String>,
        token: Option<String>,
        api: impl Into<String>,
    ) -> Arc<Self> {
        Self::with_timeout(base, token, Duration::from_secs(45), api)
    }

    pub fn with_timeout(
        base: impl Into<String>,
        token: Option<String>,
        timeout: Duration,
        api: impl Into<String>,
    ) -> Arc<Self> {
        let api = api.into();
        Arc::new(Self {
            base: base.into().trim_end_matches('/').to_string(),
            token: token.filter(|t| !t.trim().is_empty()),
            listing: AtomicBool::new(false),
            listing_cursor: AtomicUsize::new(0),
            listing_leases: Mutex::new(HashMap::new()),
            listing_seq: AtomicU64::new(0),
            api: if api.trim().eq_ignore_ascii_case("v2") {
                "v2".into()
            } else {
                "v1".into()
            },
            timeout,
            client: Client::builder(TokioExecutor::new()).build_http(),
            heartbeats: Mutex::new(HashMap::new()),
            active_leases: Mutex::new(HashMap::new()),
            next_lease_token: AtomicU64::new(1),
        })
    }

    /// Wire version this client was built with (`v1` or `v2`).
    pub fn api(&self) -> &str {
        &self.api
    }

    /// True when the pool only publishes the Go-compatible backend list (no
    /// lease/gate endpoints). The gateway then owns the serving book itself;
    /// a Rust pool with `/api/v2/pool/mark` keeps gate_status server-side and
    /// its acquire already skips refused groups.
    pub fn is_listing(&self) -> bool {
        self.listing.load(Ordering::Relaxed)
    }

    /// Attach the RAII release owner to a freshly acquired lease.
    fn lease_owner(self: &Arc<Self>, lease_id: &str) -> Option<(Arc<LeaseRef>, u64)> {
        if lease_id.trim().is_empty() {
            return None;
        }
        let token = self.next_lease_token.fetch_add(1, Ordering::Relaxed);
        self.active_leases
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(lease_id.to_string(), token);
        Some((
            Arc::new(LeaseRef {
                pool: self.clone(),
                lease_id: lease_id.to_string(),
                token,
            }),
            token,
        ))
    }

    fn abort_heartbeat_if_owned(&self, lease_id: &str, token: Option<u64>) {
        let mut heartbeats = self
            .heartbeats
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(token) = token {
            let owned = heartbeats
                .get(lease_id)
                .is_some_and(|(heartbeat_token, _)| *heartbeat_token == token);
            if !owned {
                return;
            }
        }
        if let Some((_, handle)) = heartbeats.remove(lease_id) {
            handle.abort();
        }
    }

    /// Last-owner release path. The lease is dropped without an explicit
    /// release when a client disconnect cancels the request future between
    /// acquire and the response body guard. Stop the heartbeat immediately,
    /// then post the release asynchronously from the current runtime.
    fn release_after_drop(self: &Arc<Self>, lease_id: String, token: u64) {
        {
            let mut active = self
                .active_leases
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if active.get(&lease_id).copied() != Some(token) {
                return;
            }
            active.remove(&lease_id);
        }
        self.listing_leases
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&lease_id);
        self.abort_heartbeat_if_owned(&lease_id, Some(token));
        if self.listing.load(Ordering::Relaxed) || lease_id.starts_with("listing:") {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let pool = self.clone();
        handle.spawn(async move {
            if let Err(e) = pool.release_remote(&lease_id).await {
                tracing::warn!(error = %e, lease = %lease_id, "dropped lease release failed");
            }
        });
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<Bytes>,
    ) -> Result<(u16, Bytes), String> {
        // Pool redraws run under the manager lock; during a WARP restart an
        // acquire/mark can wait ~15 s. The default budget is 45 s so that wait
        // does not turn into 503 "pool acquire failed: timed out".
        self.call_with_timeout(method, path, body, self.timeout)
            .await
    }

    /// A pool call with an explicit deadline. Redraw/rotate wait for a WARP
    /// handshake (up to 12 s each) and must not be cut off at the 10 s
    /// control-plane budget: a cancelled redraw leaves the lane parked.
    async fn call_with_timeout(
        &self,
        method: &str,
        path: &str,
        body: Option<Bytes>,
        timeout: Duration,
    ) -> Result<(u16, Bytes), String> {
        let url = format!("{}{}", self.base, path);
        let mut builder = http::Request::builder()
            .method(method)
            .uri(&url)
            .header(ACCEPT, "application/json");
        if let Some(token) = &self.token {
            builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        if body.is_some() {
            builder = builder.header(CONTENT_TYPE, "application/json");
        }
        let req = builder
            .body(Full::new(body.unwrap_or_default()))
            .map_err(|e| format!("build {method} {url}: {e}"))?;
        // The deadline covers the whole control-plane exchange, not just the
        // response head: a pool that accepted the request and then stalls its
        // body must not hold a client attempt past its gate deadline.
        tokio::time::timeout(timeout, async {
            let resp = self
                .client
                .request(req)
                .await
                .map_err(|e| format!("{method} {url}: {e}"))?;
            let status = resp.status().as_u16();
            let body = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("read {url}: {e}"))?
                .to_bytes();
            Ok::<_, String>((status, body))
        })
        .await
        .map_err(|_| format!("{method} {url}: timed out"))?
    }

    /// Raw pool status as served by wrouter (v1 `/api/v1/pool`). Used by the
    /// Go-compatible `/admin/pool` endpoint; the panel has its own view.
    pub async fn status_json(&self) -> Result<serde_json::Value, String> {
        let (status, body) = self.call("GET", "/api/v1/pool", None).await?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "pool status HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        serde_json::from_slice(&body).map_err(|e| format!("pool status is not JSON: {e}"))
    }

    /// Current managed lane count. Used to keep serving capacity stable while
    /// a refused lane is still draining a live stream (Go `spawnWideLane`).
    pub async fn pool_size(&self) -> Result<usize, String> {
        let value = self.status_json().await?;
        value
            .get("size")
            .and_then(|size| size.as_u64())
            .map(|size| size as usize)
            .ok_or_else(|| "pool status has no size".to_string())
    }

    /// Resize the managed lane set. The v1 body defaults `enabled` to false,
    /// so a bare size change would disable the pool: always send it true.
    /// Returns the size the pool reports after the call.
    pub async fn set_size(&self, size: usize) -> Result<usize, String> {
        // Recovery spares are temporary: the pool must not persist the
        // transient managed count as the operator's configured size.
        let body =
            Bytes::from(json!({"enabled": true, "size": size, "temporary": true}).to_string());
        let (status, resp) = self
            .call_with_timeout("POST", "/api/v1/pool", Some(body), Duration::from_secs(120))
            .await?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "pool set size HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ));
        }
        Ok(serde_json::from_slice::<serde_json::Value>(&resp)
            .ok()
            .and_then(|value| value.get("size").and_then(|v| v.as_u64()))
            .map(|value| value as usize)
            .unwrap_or(size))
    }

    /// Connect the WARP data plane (wrouter `POST /api/v1/connect`). An empty
    /// server lets the daemon pick the egress, exactly like the Go GUI
    /// `ProxyConnect` (`internal/gui/proxy.go:204-214`).
    pub async fn connect_proxy(&self, server: &str) -> Result<String, String> {
        let body = Bytes::from(json!({"server": server}).to_string());
        let (status, resp) = self
            .call_with_timeout(
                "POST",
                "/api/v1/connect",
                Some(body),
                Duration::from_secs(90),
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "proxy connect HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ));
        }
        Ok(serde_json::from_slice::<serde_json::Value>(&resp)
            .ok()
            .and_then(|value| {
                value
                    .get("status")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "connecting".to_string()))
    }

    /// Disconnect the WARP data plane (wrouter `POST /api/v1/disconnect`).
    pub async fn disconnect_proxy(&self) -> Result<String, String> {
        let body = Bytes::from("{}".to_string());
        let (status, resp) = self
            .call_with_timeout(
                "POST",
                "/api/v1/disconnect",
                Some(body),
                Duration::from_secs(90),
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "proxy disconnect HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ));
        }
        Ok(serde_json::from_slice::<serde_json::Value>(&resp)
            .ok()
            .and_then(|value| {
                value
                    .get("status")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "disconnected".to_string()))
    }

    pub async fn acquire(self: &Arc<Self>) -> Result<PoolLane, String> {
        if self.api == "v2" {
            return self.acquire_v2().await;
        }
        // Same cancellation fence as v2: a caller dropped between the pool
        // minting the lease and this future reading the response must not
        // strand it until its TTL.
        let pool = Arc::clone(self);
        tokio::spawn(async move { pool.acquire_v1_or_listed().await })
            .await
            .map_err(|error| format!("acquire task failed: {error}"))?
    }

    async fn acquire_v1_or_listed(self: &Arc<Self>) -> Result<PoolLane, String> {
        if self.listing.load(Ordering::Relaxed) {
            return self.acquire_listed().await;
        }
        let (status, body) = self.call("POST", "/api/v1/pool/acquire", None).await?;
        if status == 404 || status == 405 {
            self.listing.store(true, Ordering::Relaxed);
            return self.acquire_listed().await;
        }
        if !(200..300).contains(&status) {
            return Err(format!(
                "acquire HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        let lease: V1Lease = serde_json::from_slice(&body)
            .map_err(|e| format!("acquire response is not a lease: {e}"))?;
        if lease.proxy_url.trim().is_empty() || lease.lease_id.trim().is_empty() {
            if !lease.lease_id.trim().is_empty() {
                let _ = self.release(&lease.lease_id).await;
            }
            return Err("acquire response has an empty proxy_url or lease_id".into());
        }
        let (lease_ref, _) = match self.lease_owner(&lease.lease_id) {
            Some((lease_ref, token)) => (Some(lease_ref), token),
            None => (None, 0),
        };
        Ok(PoolLane {
            id: lease.id,
            lease_id: lease.lease_id,
            proxy_url: lease.proxy_url,
            public_ip: lease.public_ip,
            rotation: lease.rotations,
            group64: lease.group64,
            country: lease.country,
            anycast: matches!(lease.anycast.as_str(), "true" | "1"),
            account: lease.account,
            lease_ref,
        })
    }

    /// Lease a lane for a client turn, preferring a lane that recently
    /// answered 200. Go's `pick` gives a recency bonus; the listing mode has
    /// no server-side score, so the router passes its own known-good set.
    pub async fn acquire_preferring(
        self: &Arc<Self>,
        preferred: &HashSet<String>,
        excluded: &HashSet<String>,
    ) -> Result<PoolLane, String> {
        // v2 must be checked before the listing flag: the listing fallback is
        // set by the legacy v1 path, and checking it first would bypass the
        // v2 preferred/excluded lease protocol (and its 409 retry).
        if self.api == "v2" {
            return self
                .acquire_v2_preferred(preferred, excluded, false, true)
                .await;
        }
        if self.listing.load(Ordering::Relaxed) {
            return self.acquire_listed_pick(preferred, excluded).await;
        }
        // The legacy v1 `/api/v1/pool/acquire` wire carries no preferred or
        // excluded fields; the pool picks the lane itself. Only v2 and the
        // listing mode can honor those hints.
        self.acquire().await
    }

    /// Strict preferred lease: never falls back to an unproven cold lane when
    /// every preferred lane is busy/unavailable. Client turns must only use
    /// the proven serving set while it is non-empty; a cold lane that is up
    /// in the pool may already be day-walled by the gate and returns 429.
    pub async fn acquire_preferring_strict(
        self: &Arc<Self>,
        preferred: &HashSet<String>,
        excluded: &HashSet<String>,
    ) -> Result<PoolLane, String> {
        if self.api == "v2" {
            return self
                .acquire_v2_preferred(preferred, excluded, false, false)
                .await;
        }
        if self.listing.load(Ordering::Relaxed) {
            return self.acquire_listed_pick(preferred, excluded).await;
        }
        self.acquire().await
    }

    /// Probe-only lease: like [`acquire_preferring`], but the v2 pool may hand
    /// back a lane withheld by a gate 429 verdict. Only the background
    /// replenisher uses this path; a lane still has to answer a shaped probe
    /// 200 before any client turn can lease it again.
    pub async fn acquire_preferring_for_probe(
        self: &Arc<Self>,
        preferred: &HashSet<String>,
        excluded: &HashSet<String>,
    ) -> Result<PoolLane, String> {
        if self.api == "v2" {
            return self
                .acquire_v2_preferred(preferred, excluded, true, true)
                .await;
        }
        if self.listing.load(Ordering::Relaxed) {
            return self.acquire_listed_pick(preferred, excluded).await;
        }
        self.acquire().await
    }

    /// Lease from a pool that only exposes the Go-compatible backend list.
    /// A round-robin cursor spreads concurrent turns across serving lanes;
    /// without it every acquire would pin the first backend and burn it.
    async fn acquire_listed(self: &Arc<Self>) -> Result<PoolLane, String> {
        self.acquire_listed_pick(&HashSet::new(), &HashSet::new())
            .await
    }

    async fn acquire_listed_pick(
        self: &Arc<Self>,
        preferred: &HashSet<String>,
        excluded: &HashSet<String>,
    ) -> Result<PoolLane, String> {
        let (status, body) = self.call("GET", "/api/v1/pool", None).await?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "pool list HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        #[derive(Deserialize)]
        struct Listing {
            #[serde(default)]
            backends: Vec<ListedBackend>,
        }
        #[derive(Deserialize)]
        struct ListedBackend {
            #[serde(default)]
            id: i64,
            #[serde(default)]
            http_addr: String,
            #[serde(default)]
            socks_addr: String,
            #[serde(default)]
            public_ip: String,
            #[serde(default)]
            rotations: u64,
            #[serde(default)]
            state: String,
        }
        let list: Listing =
            serde_json::from_slice(&body).map_err(|e| format!("pool list is not JSON: {e}"))?;
        let up: Vec<ListedBackend> = list
            .backends
            .into_iter()
            .filter(|backend| backend.state == "up")
            .filter(|backend| {
                !backend.http_addr.trim().is_empty() || !backend.socks_addr.trim().is_empty()
            })
            .filter(|backend| !excluded.contains(&backend.id.to_string()))
            .collect();
        if up.is_empty() {
            return Err("pool list has no up backends".into());
        }
        // Rotate through the preferred set instead of pinning the first
        // HashSet match: a sticky known-good lane would burn the few proven
        // egresses while the rest of the healthy fleet idles.
        let preferred_up: Vec<&ListedBackend> = up
            .iter()
            .filter(|backend| preferred.contains(&backend.id.to_string()))
            .collect();
        let candidates: Vec<&ListedBackend> = if preferred_up.is_empty() {
            up.iter().collect()
        } else {
            preferred_up
        };
        let group_of = |backend: &ListedBackend| -> String {
            crate::router::ipv6_group64(&backend.public_ip)
                .filter(|group| !group.is_empty())
                .unwrap_or_else(|| {
                    let ip = backend.public_ip.trim();
                    if ip.is_empty() {
                        format!("lane:{}", backend.id)
                    } else {
                        ip.to_string()
                    }
                })
        };
        // Spread parallel turns across /64 groups first, then across lanes
        // within a group. Active leases stay counted until the gateway
        // releases them, so two simultaneous requests do not collapse onto
        // one egress while another group sits idle.
        let mut leases = self
            .listing_leases
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut active_groups: HashMap<String, usize> = HashMap::new();
        let mut active_lanes: HashMap<String, usize> = HashMap::new();
        let now = Instant::now();
        leases.retain(|_, lease| lease.expires_at > now);
        for lease in leases.values() {
            *active_groups.entry(lease.group.clone()).or_default() += 1;
            *active_lanes.entry(lease.lane.clone()).or_default() += 1;
        }
        let n = candidates.len();
        let start = self.listing_cursor.fetch_add(1, Ordering::Relaxed) % n;
        let mut chosen_idx = start;
        let mut chosen_score = (usize::MAX, usize::MAX);
        for step in 0..n {
            let idx = (start + step) % n;
            let backend = candidates[idx];
            let id = backend.id.to_string();
            let group = group_of(backend);
            let score = (
                active_groups.get(&group).copied().unwrap_or(0),
                active_lanes.get(&id).copied().unwrap_or(0),
            );
            if score < chosen_score {
                chosen_score = score;
                chosen_idx = idx;
            }
        }
        let backend = candidates[chosen_idx];
        let id = backend.id.to_string();
        let group = group_of(backend);
        let seq = self.listing_seq.fetch_add(1, Ordering::Relaxed);
        let lease_id = format!("listing:{id}:{seq}");
        leases.insert(
            lease_id.clone(),
            ListingLease {
                group,
                lane: id.clone(),
                expires_at: Instant::now() + Duration::from_secs(10 * 60),
            },
        );
        drop(leases);
        let proxy_url = if backend.http_addr.trim().is_empty() {
            format!("socks5://{}", backend.socks_addr)
        } else if backend.http_addr.starts_with("http://")
            || backend.http_addr.starts_with("https://")
        {
            backend.http_addr.clone()
        } else {
            format!("http://{}", backend.http_addr)
        };
        let (lease_ref, _) = match self.lease_owner(&lease_id) {
            Some((lease_ref, token)) => (Some(lease_ref), token),
            None => (None, 0),
        };
        Ok(PoolLane {
            id,
            lease_id,
            proxy_url,
            group64: crate::router::ipv6_group64(&backend.public_ip),
            public_ip: backend.public_ip.clone(),
            rotation: backend.rotations,
            country: String::new(),
            anycast: false,
            account: None,
            lease_ref,
        })
    }

    /// v2 acquire: the pool mints a TTL lease and returns the same fields
    /// under a different envelope. Empty batches and a zero lease id are
    /// errors, never a silent fallback to another egress.
    async fn acquire_v2(self: &Arc<Self>) -> Result<PoolLane, String> {
        self.acquire_v2_preferred(&HashSet::new(), &HashSet::new(), false, true)
            .await
    }

    async fn acquire_v2_preferred(
        self: &Arc<Self>,
        preferred: &HashSet<String>,
        excluded: &HashSet<String>,
        probe: bool,
        allow_any_fallback: bool,
    ) -> Result<PoolLane, String> {
        // A cancelled caller must not strand the lease the pool already
        // minted: the network half runs in its own task, so dropping the
        // outer future still consumes the response. The returned lane (and
        // its RAII release) is then dropped with the task output.
        let pool = Arc::clone(self);
        let preferred = preferred.clone();
        let excluded = excluded.clone();
        tokio::spawn(async move {
            pool.acquire_v2_preferred_inner(&preferred, &excluded, probe, allow_any_fallback)
                .await
        })
        .await
        .map_err(|error| format!("acquire v2 task failed: {error}"))?
    }

    async fn acquire_v2_preferred_inner(
        self: &Arc<Self>,
        preferred: &HashSet<String>,
        excluded: &HashSet<String>,
        probe: bool,
        allow_any_fallback: bool,
    ) -> Result<PoolLane, String> {
        let mut doc = json!({"n": 1, "owner": "arouter"});
        if let Some(obj) = doc.as_object_mut() {
            if probe {
                obj.insert("probe".into(), json!(true));
            }
            if !preferred.is_empty() {
                obj.insert(
                    "preferred".into(),
                    json!(preferred.iter().cloned().collect::<Vec<_>>()),
                );
            }
            if !excluded.is_empty() {
                obj.insert(
                    "excluded".into(),
                    json!(excluded.iter().cloned().collect::<Vec<_>>()),
                );
            }
        }
        let body = Bytes::from(doc.to_string());
        let (status, mut body) = self
            .call("POST", "/api/v2/pool/acquire", Some(body))
            .await?;
        if !(200..300).contains(&status)
            && allow_any_fallback
            && !preferred.is_empty()
            && (status == 409 || status == 400)
        {
            // The v2 pool rejects the whole request with 409 when none of the
            // preferred lanes is currently healthy, even though other lanes
            // are up. Never let a stale known-good id turn the fleet into
            // "no serving lane": retry once without preferences.
            let mut fallback = json!({"n": 1, "owner": "arouter"});
            if let Some(obj) = fallback.as_object_mut() {
                if probe {
                    obj.insert("probe".into(), json!(true));
                }
                if !excluded.is_empty() {
                    obj.insert(
                        "excluded".into(),
                        json!(excluded.iter().cloned().collect::<Vec<_>>()),
                    );
                }
            }
            let fallback_body = Bytes::from(fallback.to_string());
            let (fallback_status, fallback_resp) = self
                .call("POST", "/api/v2/pool/acquire", Some(fallback_body))
                .await?;
            if (200..300).contains(&fallback_status) {
                body = fallback_resp;
            } else {
                return Err(format!(
                    "acquire v2 HTTP {fallback_status}: {}",
                    String::from_utf8_lossy(&fallback_resp)
                ));
            }
        } else if !(200..300).contains(&status) {
            return Err(format!(
                "acquire v2 HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        #[derive(Deserialize)]
        struct Batch {
            #[serde(default)]
            leases: Vec<Lease>,
        }
        #[derive(Deserialize)]
        struct Lease {
            #[serde(default)]
            lease_id: String,
            #[serde(default)]
            backend_id: String,
            #[serde(default)]
            proxy_url: String,
            #[serde(default)]
            public_ip: String,
            #[serde(default)]
            rotations: u64,
            #[serde(default)]
            country: String,
            #[serde(default)]
            anycast: bool,
            #[serde(default)]
            account: Option<String>,
        }
        let batch: Batch = serde_json::from_slice(&body)
            .map_err(|e| format!("acquire v2 response is not a lease batch: {e}"))?;
        let lease = batch
            .leases
            .into_iter()
            .next()
            .ok_or_else(|| "acquire v2 returned no leases".to_string())?;
        if lease.proxy_url.trim().is_empty() || lease.lease_id.trim().is_empty() {
            if !lease.lease_id.trim().is_empty() {
                let _ = self.release(&lease.lease_id).await;
            }
            return Err("acquire v2 response has an empty proxy_url or lease_id".into());
        }
        let id = if lease.backend_id.trim().is_empty() {
            lease.lease_id.clone()
        } else {
            lease.backend_id
        };
        let (lease_ref, token) = match self.lease_owner(&lease.lease_id) {
            Some((lease_ref, token)) => (Some(lease_ref), token),
            None => (None, 0),
        };
        self.start_heartbeat(&lease.lease_id, token);
        Ok(PoolLane {
            id,
            lease_id: lease.lease_id,
            proxy_url: lease.proxy_url,
            group64: crate::router::ipv6_group64(&lease.public_ip),
            public_ip: lease.public_ip,
            rotation: lease.rotations,
            country: lease.country,
            anycast: lease.anycast,
            account: lease.account,
            lease_ref,
        })
    }

    /// Release a lease only if this `PoolLane` still owns the current wire id.
    /// A pool restart can reissue the same id; a stale owner must not delete
    /// the new owner's lease row or abort its heartbeat.
    pub async fn release_owned(&self, lane: &PoolLane) -> Result<(), String> {
        let token = lane.lease_ref.as_ref().map(|owner| owner.token);
        self.release_fenced(&lane.lease_id, token).await
    }

    pub async fn release(&self, lease_id: &str) -> Result<(), String> {
        self.release_fenced(lease_id, None).await
    }

    async fn release_fenced(&self, lease_id: &str, owner: Option<u64>) -> Result<(), String> {
        if let Some(token) = owner {
            let current = self
                .active_leases
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(lease_id)
                .copied();
            if current != Some(token) {
                return Ok(());
            }
        }
        let removed = self
            .listing_leases
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(lease_id)
            .is_some();
        if removed {
            self.active_leases
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(lease_id);
            return Ok(());
        }
        if self.listing.load(Ordering::Relaxed) || lease_id.starts_with("listing:") {
            self.active_leases
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(lease_id);
            return Ok(());
        }
        self.abort_heartbeat_if_owned(lease_id, owner);
        let result = self.release_remote(lease_id).await;
        if result.is_ok() {
            let mut active = self
                .active_leases
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let current = active.get(lease_id).copied();
            if owner.is_none() || current == owner {
                active.remove(lease_id);
            }
        }
        result
    }

    async fn release_remote(&self, lease_id: &str) -> Result<(), String> {
        if self.api == "v2" {
            let body = Bytes::from(json!({"lease_ids": [lease_id]}).to_string());
            let (status, resp) = self
                .call("POST", "/api/v2/pool/release", Some(body))
                .await?;
            if (200..300).contains(&status) {
                Ok(())
            } else {
                Err(format!(
                    "release v2 HTTP {status}: {}",
                    String::from_utf8_lossy(&resp)
                ))
            }
        } else {
            let body = Bytes::from(json!({"lease_id": lease_id}).to_string());
            let (status, resp) = self
                .call("POST", "/api/v1/pool/release", Some(body))
                .await?;
            if (200..300).contains(&status) {
                Ok(())
            } else {
                Err(format!(
                    "release HTTP {status}: {}",
                    String::from_utf8_lossy(&resp)
                ))
            }
        }
    }

    /// Keep a v2 lease alive while the turn is in flight. The pool's default
    /// TTL is 300 s; a heartbeat every minute renews it without holding any
    /// lock across an await. A long stream can outlive transient pool errors,
    /// so failed renewals retry with bounded backoff until `release` aborts
    /// this task instead of giving up after three misses and losing the lane.
    fn start_heartbeat(&self, lease_id: &str, owner_token: u64) {
        if self.api != "v2" || lease_id.is_empty() {
            return;
        }
        let base = self.base.clone();
        let token = self.token.clone();
        let client = self.client.clone();
        let timeout = self.timeout;
        let lease = lease_id.to_string();
        let handle = tokio::spawn(async move {
            let mut failures = 0u32;
            // Fresh leases get the full TTL; the first renewal is one interval
            // after acquire.
            let mut delay = Duration::from_secs(60);
            let started = Instant::now();
            loop {
                tokio::time::sleep(delay).await;
                // A request can outlive its release (leaked stream/early
                // return). Stop renewing past the stream cap so a forgotten
                // lease expires instead of keeping a drained lane alive.
                if started.elapsed() >= Duration::from_secs(35 * 60) {
                    tracing::debug!(
                        lease = %lease,
                        "lease heartbeat lifetime cap reached; renewals stopped"
                    );
                    break;
                }
                let body =
                    Bytes::from(json!({"lease_ids": [lease.clone()], "ttl_s": 300}).to_string());
                let mut builder = http::Request::builder()
                    .method("POST")
                    .uri(format!("{base}/api/v2/pool/heartbeat"))
                    .header(CONTENT_TYPE, "application/json");
                if let Some(token) = token.as_ref() {
                    builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
                }
                let request = match builder.body(Full::new(body)) {
                    Ok(request) => request,
                    Err(error) => {
                        tracing::warn!(
                            lease = %lease,
                            error = %error,
                            "lease heartbeat request build failed; renewals stopped"
                        );
                        break;
                    }
                };
                let outcome = match tokio::time::timeout(timeout, client.request(request)).await {
                    Ok(Ok(response)) if response.status().is_success() => Ok(()),
                    Ok(Ok(response)) => Err(format!("HTTP {}", response.status())),
                    Ok(Err(error)) => Err(error.to_string()),
                    Err(_) => Err(format!("timed out after {}s", timeout.as_secs())),
                };
                match outcome {
                    Ok(()) => {
                        if failures > 0 {
                            tracing::info!(
                                lease = %lease,
                                failures,
                                "lease heartbeat recovered"
                            );
                        }
                        failures = 0;
                        delay = Duration::from_secs(60);
                    }
                    Err(error) => {
                        failures = failures.saturating_add(1);
                        if failures >= 3 {
                            tracing::warn!(
                                lease = %lease,
                                failures,
                                error = %error,
                                "lease heartbeat still failing; retrying until release"
                            );
                        } else {
                            tracing::debug!(
                                lease = %lease,
                                failures,
                                error = %error,
                                "lease heartbeat failed"
                            );
                        }
                        // Bounded backoff (5s, 10s, 20s, 40s, then 60s) so a
                        // transient pool restart does not lose a live lease.
                        let step = failures.saturating_sub(1).min(4);
                        delay = Duration::from_secs((5u64 << step).min(60));
                    }
                }
            }
        });
        let mut heartbeats = self
            .heartbeats
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((_, old)) = heartbeats.insert(lease_id.to_string(), (owner_token, handle)) {
            old.abort();
        }
    }

    pub async fn rotate(&self) -> Result<(), String> {
        let (path, body) = if self.api == "v2" {
            ("/api/v2/pool/rotate", Some(Bytes::from_static(b"{}")))
        } else {
            ("/api/v1/pool/rotate", None)
        };
        let (status, body) = self.call("POST", path, body).await?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!(
                "rotate HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ))
        }
    }

    pub async fn redraw(&self, id: Option<&str>) -> Result<(), String> {
        self.redraw_outcome(id).await.map(|_| ())
    }

    /// Redraw one lane and report what the pool actually bound. A redraw
    /// that leaves the lane `down` or on the same `/64` is not a fresh
    /// window; the caller probes the gate and rotates again instead of
    /// releasing the lane into the serving set.
    pub async fn redraw_outcome(&self, id: Option<&str>) -> Result<RedrawOutcome, String> {
        // The Go pool stand redraws by listener port and returns only
        // `{rotated, port}`; the Rust pool takes a lane id. Speak whichever
        // shape the live control plane understands instead of turning every
        // repair into a 404.
        if self.listing.load(Ordering::Relaxed) {
            let port = id.and_then(|id| id.parse::<i64>().ok()).unwrap_or(0);
            let body = Bytes::from(json!({"port": port}).to_string());
            let (status, resp) = self
                .call_with_timeout(
                    "POST",
                    "/api/v1/pool/redraw",
                    Some(body),
                    Duration::from_secs(90),
                )
                .await?;
            if !(200..300).contains(&status) {
                return Err(format!(
                    "redraw HTTP {status}: {}",
                    String::from_utf8_lossy(&resp)
                ));
            }
            let reply: serde_json::Value =
                serde_json::from_slice(&resp).unwrap_or(serde_json::Value::Null);
            let state = reply
                .get("state")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .to_string();
            let rotated = reply
                .get("rotated")
                .and_then(|value| {
                    value
                        .as_i64()
                        .map(|number| number != 0)
                        .or_else(|| value.as_bool())
                })
                .or_else(|| reply.get("redrawn").and_then(|value| value.as_bool()))
                .unwrap_or_else(|| state.is_empty() || state.eq_ignore_ascii_case("up"))
                && !reply
                    .get("rolled_back")
                    .and_then(|value| value.as_bool())
                    .unwrap_or(false);
            let http_addr = reply
                .get("http_addr")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            let proxy_url = if http_addr.trim().is_empty() {
                String::new()
            } else if http_addr.starts_with("http://") || http_addr.starts_with("https://") {
                http_addr.to_string()
            } else {
                format!("http://{http_addr}")
            };
            let lane_id = reply
                .get("id")
                .and_then(|value| value.as_str())
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .or_else(|| {
                    reply
                        .get("port")
                        .and_then(|value| value.as_u64())
                        .map(|port| port.to_string())
                })
                .unwrap_or_else(|| id.unwrap_or_default().to_string());
            return Ok(RedrawOutcome {
                lane_id,
                proxy_url,
                state,
                public_ip: reply
                    .get("public_ip")
                    .and_then(|value| value.as_str())
                    .unwrap_or("")
                    .to_string(),
                rotated,
            });
        }
        let body = Bytes::from(match id {
            Some(id) => json!({"id": id}).to_string(),
            None => "{}".to_string(),
        });
        let (status, resp) = self
            .call_with_timeout(
                "POST",
                "/api/v1/pool/redraw",
                Some(body),
                Duration::from_secs(90),
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "redraw HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ));
        }
        #[derive(Deserialize, Default)]
        struct RedrawReply {
            #[serde(default)]
            id: String,
            #[serde(default)]
            http_addr: String,
            #[serde(default)]
            state: String,
            #[serde(default)]
            public_ip: String,
            #[serde(default)]
            rolled_back: bool,
        }
        let reply: RedrawReply = serde_json::from_slice(&resp).unwrap_or_default();
        let proxy_url = if reply.http_addr.trim().is_empty() {
            String::new()
        } else if reply.http_addr.starts_with("http://") || reply.http_addr.starts_with("https://")
        {
            reply.http_addr.clone()
        } else {
            format!("http://{}", reply.http_addr)
        };
        let rotated = !reply.rolled_back
            && (reply.state.eq_ignore_ascii_case("up") || reply.state.trim().is_empty());
        Ok(RedrawOutcome {
            lane_id: reply.id,
            proxy_url,
            state: reply.state,
            public_ip: reply.public_ip,
            rotated,
        })
    }

    /// Remove a lane from the serving set after a gate 429. The pool keeps
    /// the worker alive; only [`mark_gate_ok`] can admit it again.
    pub async fn mark_gate_refused(&self, lane_id: &str) -> Result<(), String> {
        if self.listing.load(Ordering::Relaxed) {
            return Ok(());
        }
        let body = Bytes::from(json!({"lane_id": lane_id, "mark": "gate_429"}).to_string());
        let (status, resp) = self.call("POST", "/api/v2/pool/mark", Some(body)).await?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!(
                "mark gate_429 HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ))
        }
    }

    /// Admit a lane only after its shaped gate probe answered 200.
    pub async fn mark_gate_ok(&self, lane_id: &str, public_ip: &str) -> Result<(), String> {
        if self.listing.load(Ordering::Relaxed) {
            return Ok(());
        }
        let body = Bytes::from(
            json!({"lane_id": lane_id, "mark": "gate_ok", "public_ip": public_ip}).to_string(),
        );
        let (status, resp) = self.call("POST", "/api/v2/pool/mark", Some(body)).await?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!(
                "mark gate_ok HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ))
        }
    }

    /// Mark a lane recovered after its gate probe answered 200. `public_ip`
    /// is what the redraw bound; an empty value keeps the lane's cached
    /// address (the pool only rejects a lane with no address at all).
    pub async fn mark_ok(&self, lane_id: &str, public_ip: &str) -> Result<(), String> {
        if self.listing.load(Ordering::Relaxed) {
            return Ok(());
        }
        let body = Bytes::from(
            json!({"lane_id": lane_id, "mark": "ok", "public_ip": public_ip}).to_string(),
        );
        let (status, resp) = self.call("POST", "/api/v2/pool/mark", Some(body)).await?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!(
                "mark ok HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ))
        }
    }

    /// Record a lane refusal so the pool stops handing it out before the
    /// redraw lands. Best effort: the upstream verdict is already known.
    pub async fn mark_429(&self, lane_id: &str, retry_after_s: u64) -> Result<(), String> {
        if self.listing.load(Ordering::Relaxed) {
            return Ok(());
        }
        let body = Bytes::from(
            json!({"lane_id": lane_id, "mark": "429", "retry_after_s": retry_after_s}).to_string(),
        );
        let (status, resp) = self.call("POST", "/api/v2/pool/mark", Some(body)).await?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!(
                "mark 429 HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ))
        }
    }

    /// Record a transport/probe failure (no gate response) on a lane.
    pub async fn mark_failure(&self, lane_id: &str, message: &str) -> Result<(), String> {
        if self.listing.load(Ordering::Relaxed) {
            return Ok(());
        }
        let body = Bytes::from(
            json!({"lane_id": lane_id, "mark": "error", "message": message}).to_string(),
        );
        let (status, resp) = self.call("POST", "/api/v2/pool/mark", Some(body)).await?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!(
                "mark failure HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ))
        }
    }

    /// Redraw the burned lane, then rotate the pool if the redraw could not
    /// target it. Both are best effort: a failed maintenance call must not
    /// mask the upstream verdict.
    pub async fn repair_lane(&self, id: &str) -> Vec<String> {
        // Redraw exactly the refused lane. `rotate` respawns the whole pool:
        // one burned /64 would then destroy seven healthy lanes and hand the
        // next request a cold fleet. The pool's redraw path calls stop/start
        // on that lane, so the WARP driver picks a fresh account /64.
        let mut errors = Vec::new();
        if let Err(e) = self.redraw(Some(id)).await {
            errors.push(e);
        }
        errors
    }

    pub async fn snapshot(&self) -> Result<SnapshotOutcome, String> {
        if self.listing.load(Ordering::Relaxed) {
            return self.listed_snapshot().await;
        }
        let (status, body) = self.call("GET", "/api/v2/pool/snapshot", None).await?;
        if matches!(status, 404 | 405) {
            // Go/v1 pools only publish the list + stats endpoints; build the
            // equivalent view instead of reporting the standard v2 snapshot
            // path as a pool outage.
            return self.v1_snapshot().await;
        }
        if !(200..300).contains(&status) {
            return Err(format!(
                "snapshot HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        let snap: V2Snapshot = serde_json::from_slice(&body)
            .map_err(|e| format!("snapshot response is not a pool snapshot: {e}"))?;
        let mut warning = None;
        let stats = match self.call("GET", "/api/v1/pool/stats", None).await {
            Ok((status, body)) if (200..300).contains(&status) => {
                serde_json::from_slice::<V1Stats>(&body).ok()
            }
            Ok((status, _)) => {
                warning = Some(format!("pool stats HTTP {status}"));
                None
            }
            Err(e) => {
                warning = Some(e);
                None
            }
        };
        let backends = stats.as_ref().map(|s| s.backends.as_slice()).unwrap_or(&[]);
        let lanes = snap
            .lanes
            .into_iter()
            .map(|lane| {
                let requests = backends
                    .iter()
                    .find(|b| b.id == lane.id)
                    .map(|b| b.requests)
                    .unwrap_or(0);
                LaneView {
                    id: lane.id.clone(),
                    proxy: lane.proxy,
                    public_ip: lane.public_ip.unwrap_or_default(),
                    group64: lane.group64.unwrap_or_default(),
                    state: lane.state,
                    score: lane.score,
                    last_ok_ms: lane.last_ok_ms,
                    last_error: lane.last_error.unwrap_or_default(),
                    requests,
                    gate_status: lane.gate_status,
                }
            })
            .collect();
        Ok(SnapshotOutcome {
            view: PoolView {
                up: snap.up,
                total: snap.size,
                unique_groups: snap.unique_groups,
                acquire_ok: stats.as_ref().map(|s| s.acquire_ok).unwrap_or(0),
                acquire_fail: stats.as_ref().map(|s| s.acquire_fail).unwrap_or(0),
                rotate_total: stats.as_ref().map(|s| s.rotate_total).unwrap_or(0),
                lanes,
            },
            warning,
        })
    }

    async fn fetch_v1_listing(&self) -> Result<V1Listing, String> {
        let (status, body) = self.call("GET", "/api/v1/pool", None).await?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "pool list HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        serde_json::from_slice(&body).map_err(|e| format!("pool list is not JSON: {e}"))
    }

    /// Stats are best effort: a Go/v1 pool may not expose them, and a missing
    /// stats endpoint must not fail the panel snapshot.
    async fn fetch_v1_stats(&self) -> (Option<V1Stats>, Option<String>) {
        match self.call("GET", "/api/v1/pool/stats", None).await {
            Ok((status, body)) if (200..300).contains(&status) => {
                match serde_json::from_slice::<V1Stats>(&body) {
                    Ok(stats) => (Some(stats), None),
                    Err(e) => (None, Some(format!("pool stats is not JSON: {e}"))),
                }
            }
            Ok((404 | 405, _)) => (None, None),
            Ok((status, _)) => (None, Some(format!("pool stats HTTP {status}"))),
            Err(e) => (None, Some(e)),
        }
    }

    /// Snapshot for the Go-compatible listing: the list is the only truth,
    /// so the lane set is what the pool published in this poll.
    async fn listed_snapshot(&self) -> Result<SnapshotOutcome, String> {
        let list = self.fetch_v1_listing().await?;
        Ok(SnapshotOutcome {
            view: v1_listing_view(list, None),
            warning: None,
        })
    }

    /// Best-effort snapshot for a pool that only speaks the v1 list endpoint
    /// (the v2 snapshot route answered 404/405). Lane state comes from the
    /// list; counters and per-lane request counts are attached from stats.
    async fn v1_snapshot(&self) -> Result<SnapshotOutcome, String> {
        let list = self.fetch_v1_listing().await?;
        let (stats, warning) = self.fetch_v1_stats().await;
        Ok(SnapshotOutcome {
            view: v1_listing_view(list, stats.as_ref()),
            warning,
        })
    }

    /// Honest view of a static pool: configured lanes, no liveness probe.
    pub fn static_view(entries: &[String]) -> SnapshotOutcome {
        let seeds = rr_pool::parse_static_entries(entries);
        let lanes: Vec<LaneView> = seeds
            .into_iter()
            .map(|seed| LaneView {
                id: seed.id,
                proxy: if seed.http.is_empty() {
                    seed.socks
                } else if seed.http.starts_with("http://") || seed.http.starts_with("https://") {
                    seed.http
                } else {
                    format!("http://{}", seed.http)
                },
                public_ip: seed.public_ip.unwrap_or_default(),
                group64: String::new(),
                state: rr_common::LaneState::Starting,
                score: 1.0,
                last_ok_ms: None,
                last_error: String::new(),
                requests: 0,
                gate_status: 0,
            })
            .collect();
        let total = lanes.len();
        SnapshotOutcome {
            view: PoolView {
                up: 0,
                total,
                unique_groups: 0,
                acquire_ok: 0,
                acquire_fail: 0,
                rotate_total: 0,
                lanes,
            },
            warning: Some(format!(
                "static pool: {total} configured lane(s), liveness is not probed"
            )),
        }
    }
}

#[derive(Deserialize)]
struct V1Lease {
    #[serde(default)]
    id: String,
    lease_id: String,
    proxy_url: String,
    #[serde(default)]
    public_ip: String,
    #[serde(default)]
    rotations: u64,
    #[serde(default)]
    group64: Option<String>,
    #[serde(default)]
    country: String,
    #[serde(default)]
    anycast: String,
    #[serde(default)]
    account: Option<String>,
}

#[derive(Deserialize)]
struct V1Listing {
    #[serde(default)]
    backends: Vec<V1ListedBackend>,
}

#[derive(Deserialize)]
struct V1ListedBackend {
    #[serde(default)]
    id: i64,
    #[serde(default)]
    http_addr: String,
    #[serde(default)]
    socks_addr: String,
    #[serde(default)]
    public_ip: String,
    #[serde(default)]
    state: String,
}

/// Build the panel view from the v1 backend list, attaching stats counters
/// when the pool exposes them (requests are matched by backend id).
fn v1_listing_view(list: V1Listing, stats: Option<&V1Stats>) -> PoolView {
    let stats_backends = stats.map(|s| s.backends.as_slice()).unwrap_or(&[]);
    let mut up = 0usize;
    let mut groups = HashSet::new();
    let lanes: Vec<LaneView> = list
        .backends
        .into_iter()
        .map(|backend| {
            let state = match backend.state.as_str() {
                "up" => rr_common::LaneState::Up,
                "failed" | "down" | "dead" => rr_common::LaneState::Dead,
                _ => rr_common::LaneState::Starting,
            };
            if state == rr_common::LaneState::Up {
                up += 1;
            }
            let group64 = crate::router::ipv6_group64(&backend.public_ip).unwrap_or_default();
            if !group64.is_empty() {
                groups.insert(group64.clone());
            }
            let id = backend.id.to_string();
            let requests = stats_backends
                .iter()
                .find(|b| b.id == id)
                .map(|b| b.requests)
                .unwrap_or(0);
            LaneView {
                id,
                proxy: if !backend.http_addr.trim().is_empty() {
                    if backend.http_addr.starts_with("http://")
                        || backend.http_addr.starts_with("https://")
                    {
                        backend.http_addr.clone()
                    } else {
                        format!("http://{}", backend.http_addr)
                    }
                } else {
                    format!("socks5://{}", backend.socks_addr)
                },
                public_ip: backend.public_ip,
                group64,
                state,
                score: 1.0,
                last_ok_ms: None,
                last_error: String::new(),
                requests,
                gate_status: 0,
            }
        })
        .collect();
    let total = lanes.len();
    PoolView {
        up,
        total,
        unique_groups: groups.len(),
        acquire_ok: stats.map(|s| s.acquire_ok).unwrap_or(0),
        acquire_fail: stats.map(|s| s.acquire_fail).unwrap_or(0),
        rotate_total: stats.map(|s| s.rotate_total).unwrap_or(0),
        lanes,
    }
}

#[derive(Deserialize)]
struct V2Snapshot {
    up: usize,
    #[serde(alias = "total")]
    size: usize,
    unique_groups: usize,
    #[serde(default)]
    lanes: Vec<rr_common::Lane>,
}

#[derive(Deserialize, Default)]
struct V1Stats {
    #[serde(default)]
    acquire_ok: u64,
    #[serde(default)]
    acquire_fail: u64,
    #[serde(default)]
    rotate_total: u64,
    #[serde(default)]
    backends: Vec<V1Backend>,
}

#[derive(Deserialize, Default)]
struct V1Backend {
    #[serde(default)]
    id: String,
    #[serde(default)]
    requests: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_view_is_honest_about_liveness() {
        let out = PoolClient::static_view(&["a|127.0.0.1:28001|127.0.0.1:28002".into()]);
        assert_eq!(out.view.total, 1);
        assert_eq!(out.view.up, 0, "no probe => no claimed live lane");
        assert_eq!(out.view.lanes.len(), 1);
        assert!(out.warning.unwrap().contains("not probed"));
    }

    #[tokio::test]
    async fn listed_acquire_prefers_recent_200_and_honors_exclusions() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let body = r#"{"backends":[
            {"id":1,"http_addr":"127.0.0.1:28001","public_ip":"2a09:bac5::1","state":"up"},
            {"id":2,"http_addr":"127.0.0.1:28002","public_ip":"2a09:bac5:1::2","state":"up"}
        ]}"#;
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 2048];
                let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = tokio::io::AsyncWriteExt::write_all(&mut socket, resp.as_bytes()).await;
            }
        });
        let pool = PoolClient::with_timeout(base, None, Duration::from_secs(2), "v1");
        pool.listing.store(true, Ordering::Relaxed);
        let preferred = HashSet::from(["2".to_string()]);
        let lane = pool
            .acquire_preferring(&preferred, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(lane.id, "2");
        let excluded = HashSet::from(["2".to_string()]);
        let lane = pool
            .acquire_preferring(&preferred, &excluded)
            .await
            .unwrap();
        assert_eq!(lane.id, "1");
    }

    #[tokio::test]
    async fn listed_acquire_spreads_parallel_turns_across_groups_and_reuses_after_release() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let body = r#"{"backends":[
            {"id":1,"http_addr":"127.0.0.1:28101","public_ip":"2a09:bac5:1::1","state":"up"},
            {"id":2,"http_addr":"127.0.0.1:28102","public_ip":"2a09:bac5:1::2","state":"up"},
            {"id":3,"http_addr":"127.0.0.1:28103","public_ip":"2a09:bac5:2::1","state":"up"},
            {"id":4,"http_addr":"127.0.0.1:28104","public_ip":"2a09:bac5:3::1","state":"up"}
        ]}"#;
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 4096];
                let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = tokio::io::AsyncWriteExt::write_all(&mut socket, resp.as_bytes()).await;
            }
        });
        let pool = PoolClient::with_timeout(base, None, Duration::from_secs(2), "v1");
        pool.listing.store(true, Ordering::Relaxed);
        let preferred: HashSet<String> = ["1", "2", "3", "4"]
            .into_iter()
            .map(str::to_string)
            .collect();

        let a = pool
            .acquire_preferring(&preferred, &HashSet::new())
            .await
            .unwrap();
        let b = pool
            .acquire_preferring(&preferred, &HashSet::new())
            .await
            .unwrap();
        let c = pool
            .acquire_preferring(&preferred, &HashSet::new())
            .await
            .unwrap();
        for (left, right) in [(&a, &b), (&a, &c), (&b, &c)] {
            assert_ne!(
                left.group64, right.group64,
                "parallel leases must spread over distinct /64 groups: {:?} vs {:?}",
                left, right
            );
            assert_ne!(left.lease_id, right.lease_id, "each lease must be unique");
        }

        let a_group = a.group64.clone();
        drop(a);
        let d = pool
            .acquire_preferring(&preferred, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(d.group64, a_group, "released group must be reusable first");
    }

    #[derive(Default)]
    struct HeartbeatProbe {
        seq: AtomicUsize,
        releases: Mutex<Vec<serde_json::Value>>,
    }

    async fn heartbeat_acquire(
        axum::extract::State(state): axum::extract::State<Arc<HeartbeatProbe>>,
    ) -> axum::Json<serde_json::Value> {
        let seq = state.seq.fetch_add(1, Ordering::SeqCst) + 1;
        axum::Json(json!({
            "epoch": 1,
            "leases": [{
                "lease_id": "lz_hb",
                "backend_id": format!("b{seq}"),
                "proxy_url": "http://127.0.0.1:9999"
            }]
        }))
    }

    async fn heartbeat_release(
        axum::extract::State(state): axum::extract::State<Arc<HeartbeatProbe>>,
        body: bytes::Bytes,
    ) -> impl axum::response::IntoResponse {
        let doc: serde_json::Value =
            serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
        state.releases.lock().unwrap().push(doc);
        axum::Json(json!({"epoch": 1, "released": ["lz_hb"], "unknown": []}))
    }

    #[tokio::test]
    async fn heartbeat_is_fenced_by_owner_and_aborted_on_drop() {
        let state = Arc::new(HeartbeatProbe::default());
        let app = axum::Router::new()
            .route(
                "/api/v2/pool/acquire",
                axum::routing::post(heartbeat_acquire),
            )
            .route(
                "/api/v2/pool/release",
                axum::routing::post(heartbeat_release),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let pool = PoolClient::new_with_api(format!("http://{addr}"), None, "v2");

        let first = pool.acquire().await.unwrap();
        let first_abort = pool
            .heartbeats
            .lock()
            .unwrap()
            .get(&first.lease_id)
            .unwrap()
            .1
            .abort_handle();
        let second = pool.acquire().await.unwrap();
        for _ in 0..100 {
            if first_abort.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            first_abort.is_finished(),
            "replacing a reissued lease id must abort the old heartbeat"
        );

        drop(first);
        tokio::time::sleep(Duration::from_millis(20)).await;
        {
            let heartbeats = pool.heartbeats.lock().unwrap();
            assert_eq!(
                heartbeats.len(),
                1,
                "a stale owner must not stop the new heartbeat"
            );
            assert!(
                heartbeats
                    .get(&second.lease_id)
                    .is_some_and(|(_, handle)| !handle.is_finished()),
                "current owner's heartbeat must stay alive"
            );
        }
        assert!(
            state.releases.lock().unwrap().is_empty(),
            "a stale owner's drop must not release the reissued lease"
        );

        drop(second);
        for _ in 0..100 {
            if !state.releases.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(state.releases.lock().unwrap().len(), 1);
        assert_eq!(
            pool.heartbeats.lock().unwrap().len(),
            0,
            "dropping the last owner must abort its heartbeat"
        );
    }

    #[tokio::test]
    async fn snapshot_falls_back_to_v1_list_and_stats() {
        let app = axum::Router::new()
            .route(
                "/api/v1/pool",
                axum::routing::get(|| async {
                    axum::Json(json!({
                        "enabled": true,
                        "state": "running",
                        "size": 2,
                        "backends": [
                            {"id": 1, "http_addr": "127.0.0.1:28101", "public_ip": "2a09:bac5:1::1", "state": "up"},
                            {"id": 2, "socks_addr": "127.0.0.1:28102", "public_ip": "2a09:bac5:2::2", "state": "down"}
                        ]
                    }))
                }),
            )
            .route(
                "/api/v1/pool/stats",
                axum::routing::get(|| async {
                    axum::Json(json!({
                        "acquire_ok": 7,
                        "acquire_fail": 2,
                        "rotate_total": 3,
                        "backends": [
                            {"id": "1", "requests": 11},
                            {"id": "2", "requests": 4}
                        ]
                    }))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let pool =
            PoolClient::with_timeout(format!("http://{addr}"), None, Duration::from_secs(2), "v1");
        // No /api/v2/pool/snapshot route => 404 => v1 fallback.
        let out = pool.snapshot().await.unwrap();
        assert_eq!(out.view.total, 2);
        assert_eq!(out.view.up, 1);
        assert_eq!(out.view.unique_groups, 2);
        assert_eq!(out.view.acquire_ok, 7);
        assert_eq!(out.view.acquire_fail, 2);
        assert_eq!(out.view.rotate_total, 3);
        assert_eq!(out.view.lanes[0].proxy, "http://127.0.0.1:28101");
        assert_eq!(out.view.lanes[0].requests, 11);
        assert_eq!(out.view.lanes[1].proxy, "socks5://127.0.0.1:28102");
        assert_eq!(out.view.lanes[1].requests, 4);
        assert!(out.warning.is_none());
    }

    #[derive(Default)]
    struct AcquireCalls(Mutex<Vec<serde_json::Value>>);

    async fn v2_acquire_409_for_preferred(
        axum::extract::State(calls): axum::extract::State<Arc<AcquireCalls>>,
        body: bytes::Bytes,
    ) -> axum::response::Response {
        use axum::response::IntoResponse;
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let has_preferred = doc
            .get("preferred")
            .and_then(|v| v.as_array())
            .is_some_and(|a| !a.is_empty());
        calls.0.lock().unwrap().push(doc);
        if has_preferred {
            (
                axum::http::StatusCode::CONFLICT,
                axum::Json(json!({"error": "no preferred lane available"})),
            )
                .into_response()
        } else {
            axum::Json(json!({
                "epoch": 1,
                "leases": [{
                    "lease_id": "lz_fallback",
                    "backend_id": "b7",
                    "proxy_url": "http://127.0.0.1:9999",
                    "public_ip": "2a09:bac5:7:7::1"
                }]
            }))
            .into_response()
        }
    }

    #[tokio::test]
    async fn v2_acquire_preferring_retries_409_without_preferred_but_keeps_excluded() {
        let calls = Arc::new(AcquireCalls::default());
        let app = axum::Router::new()
            .route(
                "/api/v2/pool/acquire",
                axum::routing::post(v2_acquire_409_for_preferred),
            )
            .with_state(calls.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let pool =
            PoolClient::with_timeout(format!("http://{addr}"), None, Duration::from_secs(2), "v2");
        let preferred = HashSet::from(["b1".to_string()]);
        let excluded = HashSet::from(["b2".to_string()]);
        let lane = pool
            .acquire_preferring(&preferred, &excluded)
            .await
            .unwrap();
        assert_eq!(lane.id, "b7");
        let seen = calls.0.lock().unwrap();
        assert_eq!(seen.len(), 2, "409 must trigger exactly one retry");
        assert_eq!(seen[0]["preferred"], json!(["b1"]));
        assert!(seen[1].get("preferred").is_none(), "retry drops preferred");
        assert_eq!(seen[1]["excluded"], json!(["b2"]), "retry keeps excluded");
    }
}
