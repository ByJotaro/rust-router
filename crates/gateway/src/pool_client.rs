//! Client for the wrouter v1/v2 pool control API.
//!
//! The gateway leases one lane per gated upstream attempt. A day-scale or
//! session refusal releases that lease, asks the pool to redraw/rotate the
//! burned lane, and retries the same request body on a different egress.
//! Snapshot reads feed the panel; when no pool is configured the caller keeps
//! its direct/mock path.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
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
}

#[derive(Clone, Debug)]
pub struct PoolLane {
    pub id: String,
    pub lease_id: String,
    pub proxy_url: String,
    pub public_ip: String,
    /// IPv6 /64 group when the pool reports one for the lease.
    pub group64: Option<String>,
    pub country: String,
    pub anycast: bool,
    /// Bound WARP identity when the pool reports it.
    pub account: Option<String>,
}

#[derive(Debug, Default)]
pub struct SnapshotOutcome {
    pub view: PoolView,
    pub warning: Option<String>,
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
    /// `v1` (legacy per-request lease) or `v2` (TTL lease table). The live
    /// Go config names it `pool_api`; v2 is additive and leaves every other
    /// control-plane call on v1.
    api: String,
    client: HttpClient,
    /// One keep-alive task per v2 lease. A turn can outlive the lease TTL
    /// (measured OMP turns above five minutes); without a heartbeat the pool
    /// would hand the same lane to a second turn while the first still streams.
    heartbeats: Mutex<HashMap<String, JoinHandle<()>>>,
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
        Self::with_timeout(base, token, Duration::from_secs(10), api)
    }

    pub fn with_timeout(
        base: impl Into<String>,
        token: Option<String>,
        _timeout: Duration,
        api: impl Into<String>,
    ) -> Arc<Self> {
        let api = api.into();
        Arc::new(Self {
            base: base.into().trim_end_matches('/').to_string(),
            token: token.filter(|t| !t.trim().is_empty()),
            listing: AtomicBool::new(false),
            listing_cursor: AtomicUsize::new(0),
            api: if api.trim().eq_ignore_ascii_case("v2") {
                "v2".into()
            } else {
                "v1".into()
            },
            client: Client::builder(TokioExecutor::new()).build_http(),
            heartbeats: Mutex::new(HashMap::new()),
        })
    }

    /// Wire version this client was built with (`v1` or `v2`).
    pub fn api(&self) -> &str {
        &self.api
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
        // acquire/mark can wait ~15 s. The old 10 s budget turned that into
        // 503 "pool acquire failed: timed out".
        self.call_with_timeout(method, path, body, Duration::from_secs(45))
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
        let resp = tokio::time::timeout(timeout, self.client.request(req))
            .await
            .map_err(|_| format!("{method} {url}: timed out"))?
            .map_err(|e| format!("{method} {url}: {e}"))?;
        let status = resp.status().as_u16();
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| format!("read {url}: {e}"))?
            .to_bytes();
        Ok((status, body))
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
        let body = Bytes::from(json!({"enabled": true, "size": size}).to_string());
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

    pub async fn acquire(&self) -> Result<PoolLane, String> {
        if self.api == "v2" {
            return self.acquire_v2().await;
        }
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
            return Err("acquire response has an empty proxy_url or lease_id".into());
        }
        Ok(PoolLane {
            id: lease.id,
            lease_id: lease.lease_id,
            proxy_url: lease.proxy_url,
            public_ip: lease.public_ip,
            group64: lease.group64,
            country: lease.country,
            anycast: matches!(lease.anycast.as_str(), "true" | "1"),
            account: lease.account,
        })
    }

    /// Lease a lane for a client turn, preferring a lane that recently
    /// answered 200. Go's `pick` gives a recency bonus; the listing mode has
    /// no server-side score, so the router passes its own known-good set.
    pub async fn acquire_preferring(
        &self,
        preferred: &HashSet<String>,
        excluded: &HashSet<String>,
    ) -> Result<PoolLane, String> {
        if self.listing.load(Ordering::Relaxed) {
            return self.acquire_listed_pick(preferred, excluded).await;
        }
        self.acquire().await
    }

    /// Lease from a pool that only exposes the Go-compatible backend list.
    /// A round-robin cursor spreads concurrent turns across serving lanes;
    /// without it every acquire would pin the first backend and burn it.
    async fn acquire_listed(&self) -> Result<PoolLane, String> {
        self.acquire_listed_pick(&HashSet::new(), &HashSet::new())
            .await
    }

    async fn acquire_listed_pick(
        &self,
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
        let backend = preferred
            .iter()
            .find_map(|id| up.iter().find(|backend| backend.id.to_string() == *id))
            .unwrap_or_else(|| {
                let n = self.listing_cursor.fetch_add(1, Ordering::Relaxed);
                &up[n % up.len()]
            });
        let proxy_url = if backend.http_addr.trim().is_empty() {
            format!("socks5://{}", backend.socks_addr)
        } else if backend.http_addr.starts_with("http://")
            || backend.http_addr.starts_with("https://")
        {
            backend.http_addr.clone()
        } else {
            format!("http://{}", backend.http_addr)
        };
        Ok(PoolLane {
            id: backend.id.to_string(),
            lease_id: format!("listing:{}", backend.id),
            proxy_url,
            group64: crate::router::ipv6_group64(&backend.public_ip),
            public_ip: backend.public_ip.clone(),
            country: String::new(),
            anycast: false,
            account: None,
        })
    }

    /// v2 acquire: the pool mints a TTL lease and returns the same fields
    /// under a different envelope. Empty batches and a zero lease id are
    /// errors, never a silent fallback to another egress.
    async fn acquire_v2(&self) -> Result<PoolLane, String> {
        let body = Bytes::from(json!({"n": 1, "owner": "arouter"}).to_string());
        let (status, body) = self
            .call("POST", "/api/v2/pool/acquire", Some(body))
            .await?;
        if !(200..300).contains(&status) {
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
            return Err("acquire v2 response has an empty proxy_url or lease_id".into());
        }
        let id = if lease.backend_id.trim().is_empty() {
            lease.lease_id.clone()
        } else {
            lease.backend_id
        };
        self.start_heartbeat(&lease.lease_id);
        Ok(PoolLane {
            id,
            lease_id: lease.lease_id,
            proxy_url: lease.proxy_url,
            group64: crate::router::ipv6_group64(&lease.public_ip),
            public_ip: lease.public_ip,
            country: lease.country,
            anycast: lease.anycast,
            account: lease.account,
        })
    }

    pub async fn release(&self, lease_id: &str) -> Result<(), String> {
        if self.listing.load(Ordering::Relaxed) || lease_id.starts_with("listing:") {
            return Ok(());
        }
        if let Some(handle) = self
            .heartbeats
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(lease_id)
        {
            handle.abort();
        }
        if self.api == "v2" {
            let body = Bytes::from(json!({"lease_ids": [lease_id]}).to_string());
            let (status, resp) = self
                .call("POST", "/api/v2/pool/release", Some(body))
                .await?;
            if (200..300).contains(&status) {
                return Ok(());
            }
            return Err(format!(
                "release v2 HTTP {status}: {}",
                String::from_utf8_lossy(&resp)
            ));
        }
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

    /// Keep a v2 lease alive while the turn is in flight. The pool's default
    /// TTL is 300 s; a heartbeat every minute renews it without holding any
    /// lock across an await.
    fn start_heartbeat(&self, lease_id: &str) {
        if self.api != "v2" || lease_id.is_empty() {
            return;
        }
        let base = self.base.clone();
        let token = self.token.clone();
        let lease = lease_id.to_string();
        let handle = tokio::spawn(async move {
            let client: HttpClient = Client::builder(TokioExecutor::new()).build_http();
            let mut ticker = tokio::time::interval(Duration::from_secs(60));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            let mut failures = 0u32;
            loop {
                ticker.tick().await;
                let body = Bytes::from(
                    json!({"lease_ids": [lease.clone()], "ttl_s": 300}).to_string(),
                );
                let mut builder = http::Request::builder()
                    .method("POST")
                    .uri(format!("{base}/api/v2/pool/heartbeat"))
                    .header(CONTENT_TYPE, "application/json");
                if let Some(token) = token.as_ref() {
                    builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
                }
                let request = match builder.body(Full::new(body)) {
                    Ok(request) => request,
                    Err(_) => break,
                };
                match client.request(request).await {
                    Ok(response) if response.status().is_success() => failures = 0,
                    Ok(response) => {
                        failures = failures.saturating_add(1);
                        tracing::debug!(
                            lease = %lease,
                            status = %response.status(),
                            "lease heartbeat refused"
                        );
                    }
                    Err(error) => {
                        failures = failures.saturating_add(1);
                        tracing::debug!(lease = %lease, error = %error, "lease heartbeat failed");
                    }
                }
                if failures >= 3 {
                    break;
                }
            }
        });
        self.heartbeats
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(lease_id.to_string(), handle);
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
            return Ok(RedrawOutcome {
                lane_id: id.unwrap_or_default().to_string(),
                proxy_url: String::new(),
                state: String::new(),
                public_ip: String::new(),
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
        Ok(RedrawOutcome {
            lane_id: reply.id,
            proxy_url,
            state: reply.state,
            public_ip: reply.public_ip,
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

    /// Snapshot for the Go-compatible listing: the list is the only truth,
    /// so the lane set is what the pool published in this poll.
    async fn listed_snapshot(&self) -> Result<SnapshotOutcome, String> {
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
            state: String,
        }
        let list: Listing =
            serde_json::from_slice(&body).map_err(|e| format!("pool list is not JSON: {e}"))?;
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
                LaneView {
                    id: backend.id.to_string(),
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
                    requests: 0,
                    gate_status: 0,
                }
            })
            .collect();
        let total = lanes.len();
        Ok(SnapshotOutcome {
            view: PoolView {
                up,
                total,
                unique_groups: groups.len(),
                acquire_ok: 0,
                acquire_fail: 0,
                rotate_total: 0,
                lanes,
            },
            warning: None,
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
    group64: Option<String>,
    #[serde(default)]
    country: String,
    #[serde(default)]
    anycast: String,
    #[serde(default)]
    account: Option<String>,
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
}
