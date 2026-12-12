//! Behavioral contract probe for the opencode 429 policy (current Go semantics).
//!
//! The probe drives the real gateway router (public API) against a mock pool and
//! two mock gate upstreams. It asserts what the *live Go CLI transport* does:
//!
//!   * a short Retry-After (1..=10 s) is retried on the SAME lane/lease, with no
//!     mark and no redraw;
//!   * a day-scale Retry-After (>=1800 s) does NOT park/cool the lane (no
//!     `mark_429(..., 60)`), never walls the provider, and rotates the refused
//!     line on the recovery path while another lane serves the turn.
//!
//! These are the observable halves of the contract that do not need the fleet
//! supervisor (account replacement after four refusals is covered by the Go
//! oracle tests named in port/judge/cases/gate/429-redraw.toml).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router as AxumRouter;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use rr_gate::transport::PlainTcp;
use rr_gate::GateClient;
use rr_gateway::{Config, Gateway, MemoryLedger, PoolClient, ProviderConfig, Router};

const POOL_TOKEN: &str = "probe-token";
const PROVIDER_KEY: &str = "sk-probe-secret";

#[derive(Clone, Copy)]
enum UpstreamMode {
    /// First request: day-scale? no — short-window 429 with Retry-After: 1.
    ShortWindowThenOk,
    /// Every request: day-scale free-tier 429 (Retry-After 21877).
    DayWall,
    /// Every request: 200.
    Ok,
}

#[derive(Default)]
struct UpstreamMock {
    calls: AtomicU32,
    mode: Mutex<Option<UpstreamMode>>,
    bodies: Mutex<Vec<Vec<u8>>>,
}

impl UpstreamMock {
    fn new(mode: UpstreamMode) -> Arc<Self> {
        let mock = Arc::new(Self::default());
        *mock.mode.lock().unwrap() = Some(mode);
        mock
    }

    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

async fn upstream_chat(State(st): State<Arc<UpstreamMock>>, body: Bytes) -> Response {
    let call = st.calls.fetch_add(1, Ordering::SeqCst);
    st.bodies.lock().unwrap().push(body.to_vec());
    let mode = st.mode.lock().unwrap().unwrap_or(UpstreamMode::Ok);
    let refuse = match mode {
        UpstreamMode::ShortWindowThenOk => call == 0,
        UpstreamMode::DayWall => true,
        UpstreamMode::Ok => false,
    };
    if refuse {
        let short = matches!(mode, UpstreamMode::ShortWindowThenOk);
        let mut response = (
            StatusCode::TOO_MANY_REQUESTS,
            axum::Json(json!({
                "type": "error",
                "error": {
                    "type": "FreeUsageLimitError",
                    "message": "Free usage limit reached"
                }
            })),
        )
            .into_response();
        response.headers_mut().insert(
            RETRY_AFTER,
            HeaderValue::from_static(if short { "1" } else { "21877" }),
        );
        return response;
    }
    axum::Json(json!({
        "id": "chatcmpl-gate429-probe",
        "object": "chat.completion",
        "created": 1,
        "model": "gate-test",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "ok"},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 7, "completion_tokens": 2, "total_tokens": 9}
    }))
    .into_response()
}

#[derive(Default)]
struct PoolMock {
    events: Mutex<Vec<String>>,
    acquires: AtomicUsize,
    lane1: String,
    lane2: String,
    marks: Mutex<Vec<(String, u64)>>,
    redraws: AtomicUsize,
    rotates: AtomicUsize,
    released: Mutex<Vec<String>>,
}

fn authorized(headers: &HeaderMap) -> bool {
    headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
        == Some(&format!("Bearer {POOL_TOKEN}"))
}

async fn pool_acquire(State(st): State<Arc<PoolMock>>, headers: HeaderMap) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    let n = st.acquires.fetch_add(1, Ordering::SeqCst);
    st.events.lock().unwrap().push(format!("acquire-{n}"));
    let (proxy, lease, ip) = if n == 0 {
        (&st.lane1, "lease-1", "10.0.0.1")
    } else {
        (&st.lane2, "lease-2", "10.0.0.2")
    };
    axum::Json(json!({
        "id": format!("lane-{}", n.min(1) + 1),
        "lease_id": lease,
        "proxy_url": proxy,
        "public_ip": ip,
        "country": "xx",
        "anycast": "false"
    }))
    .into_response()
}

async fn pool_release(
    State(st): State<Arc<PoolMock>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let lease = value["lease_id"].as_str().unwrap_or("").to_string();
    st.events.lock().unwrap().push(format!("release:{lease}"));
    st.released.lock().unwrap().push(lease);
    axum::Json(json!({"released": true})).into_response()
}

async fn pool_mark(State(st): State<Arc<PoolMock>>, headers: HeaderMap, body: Bytes) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let lane = value["lane_id"].as_str().unwrap_or("").to_string();
    let retry_after = value["retry_after_s"].as_u64().unwrap_or(0);
    st.marks.lock().unwrap().push((lane.clone(), retry_after));
    st.events
        .lock()
        .unwrap()
        .push(format!("mark429:{lane}:{retry_after}"));
    axum::Json(json!({"marked": true})).into_response()
}

async fn pool_redraw(State(st): State<Arc<PoolMock>>, headers: HeaderMap) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    st.redraws.fetch_add(1, Ordering::SeqCst);
    st.events.lock().unwrap().push("redraw".into());
    axum::Json(json!({"redrawn": true, "slot": 0, "id": "lane-1", "state": "starting"}))
        .into_response()
}

async fn pool_rotate(State(st): State<Arc<PoolMock>>, headers: HeaderMap) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    st.rotates.fetch_add(1, Ordering::SeqCst);
    st.events.lock().unwrap().push("rotate".into());
    axum::Json(json!({"rotated": true, "respawned": 1})).into_response()
}

async fn spawn_app(app: AxumRouter) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

/// Minimal HTTP CONNECT proxy: one tunnel per accepted connection.
async fn spawn_connect_proxy(upstream: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut head = vec![0u8; 4096];
                let Ok(n) = client.read(&mut head).await else {
                    return;
                };
                if !head[..n].starts_with(b"CONNECT ") {
                    return;
                }
                if client
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                let Ok(mut server) = TcpStream::connect(upstream).await else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    addr
}

async fn spawn_upstream(mode: UpstreamMode) -> (SocketAddr, Arc<UpstreamMock>) {
    let state = UpstreamMock::new(mode);
    let app = AxumRouter::new()
        .route("/inference/openai/v1/chat/completions", post(upstream_chat))
        .route("/v1/chat/completions", post(upstream_chat))
        .with_state(state.clone());
    (spawn_app(app).await, state)
}

async fn spawn_gateway(
    upstream_a: SocketAddr,
    upstream_b: SocketAddr,
) -> (SocketAddr, Arc<PoolMock>) {
    let lane1 = spawn_connect_proxy(upstream_a).await;
    let lane2 = spawn_connect_proxy(upstream_b).await;
    let pool_state = Arc::new(PoolMock {
        lane1: format!("http://{lane1}"),
        lane2: format!("http://{lane2}"),
        ..Default::default()
    });
    let pool_addr = spawn_app(
        AxumRouter::new()
            .route("/api/v1/pool/acquire", post(pool_acquire))
            .route("/api/v1/pool/release", post(pool_release))
            .route("/api/v2/pool/mark", post(pool_mark))
            .route("/api/v1/pool/redraw", post(pool_redraw))
            .route("/api/v1/pool/rotate", post(pool_rotate))
            .with_state(pool_state.clone()),
    )
    .await;

    let cfg = Config {
        data_root: temp_dir("gate429-probe").to_string_lossy().into_owned(),
        pool_url: Some(format!("http://{pool_addr}")),
        pool_token: Some(POOL_TOKEN.into()),
        providers: vec![ProviderConfig {
            name: "gate".into(),
            base_url: format!("http://{upstream_a}/v1"),
            models: vec!["gate-test".into()],
            api_keys: vec![PROVIDER_KEY.into()],
            transport: "gate".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        ..Default::default()
    };
    let router = Router::new(cfg.clone(), Arc::new(MemoryLedger::new()))
        .with_gate_client("gate", Arc::new(GateClient::new(Arc::new(PlainTcp))))
        .with_pool(PoolClient::new(
            format!("http://{pool_addr}"),
            Some(POOL_TOKEN.into()),
        ));
    let gateway = Gateway::new_with_router(cfg, Arc::new(MemoryLedger::new()), None, router);
    (spawn_app(gateway.app()).await, pool_state)
}

async fn post_chat(addr: SocketAddr, body: &[u8]) -> (u16, Bytes) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let req = http::Request::builder()
        .method("POST")
        .uri(format!("http://{addr}/v1/chat/completions"))
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::copy_from_slice(body)))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    let status = resp.status().as_u16();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

fn temp_dir(label: &str) -> PathBuf {
    let root = std::env::var("RR_JUDGE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("D:/OMP_TMP"))
        .join("gate429-probe");
    let _ = std::fs::create_dir_all(&root);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = root.join(format!("{label}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Short Retry-After (1..=10 s) is a rolling window: the SAME lane/lease is
/// retried after the named pause. No mark, no redraw, no second acquire.
#[tokio::test]
async fn short_window_retry_stays_on_the_same_lane() {
    let (upstream, upstream_state) = spawn_upstream(UpstreamMode::ShortWindowThenOk).await;
    let (gateway, pool) = spawn_gateway(upstream, upstream).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    assert_eq!(
        pool.acquires.load(Ordering::SeqCst),
        1,
        "the short-window retry released the lease and acquired another lane: {:?}",
        pool.events.lock().unwrap()
    );
    assert!(
        pool.marks.lock().unwrap().is_empty(),
        "a short rolling window must not mark/park the lane: {:?}",
        pool.marks.lock().unwrap()
    );
    assert_eq!(
        pool.redraws.load(Ordering::SeqCst) + pool.rotates.load(Ordering::SeqCst),
        0,
        "a short rolling window must not rotate/redraw a serving lane"
    );
    assert_eq!(upstream_state.calls(), 2, "one refusal + one same-lane retry");
}

/// Day-scale Retry-After (>=1800 s): a spent (session, egress) pair, not a
/// parked lane and not a provider wall. The turn must be served by the other
/// lane, with no `mark_429` park, and the refused line must enter recovery
/// (rotate + probe).
#[tokio::test]
async fn day_scale_refusal_does_not_park_and_serves_from_another_lane() {
    let (day_upstream, day_state) = spawn_upstream(UpstreamMode::DayWall).await;
    let (ok_upstream, ok_state) = spawn_upstream(UpstreamMode::Ok).await;
    let (gateway, pool) = spawn_gateway(day_upstream, ok_upstream).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    assert!(
        pool.marks.lock().unwrap().is_empty(),
        "a day-scale 429 must not park/cool the lane (Go: no park, recovery pool): {:?}",
        pool.marks.lock().unwrap()
    );
    assert_eq!(
        day_state.calls(),
        1,
        "the refused lane must be tried once, not looped on"
    );
    assert_eq!(
        ok_state.calls(),
        1,
        "the serving lane must answer the turn: {:?}",
        pool.events.lock().unwrap()
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while pool.redraws.load(Ordering::SeqCst) + pool.rotates.load(Ordering::SeqCst) == 0
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        pool.redraws.load(Ordering::SeqCst) + pool.rotates.load(Ordering::SeqCst) >= 1,
        "the refused line must enter recovery (rotate/redraw): {:?}",
        pool.events.lock().unwrap()
    );
}
