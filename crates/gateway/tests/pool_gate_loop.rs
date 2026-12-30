//! Acceptance tests for the store-backed ledger and the pool/gate lane loop.
//!
//! The pool mock speaks the wrouter v1 control contract; each lease points at
//! a local CONNECT proxy that tunnels to one plain-HTTP provider. The gate
//! client uses `PlainTcp` so the wire path (CONNECT, request head, streaming
//! body) is exercised without TLS.

use std::collections::HashSet;
use std::io::Read;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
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
use rr_gateway::{Config, Gateway, MemoryLedger, PoolClient, ProviderConfig, Router, StoreLedger};

const POOL_TOKEN: &str = "test-token";
const PROVIDER_KEY: &str = "sk-secret-gate-test";

#[derive(Default)]
struct PoolMock {
    events: Mutex<Vec<String>>,
    acquires: AtomicUsize,
    lane1: String,
    lane2: String,
    marks: Mutex<Vec<(String, u64)>>,
    oks: Mutex<Vec<String>>,
    gate_marks: Mutex<Vec<String>>,
    gate_oks: Mutex<Vec<String>>,
    failures: Mutex<Vec<String>>,
    acquire_fail_after: AtomicUsize,
    lanes: Vec<(String, String, String)>,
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
    let limit = st.acquire_fail_after.load(Ordering::SeqCst);
    if limit > 0 && n >= limit {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"error": {"message": "no healthy pool backend"}})),
        )
            .into_response();
    }
    let (proxy, lease, ip) = if !st.lanes.is_empty() {
        let (proxy, lease, ip) = &st.lanes[n % st.lanes.len()];
        (proxy, lease.as_str(), ip.as_str())
    } else if n == 0 {
        (&st.lane1, "lease-1", "10.0.0.1")
    } else {
        (&st.lane2, "lease-2", "10.0.0.2")
    };
    axum::Json(json!({
        "id": format!("lane-{}", n + 1),
        "lease_id": lease,
        "proxy_url": proxy,
        "public_ip": ip,
        "country": "xx",
        "anycast": "false"
    }))
    .into_response()
}

async fn pool_snapshot(State(st): State<Arc<PoolMock>>, headers: HeaderMap) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    let views: Vec<Value> = if !st.lanes.is_empty() {
        st.lanes
            .iter()
            .enumerate()
            .map(|(index, (proxy, _lease, ip))| {
                json!({
                    "id": format!("lane-{}", index + 1),
                    "proxy": proxy,
                    "public_ip": ip,
                    "group64": format!("{ip}/64"),
                    "state": "up",
                    "score": 1.0,
                    "last_ok_ms": 1,
                    "last_error": null
                })
            })
            .collect()
    } else {
        vec![
            json!({
                "id": "lane-1",
                "proxy": &st.lane1,
                "public_ip": "10.0.0.1",
                "group64": "10.0.0.1/64",
                "state": "up",
                "score": 1.0,
                "last_ok_ms": 1,
                "last_error": null
            }),
            json!({
                "id": "lane-2",
                "proxy": &st.lane2,
                "public_ip": "10.0.0.2",
                "group64": "10.0.0.2/64",
                "state": "up",
                "score": 1.0,
                "last_ok_ms": 1,
                "last_error": null
            }),
        ]
    };
    let size = views.len();
    axum::Json(json!({
        "epoch": 1,
        "enabled": true,
        "state": "running",
        "size": size,
        "up": size,
        "unique_groups": size,
        "lanes": views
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
    st.events.lock().unwrap().push(format!(
        "release:{}",
        value["lease_id"].as_str().unwrap_or("")
    ));
    axum::Json(json!({"released": true})).into_response()
}

async fn pool_mark(State(st): State<Arc<PoolMock>>, headers: HeaderMap, body: Bytes) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let lane = value["lane_id"].as_str().unwrap_or("").to_string();
    match value["mark"].as_str() {
        Some("ok") => {
            st.oks.lock().unwrap().push(lane.clone());
            st.events.lock().unwrap().push(format!("markok:{lane}"));
        }
        Some("gate_429") => {
            st.gate_marks.lock().unwrap().push(lane.clone());
            st.events.lock().unwrap().push(format!("gate429:{lane}"));
        }
        Some("gate_ok") => {
            st.gate_oks.lock().unwrap().push(lane.clone());
            st.events.lock().unwrap().push(format!("gateok:{lane}"));
        }
        Some("error") | Some("down") => {
            st.failures.lock().unwrap().push(lane.clone());
            st.events.lock().unwrap().push(format!("failure:{lane}"));
        }
        _ => {
            let retry_after = value["retry_after_s"].as_u64().unwrap_or(0);
            st.marks.lock().unwrap().push((lane.clone(), retry_after));
            st.events
                .lock()
                .unwrap()
                .push(format!("mark429:{lane}:{retry_after}"));
        }
    }
    axum::Json(json!({"marked": true})).into_response()
}

async fn pool_redraw(State(st): State<Arc<PoolMock>>, headers: HeaderMap) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    st.events.lock().unwrap().push("redraw".into());
    axum::Json(json!({
        "redrawn": true,
        "slot": 0,
        "id": "lane-1",
        "state": "up",
        "public_ip": "10.0.0.9"
    }))
    .into_response()
}

async fn pool_rotate(State(st): State<Arc<PoolMock>>, headers: HeaderMap) -> Response {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    st.events.lock().unwrap().push("rotate".into());
    axum::Json(json!({"rotated": true, "respawned": 1})).into_response()
}

#[derive(Default)]
struct UpstreamMock {
    calls: AtomicU32,
    bodies: Mutex<Vec<Vec<u8>>>,
    auth: Mutex<Vec<String>>,
    always_429: bool,
    terminal_403: bool,
    terminal_400: bool,
    short_429: bool,
    model_unavailable_first: bool,
    fail_first: AtomicU32,
}

fn decode_gate_body(headers: &HeaderMap, body: &[u8]) -> Bytes {
    if headers
        .get(CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        == Some("gzip")
    {
        let mut decoded = Vec::new();
        if flate2::read::GzDecoder::new(body)
            .read_to_end(&mut decoded)
            .is_ok()
        {
            return Bytes::from(decoded);
        }
    }
    Bytes::copy_from_slice(body)
}

fn is_gate_probe(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body)
        .map(|value| {
            value["stream"].as_bool() == Some(true) && value["max_tokens"].as_u64() == Some(1)
        })
        .unwrap_or(false)
}

async fn upstream_chat(
    State(st): State<Arc<UpstreamMock>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = decode_gate_body(&headers, &body);
    // Admission probes are infrastructure traffic: answer 200 so the gate
    // book can admit the lane, but keep them out of the client-turn counters
    // and captured bodies the tests assert on.
    if is_gate_probe(&body) {
        return Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/event-stream")
            .body(axum::body::Body::from(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
            ))
            .unwrap();
    }
    let call = st.calls.fetch_add(1, Ordering::SeqCst);
    st.bodies.lock().unwrap().push(body.to_vec());
    st.auth.lock().unwrap().push(
        headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string(),
    );
    if st.terminal_403 {
        return (
            StatusCode::FORBIDDEN,
            axum::Json(json!({
                "error": {"message": "account gate: benefits_restricted"}
            })),
        )
            .into_response();
    }
    if st.terminal_400 {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"error": {"message": "invalid tool schema"}})),
        )
            .into_response();
    }
    if st.model_unavailable_first && call == 0 {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"error": {"message": "Model is unavailable"}})),
        )
            .into_response();
    }
    if st.always_429 || call == 0 || call < st.fail_first.load(Ordering::SeqCst) {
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
            HeaderValue::from_static(if st.short_429 { "1" } else { "21877" }),
        );
        return response;
    }
    axum::Json(json!({
        "id": "chatcmpl-gate",
        "object": "chat.completion",
        "created": 1,
        "model": "gate-test",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "ok"},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 11, "completion_tokens": 4, "total_tokens": 15}
    }))
    .into_response()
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

async fn spawn_gate_stack(
    upstream_state: Arc<UpstreamMock>,
    acquire_fail_after: usize,
) -> (SocketAddr, Arc<PoolMock>) {
    let (addr, pool_state, _ledger) =
        spawn_gate_stack_with_ledger(upstream_state, acquire_fail_after).await;
    (addr, pool_state)
}

async fn spawn_gate_stack_with_ledger(
    upstream_state: Arc<UpstreamMock>,
    acquire_fail_after: usize,
) -> (SocketAddr, Arc<PoolMock>, Arc<MemoryLedger>) {
    let upstream = spawn_app(
        AxumRouter::new()
            .route("/inference/openai/v1/chat/completions", post(upstream_chat))
            .route("/v1/chat/completions", post(upstream_chat))
            .with_state(upstream_state),
    )
    .await;
    let lane1 = spawn_connect_proxy(upstream).await;
    let lane2 = spawn_connect_proxy(upstream).await;
    let pool_state = Arc::new(PoolMock {
        lane1: format!("http://{lane1}"),
        lane2: format!("http://{lane2}"),
        acquire_fail_after: AtomicUsize::new(acquire_fail_after),
        ..Default::default()
    });
    let pool_addr = spawn_app(
        AxumRouter::new()
            .route("/api/v2/pool/snapshot", get(pool_snapshot))
            .route("/api/v1/pool/acquire", post(pool_acquire))
            .route("/api/v1/pool/release", post(pool_release))
            .route("/api/v2/pool/mark", post(pool_mark))
            .route("/api/v1/pool/redraw", post(pool_redraw))
            .route("/api/v1/pool/rotate", post(pool_rotate))
            .with_state(pool_state.clone()),
    )
    .await;
    let cfg = Config {
        data_root: temp_dir("pool-gate-helper").to_string_lossy().into_owned(),
        pool_url: Some(format!("http://{pool_addr}")),
        pool_token: Some(POOL_TOKEN.into()),
        providers: vec![ProviderConfig {
            name: "gate".into(),
            base_url: format!("http://{upstream}/v1"),
            models: vec!["gate-test".into()],
            api_keys: vec![PROVIDER_KEY.into()],
            transport: "gate".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        ..Default::default()
    };
    let ledger = Arc::new(MemoryLedger::new());
    let router = Router::new(cfg.clone(), ledger.clone())
        .with_gate_client("gate", Arc::new(GateClient::new(Arc::new(PlainTcp))))
        .with_pool(PoolClient::new(
            format!("http://{pool_addr}"),
            Some(POOL_TOKEN.into()),
        ));
    // These cases exercise the deterministic single-lane sweep. Hedging is
    // opt-in through host env; a developer shell with AI_ROUTER_CLI_HEDGE=2
    // must not silently turn every refusal into an N-lane race.
    for key in [
        "AROUTER_CLI_HEDGE",
        "AI_ROUTER_CLI_HEDGE",
        "AROUTER_CLI_HEDGE_FORCE",
        "AI_ROUTER_CLI_HEDGE_FORCE",
    ] {
        std::env::remove_var(key);
    }
    let gateway = Gateway::new_with_router(cfg, ledger.clone(), None, router);
    // The serving process starts the replenisher; with the gate book cold on
    // startup, its shaped probe 200s are what admit lanes into the main pool.
    gateway.router.spawn_replenisher();
    let addr = spawn_app(gateway.app()).await;
    wait_for_serving(&pool_state).await;
    (addr, pool_state, ledger)
}

/// Wait until the replenisher's shaped probes admit every lane in the mock
/// snapshot, then reset the observation logs so a test sees only its own
/// client turns and recovery work.
async fn wait_for_serving(pool: &PoolMock) {
    let expected = if pool.lanes.is_empty() {
        2
    } else {
        pool.lanes.len()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let admitted: HashSet<String> = pool.gate_oks.lock().unwrap().iter().cloned().collect();
        if admitted.len() >= expected {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "replenisher admitted {admitted:?}, expected {expected} lanes"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    pool.events.lock().unwrap().clear();
    pool.gate_oks.lock().unwrap().clear();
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
    let root = std::env::temp_dir().join("rust-router-tests");
    let _ = std::fs::create_dir_all(&root);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = root.join(format!("{label}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn day_scale_429_releases_repairs_and_retries_the_same_body() {
    let upstream_state = Arc::new(UpstreamMock::default());
    let (gateway_addr, pool_state, ledger) =
        spawn_gate_stack_with_ledger(upstream_state.clone(), 0).await;

    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway_addr, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    assert!(String::from_utf8_lossy(&response).contains("\"content\":\"ok\""));

    // The refusal retires the pair and sends the lane to the recovery pool
    // (no pool park) and retries on the next lane. The redraw/probe runs off
    // the request path, so the exact interleaving is not asserted; the
    // lifecycle pieces are.
    let events = pool_state.events.lock().unwrap().clone();
    for expected in [
        "acquire-0",
        "release:lease-1",
        "acquire-1",
        "release:lease-2",
    ] {
        assert!(
            events.iter().any(|event| event == expected),
            "missing {expected}: {events:?}"
        );
    }
    assert!(
        pool_state.marks.lock().unwrap().is_empty(),
        "a day-scale 429 never parks/cools the lane through the pool; the recovery pool holds it until its probe answers 200"
    );
    assert!(
        pool_state
            .gate_marks
            .lock()
            .unwrap()
            .contains(&"lane-1".to_string()),
        "the refused lane is withheld from user leases while it is probed: {:?}",
        pool_state.gate_marks.lock().unwrap()
    );

    // The recovery probe returns the lane on a 200. Wait for it instead of
    // depending on when the background task gets scheduled.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while pool_state.gate_oks.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        pool_state
            .gate_oks
            .lock()
            .unwrap()
            .contains(&"lane-1".to_string()),
        "the recovery probe must return the lane: {:?}",
        pool_state.gate_oks.lock().unwrap()
    );
    assert!(
        pool_state
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "redraw"),
        "the recovery task redraws the refused lane: {:?}",
        pool_state.events.lock().unwrap()
    );

    let bodies = upstream_state.bodies.lock().unwrap().clone();
    // A recovery probe (gate probe body) also reaches the upstream; it is not
    // the client retry. Compare only the two bodies that carry the client
    // prompt "hi".
    let attempts: Vec<_> = bodies
        .iter()
        .filter(|body| String::from_utf8_lossy(body).contains("\"hi\""))
        .collect();
    assert!(
        attempts.len() >= 2,
        "one refused attempt and one accepted: {} bodies",
        bodies.len()
    );
    assert_eq!(
        attempts[0], attempts[1],
        "the retry must carry the same body"
    );

    let auth = upstream_state.auth.lock().unwrap().clone();
    // The free gate authenticates the public client, not the configured
    // provider key; the key is used by direct transports only.
    assert!(auth.len() >= 2);
    assert!(auth.iter().all(|value| value == "Bearer public"));

    // The upstream level is keyed by request id; inspect every capture.
    let mut seen = 0;
    for entry in ledger.requests() {
        for rec in ledger.upstream_records(&entry.id) {
            seen += 1;
            assert!(
                rec.headers
                    .iter()
                    .all(|(name, value)| name != "authorization" || value == "[redacted]"),
                "credential leaked into ledger: {:?}",
                rec.headers
            );
            assert!(!format!("{:?}", rec.headers).contains(PROVIDER_KEY));
        }
    }
    assert_eq!(seen, 2, "two upstream attempts in the ledger");
}

#[tokio::test]
async fn exhausted_lanes_return_the_gate_429_not_a_synthetic_503() {
    let upstream_state = Arc::new(UpstreamMock {
        always_429: true,
        ..Default::default()
    });
    // Two usable lanes, then the pool honestly reports no egress. The turn is
    // still the gate's 429: replacing it with a synthetic 503 hides the real
    // verdict and makes the client retry a wall as if it were a transport bug.
    let (gateway_addr, pool_state) = spawn_gate_stack(upstream_state.clone(), 2).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway_addr, body).await;
    assert_eq!(
        status,
        429,
        "pool exhaustion after two refusals must surface the gate's 429: {}",
        String::from_utf8_lossy(&response)
    );
    assert!(
        pool_state.acquires.load(Ordering::SeqCst) >= 2,
        "the refusal sweep must lease lanes before the pool reports exhaustion"
    );
    let marks = pool_state.marks.lock().unwrap().clone();
    assert!(
        marks.is_empty(),
        "a 429 never parks a lane via the pool: recovery redraws/probes instead: {marks:?}"
    );
    assert!(
        !pool_state.gate_marks.lock().unwrap().is_empty(),
        "every refused lane must be withheld from user leases until its probe"
    );
}

#[tokio::test]
async fn terminal_gate_403_is_passed_through_without_burning_a_lane() {
    let upstream_state = Arc::new(UpstreamMock {
        terminal_403: true,
        ..Default::default()
    });
    let (gateway_addr, pool_state) = spawn_gate_stack(upstream_state.clone(), 0).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway_addr, body).await;
    assert_eq!(status, 403, "{}", String::from_utf8_lossy(&response));
    assert_eq!(upstream_state.calls.load(Ordering::SeqCst), 1);
    assert!(
        pool_state.marks.lock().unwrap().is_empty(),
        "a policy verdict is not an egress burn"
    );
    assert_eq!(
        pool_state.acquires.load(Ordering::SeqCst),
        1,
        "a terminal verdict must not be retried on another lane"
    );
}

#[tokio::test]
async fn terminal_gate_400_is_passed_through_unchanged() {
    let upstream_state = Arc::new(UpstreamMock {
        terminal_400: true,
        ..Default::default()
    });
    let (gateway_addr, pool_state) = spawn_gate_stack(upstream_state.clone(), 0).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway_addr, body).await;
    assert_eq!(status, 400, "{}", String::from_utf8_lossy(&response));
    assert_eq!(upstream_state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(pool_state.acquires.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn sqlite_ledger_survives_restart_and_snapshot_reads_it() {
    let upstream = rr_gateway::mock::mock_app();
    let upstream_addr = spawn_app(upstream).await;
    let dir = temp_dir("store-restart");
    let db = dir.join("arouter.db");
    let cfg = Config {
        data_root: dir.to_string_lossy().into_owned(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{upstream_addr}/v1"),
            models: vec!["mock-text".into()],
            api_keys: Vec::new(),
            transport: "direct".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        ..Default::default()
    };
    let store = Arc::new(StoreLedger::open(&db).unwrap());
    let gateway = Gateway::new_with_store(cfg.clone(), store.clone(), Some(store.clone()));
    let gateway_addr = spawn_app(gateway.app()).await;
    let body =
        br#"{"model":"mock-text","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway_addr, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    // The turn is queued for the ledger writer; drain it before reopening as
    // a fresh process would.
    store.flush();

    // Reopen the same file as a fresh process would.
    let reopened = Arc::new(StoreLedger::open(&db).unwrap());
    let totals = reopened.usage_totals(90).unwrap();
    assert_eq!(totals.requests, 1);
    assert!(totals.prompt_tokens > 0, "usage row persisted: {totals:?}");
    assert!(
        !reopened.recent_events(10).is_empty(),
        "gateway log rows persisted as events"
    );

    let restarted = Gateway::new_with_store(
        cfg,
        Arc::new(rr_gateway::NoopLedger),
        Some(reopened.clone()),
    );
    let snapshot = restarted.snapshot();
    assert_eq!(snapshot.gateway.requests_total, 1);
    assert!(snapshot.gateway.tokens_in > 0);
    assert_eq!(snapshot.providers.len(), 1);
    assert!(snapshot.providers[0].requests >= 1);
    assert_eq!(
        snapshot.requests.len(),
        1,
        "request journal reached the panel"
    );
    assert_eq!(snapshot.requests[0].provider, "mock");
    assert_eq!(snapshot.requests[0].http_status, 200);
    assert!(
        snapshot.requests[0].ts_ms > 0,
        "persisted RFC3339 timestamp is parsed for the panel"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn no_pool_keeps_direct_provider_behaviour() {
    let upstream = rr_gateway::mock::mock_app();
    let upstream_addr = spawn_app(upstream).await;
    let cfg = Config {
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{upstream_addr}/v1"),
            models: vec!["mock-text".into()],
            api_keys: Vec::new(),
            transport: "direct".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        ..Default::default()
    };
    let ledger = Arc::new(MemoryLedger::new());
    let gateway = Gateway::new(cfg, ledger);
    let addr = spawn_app(gateway.app()).await;
    let body =
        br#"{"model":"mock-text","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(addr, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    let snap = gateway.snapshot();
    assert_eq!(snap.pool.total, 0);
    assert!(snap.pool.lanes.is_empty());
    assert!(snap
        .unavailable
        .iter()
        .any(|u| u.starts_with("pool: no pool")));
}

#[tokio::test]
async fn pool_refresh_reads_lanes_from_v2_snapshot() {
    let pool_state = Arc::new(PoolMock {
        lane1: "http://127.0.0.1:1".into(),
        lane2: "http://127.0.0.1:2".into(),
        ..Default::default()
    });
    let pool_addr = spawn_app(
        AxumRouter::new()
            .route(
                "/api/v2/pool/snapshot",
                axum::routing::get(|State(st): State<Arc<PoolMock>>| async move {
                    axum::Json(json!({
                        "epoch": 1,
                        "enabled": true,
                        "state": "running",
                        "size": 2,
                        "up": 1,
                        "unique_groups": 1,
                        "lanes": [{
                            "id": "lane-1",
                            "proxy": st.lane1,
                            "public_ip": "10.0.0.1",
                            "group64": "10.0.0.0/64",
                            "state": "up",
                            "score": 1.0,
                            "last_ok_ms": 7,
                            "last_error": null
                        }]
                    }))
                }),
            )
            .route(
                "/api/v1/pool/stats",
                axum::routing::get(|State(st): State<Arc<PoolMock>>| async move {
                    let _ = st;
                    axum::Json(json!({
                        "acquire_ok": 9,
                        "acquire_fail": 1,
                        "rotate_total": 3,
                        "backends": [{"id": "lane-1", "requests": 42}]
                    }))
                }),
            )
            .with_state(pool_state),
    )
    .await;
    let cfg = Config {
        pool_url: Some(format!("http://{pool_addr}")),
        pool_token: Some(POOL_TOKEN.into()),
        ..Default::default()
    };
    let gateway = Gateway::new(cfg, Arc::new(rr_gateway::NoopLedger));
    gateway.refresh_pool_view().await;
    let snap = gateway.snapshot();
    assert_eq!(snap.pool.up, 1);
    assert_eq!(snap.pool.total, 2);
    assert_eq!(snap.pool.acquire_ok, 9);
    assert_eq!(snap.pool.lanes.len(), 1);
    assert_eq!(snap.pool.lanes[0].requests, 42);
}

#[tokio::test]
async fn pool_refresh_failure_is_reported_not_faked() {
    let cfg = Config {
        pool_url: Some("http://127.0.0.1:1".into()),
        pool_token: Some(POOL_TOKEN.into()),
        ..Default::default()
    };
    let gateway = Gateway::new(cfg, Arc::new(rr_gateway::NoopLedger));
    gateway.refresh_pool_view().await;
    let snap = gateway.snapshot();
    assert_eq!(snap.pool.total, 0);
    assert!(
        snap.unavailable
            .iter()
            .any(|u| u.contains("pool refresh failed")),
        "{:?}",
        snap.unavailable
    );
}

/// The virtual-key path writes quota reservations, commits and spend counters
/// through the durable control store. Under the first 100-request burst those
/// writes contend with the async request-ledger writer on the same SQLite
/// file; deferred read-then-write transactions used to fail with
/// `database is locked` and surface as 429s. The writer now starts IMMEDIATE
/// and waits on the busy timeout, so the first burst must be fully admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn virtual_key_first_100_burst_is_fully_admitted() {
    let upstream = spawn_app(rr_gateway::mock::mock_app()).await;
    let dir = temp_dir("vk-burst");
    let db = dir.join("arouter.db");
    let ledger = Arc::new(StoreLedger::open(&db).unwrap());
    let control: Arc<dyn rr_control::ControlStore> =
        Arc::new(rr_store::SqliteControlStore::open(&db).unwrap());
    let cfg = Config {
        data_root: dir.to_string_lossy().into_owned(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{upstream}/v1"),
            models: vec!["mock-text".into()],
            transport: "direct".into(),
            ..ProviderConfig::default()
        }],
        virtual_keys: vec![rr_gateway::VirtualKeyConfig {
            name: "burst".into(),
            secret: "sk-rr-burst".into(),
            models: Vec::new(),
            requests_per_day: Some(1000),
            tokens_per_day: None,
            max_concurrency: None,
            budget_cents: 0,
        }],
        ..Config::default()
    };
    let gateway =
        Gateway::new_with_control_store(cfg, ledger.clone(), Some(ledger.clone()), Some(control));
    let addr = spawn_app(gateway.app()).await;
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let body = br#"{"model":"mock-text","messages":[{"role":"user","content":"burst"}],"stream":false,"max_tokens":8}"#;
    let calls = (0..100).map(|n| {
        let client = client.clone();
        async move {
            let req = http::Request::builder()
                .method("POST")
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .header(AUTHORIZATION, "Bearer sk-rr-burst")
                .header("x-request-id", format!("vk-burst-{n}"))
                .body(Full::new(Bytes::from_static(body)))
                .unwrap();
            let resp = client.request(req).await.expect("request");
            let status = resp.status().as_u16();
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            (status, body)
        }
    });
    let results = futures_util::future::join_all(calls).await;
    let failures: Vec<(u16, String)> = results
        .iter()
        .filter(|(status, _)| *status != 200)
        .map(|(status, body)| (*status, String::from_utf8_lossy(body).into_owned()))
        .collect();
    assert!(failures.is_empty(), "not admitted: {failures:?}");
    ledger.flush();
    let totals = ledger.usage_totals(90).unwrap();
    assert_eq!(totals.requests, 100);
    assert_eq!(totals.errors, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A short Retry-After (1..10 s) is a rolling window, not an egress burn.
/// Operator policy: never sleep or pin a refused lane; release it for this
/// sweep and walk to the next serving lane immediately, without redraw/mark.
#[tokio::test]
async fn short_window_429_walks_to_the_next_lane_without_marking() {
    let upstream_state = Arc::new(UpstreamMock {
        short_429: true,
        ..Default::default()
    });
    let (gateway_addr, pool_state) = spawn_gate_stack(upstream_state.clone(), 0).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway_addr, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    assert_eq!(
        pool_state.acquires.load(Ordering::SeqCst),
        2,
        "the short window must walk to the next lane immediately: {:?}",
        pool_state.events.lock().unwrap()
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let events = pool_state.events.lock().unwrap().clone();
        let settled = ["release:lease-1", "release:lease-2"]
            .iter()
            .all(|expected| events.iter().any(|event| event == expected));
        if settled {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "lease releases did not settle: {events:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let events = pool_state.events.lock().unwrap().clone();
    // Releases are spawned in the background so the turn never waits for a
    // pool round trip; assert the lifecycle set rather than cross-task order.
    for expected in [
        "acquire-0",
        "release:lease-1",
        "acquire-1",
        "release:lease-2",
    ] {
        assert!(
            events.iter().any(|event| event == expected),
            "missing {expected}: {events:?}"
        );
    }
    assert_eq!(events.len(), 4, "unexpected pool side effects: {events:?}");
    assert!(
        !events.iter().any(|event| event == "redraw"),
        "a short window is not an egress burn: {events:?}"
    );
    assert!(
        pool_state.marks.lock().unwrap().is_empty(),
        "a short window is not marked: {:?}",
        pool_state.marks.lock().unwrap()
    );
    assert!(
        pool_state.gate_marks.lock().unwrap().is_empty(),
        "a short window must not withhold the lane behind a gate_429 mark: {:?}",
        pool_state.gate_marks.lock().unwrap()
    );
    let bodies = upstream_state.bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 2, "one refused lane then the serving lane");
    assert_eq!(bodies[0], bodies[1], "the next lane receives the same body");
}

/// The free gate intermittently answers 400 "Model is unavailable" on one
/// lane for a body that the next lane serves. That verdict is per lane:
/// release it, walk immediately, and redraw/probe it in recovery. A terminal
/// 400 (e.g. invalid tool schema) stays a one-attempt client error above.
#[tokio::test]
async fn model_unavailable_400_walks_to_the_next_lane() {
    let upstream_state = Arc::new(UpstreamMock {
        model_unavailable_first: true,
        ..Default::default()
    });
    let (gateway_addr, pool_state) = spawn_gate_stack(upstream_state.clone(), 0).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(gateway_addr, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    assert_eq!(
        pool_state.acquires.load(Ordering::SeqCst),
        2,
        "the per-lane 400 must walk to the next lane: {:?}",
        pool_state.events.lock().unwrap()
    );
    let bodies = upstream_state.bodies.lock().unwrap().clone();
    assert!(bodies.len() >= 2, "{bodies:?}");
    assert_eq!(bodies[0], bodies[1], "the next lane receives the same body");
    assert!(
        pool_state.marks.lock().unwrap().is_empty(),
        "400 is not a 429 park: {:?}",
        pool_state.marks.lock().unwrap()
    );

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(12);
    loop {
        let events = pool_state.events.lock().unwrap().clone();
        if events.iter().any(|event| event == "gateok:lane-1") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the refused lane was not probed back into serving: {events:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(
        !pool_state
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "redraw"),
        "a healthy lane only needs a probe to return; it must not burn a redraw"
    );
}

/// The refusal sweep is bounded by elapsed time, not by an attempt cap: a
/// wall on the first 13 lanes must still reach the lane that serves. The old
/// 12-attempt walk answered the gate's 429 without ever dialling lane 14.
#[tokio::test]
async fn sweep_walks_past_twelve_refusals_to_a_serving_lane() {
    let upstream_state = Arc::new(UpstreamMock {
        fail_first: AtomicU32::new(13),
        ..Default::default()
    });
    let upstream = spawn_app(
        AxumRouter::new()
            .route("/inference/openai/v1/chat/completions", post(upstream_chat))
            .route("/v1/chat/completions", post(upstream_chat))
            .with_state(upstream_state.clone()),
    )
    .await;
    let proxy = spawn_connect_proxy(upstream).await;
    let lanes: Vec<(String, String, String)> = (0..20)
        .map(|i| {
            (
                format!("http://{proxy}"),
                format!("lease-{i}"),
                format!("10.{}.0.1", i),
            )
        })
        .collect();
    let pool_state = Arc::new(PoolMock {
        lanes,
        ..Default::default()
    });
    let pool_addr = spawn_app(
        AxumRouter::new()
            .route("/api/v2/pool/snapshot", get(pool_snapshot))
            .route("/api/v1/pool/acquire", post(pool_acquire))
            .route("/api/v1/pool/release", post(pool_release))
            .route("/api/v2/pool/mark", post(pool_mark))
            .route("/api/v1/pool/redraw", post(pool_redraw))
            .route("/api/v1/pool/rotate", post(pool_rotate))
            .with_state(pool_state.clone()),
    )
    .await;
    let cfg = Config {
        data_root: temp_dir("pool-gate-long-sweep")
            .to_string_lossy()
            .into_owned(),
        pool_url: Some(format!("http://{pool_addr}")),
        pool_token: Some(POOL_TOKEN.into()),
        providers: vec![ProviderConfig {
            name: "gate".into(),
            base_url: format!("http://{upstream}/v1"),
            models: vec!["gate-test".into()],
            api_keys: vec![PROVIDER_KEY.into()],
            transport: "gate".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        ..Default::default()
    };
    let ledger = Arc::new(MemoryLedger::new());
    let router = Router::new(cfg.clone(), ledger.clone())
        .with_gate_client("gate", Arc::new(GateClient::new(Arc::new(PlainTcp))))
        .with_pool(PoolClient::new(
            format!("http://{pool_addr}"),
            Some(POOL_TOKEN.into()),
        ));
    let gateway = Gateway::new_with_router(cfg, ledger, None, router);
    gateway.router.spawn_replenisher();
    let addr = spawn_app(gateway.app()).await;
    wait_for_serving(&pool_state).await;
    let body =
        br#"{"model":"gate-test","messages":[{"role":"user","content":"hi"}],"stream":false}"#;
    let (status, response) = post_chat(addr, body).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    let calls = upstream_state.calls.load(Ordering::SeqCst);
    assert!(
        calls >= 14,
        "the sweep must walk past the old 12-attempt cap (dialled {calls} lanes)"
    );
}
