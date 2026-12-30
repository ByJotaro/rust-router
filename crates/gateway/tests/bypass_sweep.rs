//! Sweep acceptance: fresh draw with a changed public IP, one lane per
//! prefix, unreachable lanes skipped, ABA verdicts (`unlocked`/`drift`/
//! `blocked`), the one-run lock, and the guarantee that a diagnostic probe
//! never mutates the pool book.

use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::{CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router as AxumRouter;
use serde_json::{json, Value};
use tokio::net::TcpListener;

use rr_gate::transport::PlainTcp;
use rr_gate::GateClient;
use rr_gateway::bypass_sweep::BypassOptions;
use rr_gateway::{Config, NoopLedger, PoolClient, ProviderConfig, Router};

fn sse() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .body(axum::body::Body::from(
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\n\
             data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
             data: [DONE]\n\n",
        ))
        .unwrap()
}

fn limited() -> Response {
    let mut response = (
        StatusCode::TOO_MANY_REQUESTS,
        axum::Json(json!({
            "error": {"type": "FreeUsageLimitError", "message": "Free usage limit reached"}
        })),
    )
        .into_response();
    response
        .headers_mut()
        .insert(RETRY_AFTER, "21877".parse().unwrap());
    response
}

async fn variant_upstream(headers: HeaderMap) -> Response {
    let ua = headers
        .get("user-agent")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if ua.contains(rr_gate::OPENCODE_UA_2X) {
        sse()
    } else {
        limited()
    }
}

async fn always_upstream() -> Response {
    sse()
}

#[derive(Default)]
struct SweepPool {
    lanes: Mutex<Vec<Value>>,
    events: Mutex<Vec<String>>,
    redraw_to: Mutex<Option<String>>,
    calls: AtomicUsize,
}

async fn pool_snapshot(State(state): State<Arc<SweepPool>>) -> Response {
    state.events.lock().unwrap().push("snapshot".into());
    let lanes = state.lanes.lock().unwrap().clone();
    let up = lanes
        .iter()
        .filter(|lane| lane["state"] == json!("up"))
        .count();
    axum::Json(json!({
        "epoch": 1,
        "enabled": true,
        "state": "running",
        "size": lanes.len(),
        "up": up,
        "unique_groups": lanes.len(),
        "lanes": lanes
    }))
    .into_response()
}

async fn pool_stats(State(state): State<Arc<SweepPool>>) -> Response {
    state.events.lock().unwrap().push("stats".into());
    axum::Json(json!({
        "acquire_ok": 0,
        "acquire_fail": 0,
        "rotate_total": 0,
        "backends": []
    }))
    .into_response()
}

async fn pool_redraw(State(state): State<Arc<SweepPool>>, body: Bytes) -> Response {
    state.events.lock().unwrap().push("redraw".into());
    state
        .calls
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let id = request["id"].as_str().unwrap_or("");
    if let Some(new_ip) = state.redraw_to.lock().unwrap().clone() {
        let mut lanes = state.lanes.lock().unwrap();
        if let Some(lane) = lanes.iter_mut().find(|lane| lane["id"] == json!(id)) {
            lane["public_ip"] = json!(new_ip);
        }
    }
    axum::Json(json!({"redrawn": true, "id": id, "state": "up"})).into_response()
}

async fn pool_mutation(State(state): State<Arc<SweepPool>>) -> Response {
    state.events.lock().unwrap().push("mutation".into());
    (StatusCode::CONFLICT, "sweep must not mutate lanes").into_response()
}

async fn spawn_app(app: AxumRouter) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

async fn spawn_connect_proxy(upstream: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
                let Ok(mut server) = tokio::net::TcpStream::connect(upstream).await else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    addr
}

async fn spawn_pool(state: Arc<SweepPool>) -> SocketAddr {
    spawn_app(
        AxumRouter::new()
            .route("/api/v2/pool/snapshot", get(pool_snapshot))
            .route("/api/v1/pool/stats", get(pool_stats))
            .route("/api/v1/pool/redraw", post(pool_redraw))
            .route("/api/v1/pool/acquire", post(pool_mutation))
            .route("/api/v1/pool/release", post(pool_mutation))
            .route("/api/v2/pool/mark", post(pool_mutation))
            .with_state(state),
    )
    .await
}

fn scratch(label: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join("rr-bypass-sweep");
    std::fs::create_dir_all(&root).unwrap();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let dir = root.join(format!("{label}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn lane(id: &str, proxy: &str, ip: &str, group: &str) -> Value {
    json!({
        "id": id,
        "proxy": proxy,
        "public_ip": ip,
        "group64": group,
        "state": "up",
        "score": 1.0,
        "last_ok_ms": 1,
        "last_error": null
    })
}

fn router_for(cfg: Config, pool_url: &str) -> Arc<Router> {
    Arc::new(
        Router::new(cfg, Arc::new(NoopLedger))
            .with_gate_client("gate", Arc::new(GateClient::new(Arc::new(PlainTcp))))
            .with_pool(PoolClient::new(pool_url.to_string(), None)),
    )
}

#[tokio::test]
async fn bypass_aba_verdicts_use_the_same_lane_and_never_mutate_the_book() {
    let variant =
        spawn_app(AxumRouter::new().route("/v1/chat/completions", post(variant_upstream))).await;
    let always =
        spawn_app(AxumRouter::new().route("/v1/chat/completions", post(always_upstream))).await;
    let proxy1 = spawn_connect_proxy(variant).await;
    let proxy2 = spawn_connect_proxy(always).await;
    let proxy3 = spawn_connect_proxy(variant).await;
    // A closed listener: the snapshot lists it, the sweep must skip it.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);

    let pool_state = Arc::new(SweepPool {
        lanes: Mutex::new(vec![
            lane(
                "lane-1",
                &format!("http://{proxy1}"),
                "10.0.0.1",
                "10.0.0.0/24",
            ),
            lane(
                "lane-2",
                &format!("http://{proxy2}"),
                "10.0.1.2",
                "10.0.1.0/24",
            ),
            // Same /24 as lane-1: not a second probe target.
            lane(
                "lane-3",
                &format!("http://{proxy3}"),
                "10.0.0.3",
                "10.0.0.0/24",
            ),
            // Unreachable listener.
            lane(
                "lane-4",
                &format!("http://{closed_addr}"),
                "10.0.2.2",
                "10.0.2.0/24",
            ),
        ]),
        ..SweepPool::default()
    });
    let pool_addr = spawn_pool(pool_state.clone()).await;
    let cfg = Config {
        data_root: scratch("sweep-aba").to_string_lossy().into_owned(),
        providers: vec![ProviderConfig {
            name: "gate".into(),
            base_url: format!("http://{variant}/v1"),
            models: vec!["gate-test".into()],
            transport: "gate".into(),
            ..ProviderConfig::default()
        }],
        ..Config::default()
    };
    let router = router_for(cfg, &format!("http://{pool_addr}"));
    router
        .bypass_apply("ua:2.4.3")
        .expect("seed an older baseline UA so 2.6.6 is a distinct candidate");

    let started = router
        .bypass_start(BypassOptions {
            fresh: 0,
            model: "gate-test".into(),
            all_params: false,
            base_only: false,
            current_only: true,
        })
        .expect("sweep starts");
    assert!(started.running);
    let second = router.bypass_start(BypassOptions {
        current_only: true,
        model: "gate-test".into(),
        ..BypassOptions::default()
    });
    assert!(second.is_err(), "only one sweep may run at a time");

    let state = tokio::time::timeout(Duration::from_secs(60), router.bypass_wait())
        .await
        .expect("sweep finishes");
    assert!(!state.running);
    assert!(state.error.is_none(), "{:?}", state.error);
    assert_eq!(state.phase, "done");
    assert_eq!(
        state.lanes.len(),
        2,
        "one lane per /24 and unreachable lanes skipped: {:?}",
        state.lanes
    );
    assert!(state.lanes.iter().any(|lane| lane.ip == "10.0.0.1"));
    assert!(state.lanes.iter().any(|lane| lane.ip == "10.0.1.2"));

    let row = |id: &str| {
        state
            .rows
            .iter()
            .find(|row| row.variant == id)
            .unwrap_or_else(|| panic!("missing row {id}; rows: {:?}", state.rows))
    };
    let ua = row("ua:2.6.6");
    assert_eq!(ua.results.len(), 2);
    let unlocked = ua
        .results
        .iter()
        .find(|result| result.ip == "10.0.0.1")
        .expect("lane-1 result");
    assert_eq!(unlocked.base_before, 429);
    assert_eq!(unlocked.status, 200);
    assert_eq!(unlocked.base_after, 429);
    assert_eq!(unlocked.verdict, "unlocked");
    let drift = ua
        .results
        .iter()
        .find(|result| result.ip == "10.0.1.2")
        .expect("lane-2 result");
    assert_eq!(drift.base_before, 200);
    assert_eq!(drift.status, 200);
    assert_eq!(drift.verdict, "drift");

    let kit = row("kit:text");
    let blocked = kit
        .results
        .iter()
        .find(|result| result.ip == "10.0.0.1")
        .expect("lane-1 kit result");
    assert_eq!(blocked.base_before, 429);
    assert_eq!(blocked.status, 429);
    assert_eq!(blocked.verdict, "blocked");

    let base = row("current");
    assert_eq!(base.results.len(), 2);
    assert!(base.results.iter().all(|result| result.verdict == "base"));

    let events = pool_state.events.lock().unwrap().clone();
    assert!(
        events
            .iter()
            .all(|event| event == "snapshot" || event == "stats"),
        "diagnostic probes must not mutate the pool book: {events:?}"
    );
}

#[tokio::test]
async fn bypass_fresh_draw_redraws_and_waits_for_a_new_address() {
    let upstream =
        spawn_app(AxumRouter::new().route("/v1/chat/completions", post(always_upstream))).await;
    let proxy = spawn_connect_proxy(upstream).await;
    let pool_state = Arc::new(SweepPool {
        lanes: Mutex::new(vec![lane(
            "lane-1",
            &format!("http://{proxy}"),
            "10.0.0.1",
            "10.0.0.0/24",
        )]),
        redraw_to: Mutex::new(Some("10.9.9.9".into())),
        ..SweepPool::default()
    });
    let pool_addr = spawn_pool(pool_state.clone()).await;
    let cfg = Config {
        data_root: scratch("sweep-fresh").to_string_lossy().into_owned(),
        providers: vec![ProviderConfig {
            name: "gate".into(),
            base_url: format!("http://{upstream}/v1"),
            models: vec!["gate-test".into()],
            transport: "gate".into(),
            ..ProviderConfig::default()
        }],
        ..Config::default()
    };
    let router = router_for(cfg, &format!("http://{pool_addr}"));

    router
        .bypass_start(BypassOptions {
            fresh: 1,
            model: "gate-test".into(),
            all_params: false,
            base_only: true,
            current_only: false,
        })
        .expect("fresh sweep starts");
    let state = tokio::time::timeout(Duration::from_secs(30), router.bypass_wait())
        .await
        .expect("fresh sweep finishes");
    assert!(state.error.is_none(), "{:?}", state.error);
    assert_eq!(state.lanes.len(), 1);
    assert_eq!(state.lanes[0].ip, "10.9.9.9");
    assert_eq!(state.rows.len(), 1);
    assert_eq!(state.rows[0].variant, "current");
    assert_eq!(state.rows[0].results[0].status, 200);
    let events = pool_state.events.lock().unwrap().clone();
    assert!(events.iter().any(|event| event == "redraw"), "{events:?}");
    assert!(
        events
            .iter()
            .all(|event| event == "snapshot" || event == "stats" || event == "redraw"),
        "a fresh draw may redraw but must not acquire/mark/release: {events:?}"
    );
}
