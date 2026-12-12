//! Bypass run/apply/reset through the panel UI API on a live stand.
//!
//! Mock gate upstream + fake wrouter pool, no live ports: the sweep must come
//! back with lane state, an adopted variant must persist to
//! `<data_root>/bypass_override.json`, and reset must remove it.

use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router as AxumRouter;
use http::{Request, StatusCode as HttpStatus};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Value};
use tokio::net::TcpListener;

use rr_gate::transport::PlainTcp;
use rr_gate::GateClient;
use rr_gateway::ledger::MemoryLedger;
use rr_gateway::{Config, Gateway, NoopLedger, PoolClient, ProviderConfig, Router};

const UI_TOKEN: &str = "ui-secret";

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

async fn upstream_chat(_headers: HeaderMap) -> Response {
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
    axum::Json(json!({
        "epoch": 1,
        "enabled": true,
        "state": "running",
        "size": lanes.len(),
        "up": lanes.len(),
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
    (StatusCode::CONFLICT, "bypass sweep must not mutate lanes").into_response()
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

async fn ui_action(addr: SocketAddr, action: Value) -> Value {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}/api/v1/ui/actions"))
        .header(http::header::AUTHORIZATION, format!("Bearer {UI_TOKEN}"))
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(action.to_string())))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), HttpStatus::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

fn scratch() -> std::path::PathBuf {
    let root = std::path::PathBuf::from("D:/OMP_TMP/rr-gatewayfull/bypass-ui");
    std::fs::create_dir_all(&root).unwrap();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let dir = root.join(format!("{}-{nanos}", std::process::id()));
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

#[tokio::test]
async fn bypass_run_apply_reset_round_trip_through_the_ui_api() {
    let upstream =
        spawn_app(AxumRouter::new().route("/v1/chat/completions", post(upstream_chat))).await;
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
    let pool_addr = spawn_app(
        AxumRouter::new()
            .route("/api/v2/pool/snapshot", get(pool_snapshot))
            .route("/api/v1/pool/stats", get(pool_stats))
            .route("/api/v1/pool/redraw", post(pool_redraw))
            .route("/api/v1/pool/acquire", post(pool_mutation))
            .route("/api/v1/pool/release", post(pool_mutation))
            .route("/api/v2/pool/mark", post(pool_mutation))
            .with_state(pool_state.clone()),
    )
    .await;
    let data_root = scratch();
    let cfg = Config {
        ui_token: Some(UI_TOKEN.into()),
        data_root: data_root.to_string_lossy().into_owned(),
        providers: vec![ProviderConfig {
            name: "gate".into(),
            base_url: format!("http://{upstream}/v1"),
            models: vec!["gate-test".into()],
            transport: "gate".into(),
            ..ProviderConfig::default()
        }],
        ..Config::default()
    };
    let router = Router::new(cfg.clone(), Arc::new(NoopLedger))
        .with_gate_client("gate", Arc::new(GateClient::new(Arc::new(PlainTcp))))
        .with_pool(PoolClient::new(format!("http://{pool_addr}"), None));
    let gateway = Gateway::new_with_router(cfg, Arc::new(MemoryLedger::new()), None, router);
    let ui = spawn_app(gateway.ui_app()).await;

    let started = ui_action(
        ui,
        json!({"action": "bypass_run", "fresh": 1, "model": "gate-test", "all_params": false}),
    )
    .await;
    assert_eq!(started["ok"], true, "{started}");
    assert_eq!(started["data"]["running"], true, "{started}");

    let deadline = std::time::Instant::now() + Duration::from_secs(90);
    let mut state = started;
    while state["data"]["running"] == true && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        state = ui_action(ui, json!({"action": "bypass_state"})).await;
    }
    assert_eq!(state["ok"], true, "{state}");
    assert_eq!(
        state["data"]["running"], false,
        "sweep did not finish: {state}"
    );
    assert_eq!(state["data"]["error"], "", "{state}");
    let lanes = state["data"]["lanes"].as_array().expect("lane state");
    assert_eq!(lanes.len(), 1, "{state}");
    assert_eq!(
        lanes[0]["proxy"],
        format!("http://{proxy}"),
        "the panel lane must name the swept egress: {state}"
    );
    assert_eq!(lanes[0]["status"], 200, "lane state is live: {state}");
    let rows = state["data"]["rows"].as_array().expect("rows");
    assert!(!rows.is_empty(), "sweep produced no variant rows: {state}");
    assert!(
        rows.iter().any(|row| row["id"] == "ua:1.19.4"),
        "panel row shape is missing the UA variant: {state}"
    );
    assert!(
        rows.iter().any(|row| row["public_ip"] == "10.9.9.9"),
        "the fresh draw's new address must reach the panel rows: {state}"
    );
    assert!(
        pool_state
            .events
            .lock()
            .unwrap()
            .iter()
            .all(|event| matches!(event.as_str(), "snapshot" | "stats" | "redraw")),
        "a diagnostic sweep must not acquire/mark/release: {:?}",
        pool_state.events.lock().unwrap()
    );

    let applied = ui_action(ui, json!({"action": "bypass_apply", "id": "ua:1.19.4"})).await;
    assert_eq!(applied["ok"], true, "{applied}");
    assert_eq!(applied["data"]["applied_id"], "ua:1.19.4", "{applied}");
    assert!(
        applied["data"]["active"]["ua"]
            .as_str()
            .unwrap_or_default()
            .contains("opencode/1.19.4"),
        "the live identity must carry the adopted UA: {applied}"
    );
    let file = data_root.join("bypass_override.json");
    let persisted: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    assert!(
        persisted["ua"]
            .as_str()
            .unwrap_or_default()
            .contains("opencode/1.19.4"),
        "apply must persist to {}: {persisted}",
        file.display()
    );

    let reset = ui_action(ui, json!({"action": "bypass_reset"})).await;
    assert_eq!(reset["ok"], true, "{reset}");
    assert_eq!(
        reset["data"]["active"]["ua"].as_str().unwrap_or_default(),
        rr_gate::OPENCODE_UA_2X,
        "reset must return to the built-in identity: {reset}"
    );
    assert!(!file.exists(), "reset must remove {}", file.display());
}
