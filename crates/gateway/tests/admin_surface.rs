//! Admin surface contract: a reload must refresh the live pool state, the
//! pool status must carry the newest completed requests from this process's
//! journal, and provider-scoped rotation must stay an explicit refusal on a
//! single shared pool.
//!
//! Only loopback ports are used; the pool and provider sides are local mocks.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::AUTHORIZATION;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router as AxumRouter;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rr_gateway::ledger::{Ledger, NoopLedger, RequestRecord, ResponseRecord, UpstreamRecord};
use rr_gateway::stream::Usage;
use rr_gateway::ui_api::{NewEgressEvent, UiAction};
use rr_gateway::{Config, Gateway, StoreLedger};
use serde_json::{json, Value};
use tokio::net::TcpListener;

const POOL_SIZE: usize = 2;
const POOL_UP: usize = 1;

#[derive(Default)]
struct FakePool {
    rotates: AtomicUsize,
    connects: AtomicUsize,
    disconnects: AtomicUsize,
    connect_server: std::sync::Mutex<String>,
}

async fn pool_status() -> Response {
    axum::Json(json!({
        "enabled": true,
        "state": "running",
        "size": POOL_SIZE,
        "up": POOL_UP,
        "unique_groups": 1,
    }))
    .into_response()
}

async fn pool_snapshot() -> Response {
    axum::Json(json!({
        "epoch": 1,
        "enabled": true,
        "state": "running",
        "size": POOL_SIZE,
        "up": POOL_UP,
        "unique_groups": 1,
        "lanes": [{
            "id": "lane-1",
            "proxy": "http://127.0.0.1:28001",
            "public_ip": "10.0.0.1",
            "group64": "10.0.0.0/64",
            "state": "up",
            "score": 1.0,
            "last_ok_ms": 7,
            "last_error": null
        }]
    }))
    .into_response()
}

async fn pool_stats() -> Response {
    axum::Json(json!({
        "acquire_ok": 9,
        "acquire_fail": 1,
        "rotate_total": 3,
        "backends": [{"id": "lane-1", "requests": 42}]
    }))
    .into_response()
}

async fn pool_rotate(State(pool): State<Arc<FakePool>>) -> Response {
    pool.rotates.fetch_add(1, Ordering::SeqCst);
    axum::Json(json!({"rotated": true})).into_response()
}

async fn pool_connect(State(pool): State<Arc<FakePool>>, body: Bytes) -> Response {
    let server = serde_json::from_slice::<Value>(&body)
        .ok()
        .and_then(|value| {
            value
                .get("server")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_default();
    *pool.connect_server.lock().unwrap() = server;
    pool.connects.fetch_add(1, Ordering::SeqCst);
    axum::Json(json!({"status": "connected"})).into_response()
}

async fn pool_disconnect(State(pool): State<Arc<FakePool>>) -> Response {
    pool.disconnects.fetch_add(1, Ordering::SeqCst);
    axum::Json(json!({"status": "disconnected"})).into_response()
}

async fn deepai_exchange() -> Response {
    axum::Json(json!({"api_key": "sk-deepai-loopback", "username": "tester"})).into_response()
}

async fn spawn(app: AxumRouter) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

async fn spawn_pool(pool: Arc<FakePool>) -> SocketAddr {
    spawn(
        AxumRouter::new()
            .route("/api/v1/pool", get(pool_status))
            .route("/api/v1/pool/stats", get(pool_stats))
            .route("/api/v1/pool/rotate", post(pool_rotate))
            .route("/api/v1/connect", post(pool_connect))
            .route("/api/v1/disconnect", post(pool_disconnect))
            .route("/api/v2/pool/snapshot", get(pool_snapshot))
            .with_state(pool),
    )
    .await
}

async fn call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
) -> (StatusCode, Bytes) {
    call_json(addr, method, path, token, None).await
}

async fn call_json(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    payload: Option<Value>,
) -> (StatusCode, Bytes) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"));
    if let Some(token) = token {
        builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = match payload {
        Some(payload) => {
            builder = builder.header("content-type", "application/json");
            Bytes::from(payload.to_string())
        }
        None => Bytes::new(),
    };
    let resp = tokio::time::timeout(
        Duration::from_secs(20),
        client.request(builder.body(Full::new(body)).unwrap()),
    )
    .await
    .expect("request timed out")
    .expect("request failed");
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, body)
}

fn value(body: &Bytes) -> Value {
    serde_json::from_slice(body).expect("response is JSON")
}

/// Record one completed journal turn: request -> upstream -> response, plus
/// usage for a 2xx (a non-2xx flushes at the response level).
fn record_turn(store: &StoreLedger, n: u32, proxy: Option<&str>, status: u16) {
    let id = format!("rid-{n:02}");
    store.request(RequestRecord {
        id: id.clone(),
        rid: Some(id.clone()),
        method: "POST".into(),
        path: "/v1/chat/completions".into(),
        model: "journal-model".into(),
        stream: false,
        body: Bytes::from_static(br#"{"model":"journal-model"}"#),
    });
    store.upstream(
        &id,
        UpstreamRecord {
            provider: "journal-provider".into(),
            url: "http://upstream.invalid/v1/chat/completions".into(),
            model: "journal-model".into(),
            attempt: 0,
            headers: vec![("authorization".into(), "Bearer sk-header-secret".into())],
            body: Bytes::from_static(br#"{"model":"journal-model"}"#),
            proxy: proxy.map(str::to_string),
            ..Default::default()
        },
    );
    store.response(
        &id,
        ResponseRecord {
            status,
            headers: vec![("set-cookie".into(), "session=secret-cookie".into())],
            streamed: false,
            body: if status == 200 {
                Bytes::from_static(br#"{"usage":{"prompt_tokens":10,"completion_tokens":4}}"#)
            } else {
                Bytes::from_static(br#"{"error":{"message":"free usage limit"}}"#)
            },
        },
    );
    if status == 200 {
        store.usage(
            &id,
            &Usage {
                prompt_tokens: 10,
                completion_tokens: 4,
                total_tokens: 14,
                ..Default::default()
            },
        );
    }
}

#[tokio::test]
async fn reload_book_refreshes_live_pool_state_and_reports_up_lanes() {
    let pool = Arc::new(FakePool::default());
    let pool_addr = spawn_pool(pool).await;
    let gw = Gateway::new(
        Config {
            pool_url: Some(format!("http://{pool_addr}")),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    );
    let addr = spawn(gw.app()).await;
    assert_eq!(gw.snapshot().pool.up, 0, "the cached view starts empty");

    let (status, body) = call(addr, "POST", "/admin/reload-book", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    assert_eq!(doc["reloaded"], true);
    assert_eq!(doc["lanes"], POOL_UP);

    let snap = gw.snapshot();
    assert_eq!(snap.pool.up, POOL_UP, "the refresh updates the cached view");
    assert_eq!(snap.pool.total, POOL_SIZE);
    assert_eq!(snap.pool.lanes.len(), 1);
}

#[tokio::test]
async fn reload_book_failure_is_a_structured_502() {
    let gw = Gateway::new(
        Config {
            pool_url: Some("http://127.0.0.1:1".into()),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    );
    let addr = spawn(gw.app()).await;

    let (status, body) = call(addr, "POST", "/admin/reload-book", None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let doc = value(&body);
    assert_eq!(doc["error"]["code"], "upstream_error");
    assert!(
        doc["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("pool refresh failed"),
        "{doc}"
    );
    assert!(doc["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .contains("127.0.0.1:1"));
    assert!(
        gw.snapshot()
            .unavailable
            .iter()
            .any(|line| line.contains("pool refresh failed")),
        "a failed refresh is recorded as pool degradation, not a fake success"
    );
}

#[tokio::test]
async fn no_pool_is_honest_and_still_reports_the_journal() {
    let store = Arc::new(StoreLedger::open_in_memory().unwrap());
    record_turn(&store, 1, None, 200);
    let gw = Gateway::new_with_store(Config::default(), store.clone(), Some(store.clone()));
    let addr = spawn(gw.app()).await;

    let (status, body) = call(addr, "POST", "/admin/reload-book", None).await;
    assert_eq!(status, StatusCode::OK);
    let doc = value(&body);
    assert_eq!(doc["reloaded"], false);
    assert!(doc["lanes"].is_null());
    assert!(
        doc["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("no pool"),
        "{doc}"
    );

    let (status, body) = call(addr, "GET", "/admin/pool", None).await;
    assert_eq!(status, StatusCode::OK);
    let doc = value(&body);
    assert!(doc["pool"].is_null());
    assert_eq!(doc["recent_calls"].as_array().unwrap().len(), 1);
    assert_eq!(doc["recent_calls"][0]["rid"], "rid-01");

    let (status, body) = call(addr, "POST", "/admin/pool/rotate", None).await;
    assert_eq!(status, StatusCode::OK);
    let doc = value(&body);
    assert_eq!(doc["rotated"], false);
    assert_eq!(doc["provider"], "");
}

#[tokio::test]
async fn admin_pool_recent_calls_are_newest_first_bounded_and_redacted() {
    let pool = Arc::new(FakePool::default());
    let pool_addr = spawn_pool(pool).await;
    let store = Arc::new(StoreLedger::open_in_memory().unwrap());
    for n in 1..=45 {
        let (proxy, status) = if n == 45 {
            (
                Some("http://user:pass@10.0.0.1:8080?token=sk-proxy-secret"),
                429,
            )
        } else {
            (None, 200)
        };
        record_turn(&store, n, proxy, status);
    }
    let gw = Gateway::new_with_store(
        Config {
            pool_url: Some(format!("http://{pool_addr}")),
            ..Default::default()
        },
        store.clone(),
        Some(store.clone()),
    );
    let addr = spawn(gw.app()).await;

    let (status, body) = call(addr, "GET", "/admin/pool", None).await;
    assert_eq!(status, StatusCode::OK);
    let text = String::from_utf8_lossy(&body);
    assert!(!text.contains("sk-header-secret"), "credential leaked");
    assert!(!text.contains("sk-proxy-secret"), "credential leaked");
    assert!(!text.contains("pass@"), "proxy userinfo leaked");
    assert!(!text.contains("secret-cookie"), "response header leaked");

    let doc = value(&body);
    assert_eq!(doc["pool"]["enabled"], true);
    let calls = doc["recent_calls"].as_array().unwrap();
    assert_eq!(calls.len(), 40, "bounded to the newest 40");
    assert_eq!(calls[0]["rid"], "rid-45", "newest first");
    assert_eq!(calls[39]["rid"], "rid-06", "oldest row in the window");
    for field in [
        "id",
        "rid",
        "ts",
        "model",
        "provider",
        "status",
        "http_status",
        "duration_ms",
        "proxy",
        "error",
        "prompt_tokens",
        "completion_tokens",
    ] {
        assert!(calls[0].get(field).is_some(), "missing field {field}");
    }
    assert_eq!(calls[0]["status"], "error");
    assert_eq!(calls[0]["http_status"], 429);
    assert!(calls[0]["error"]
        .as_str()
        .unwrap_or_default()
        .contains("free usage limit"));
    assert_eq!(calls[1]["status"], "ok");
    assert_eq!(calls[1]["http_status"], 200);
    assert_eq!(calls[1]["prompt_tokens"], 10);
    assert_eq!(calls[1]["completion_tokens"], 4);
    assert!(!calls[1]["ts"].as_str().unwrap_or_default().is_empty());
}

#[tokio::test]
async fn provider_scoped_rotate_is_an_explicit_refusal_and_touches_nothing() {
    let pool = Arc::new(FakePool::default());
    let pool_addr = spawn_pool(pool.clone()).await;
    let gw = Gateway::new(
        Config {
            pool_url: Some(format!("http://{pool_addr}")),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    );
    let addr = spawn(gw.app()).await;

    let (status, body) = call(addr, "POST", "/admin/pool/rotate?provider=opencode", None).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    let doc = value(&body);
    assert_eq!(doc["error"]["code"], "not_implemented");
    assert!(
        doc["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("single shared egress"),
        "{doc}"
    );
    assert_eq!(
        pool.rotates.load(Ordering::SeqCst),
        0,
        "a refused provider-scoped rotate must not rotate the shared pool"
    );

    let (status, body) = call(addr, "POST", "/admin/pool/rotate", None).await;
    assert_eq!(status, StatusCode::OK);
    let doc = value(&body);
    assert_eq!(doc["rotated"], true);
    assert_eq!(doc["provider"], "");
    assert_eq!(pool.rotates.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn static_lane_config_is_not_reported_as_a_live_pool() {
    let gw = Gateway::new(
        Config {
            pool_static: vec!["a|127.0.0.1:28001|127.0.0.1:28002".into()],
            ..Default::default()
        },
        Arc::new(NoopLedger),
    );
    let addr = spawn(gw.app()).await;

    let (status, body) = call(addr, "POST", "/admin/reload-book", None).await;
    assert_eq!(status, StatusCode::OK);
    let doc = value(&body);
    assert_eq!(doc["reloaded"], false);
    assert!(doc["lanes"].is_null());
    assert!(
        doc["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("static lane"),
        "{doc}"
    );

    let (_, body) = call(addr, "GET", "/admin/pool", None).await;
    let doc = value(&body);
    assert!(doc["pool"].is_null());
    assert!(
        doc["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("static lane"),
        "{doc}"
    );
}

#[tokio::test]
async fn admin_surface_requires_the_admin_token_before_any_handler() {
    let gw = Gateway::new(
        Config {
            admin_token: Some("admin-secret".into()),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    );
    let addr = spawn(gw.app()).await;

    // Every new admin route shares the guard, including the stable 501s: an
    // unauthenticated caller cannot map which subsystems exist.
    for (method, path) in [
        ("GET", "/admin/status"),
        ("GET", "/admin/stats"),
        ("GET", "/admin/health"),
        ("POST", "/admin/health/test"),
        ("GET", "/admin/usage"),
        ("GET", "/admin/daily"),
        ("GET", "/admin/requests"),
        ("GET", "/admin/proxies"),
        ("GET", "/admin/config"),
        ("POST", "/admin/reload"),
        ("GET", "/admin/modules"),
        ("POST", "/admin/actions/chat.complete"),
        ("POST", "/admin/deepai/login"),
        // Bypass sweep semantics are peer-owned; only the shared guard is
        // pinned here, before any sweep state is read or started.
        ("GET", "/admin/bypass"),
        ("POST", "/admin/bypass/run"),
        ("POST", "/admin/bypass/apply"),
        ("POST", "/admin/bypass/reset"),
    ] {
        let (status, body) = call(addr, method, path, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        assert_eq!(value(&body)["error"]["code"], "unauthorized", "{path}");
    }

    let (status, body) = call(addr, "GET", "/admin/status", Some("wrong")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(value(&body)["error"]["code"], "forbidden");

    let (status, body) = call(addr, "GET", "/admin/status", Some("admin-secret")).await;
    assert_eq!(status, StatusCode::OK);
    let doc = value(&body);
    assert_eq!(doc["daemon"], "arouter");
    assert!(doc["version"]
        .as_str()
        .is_some_and(|version| !version.is_empty()));
    assert_eq!(doc["admin_configured"], true);
}

#[tokio::test]
async fn admin_reads_report_live_journal_shapes_and_refuse_missing_stores() {
    let store = Arc::new(StoreLedger::open_in_memory().unwrap());
    record_turn(&store, 1, None, 200);
    record_turn(&store, 2, None, 429);
    let gw = Gateway::new_with_store(Config::default(), store.clone(), Some(store.clone()));
    gw.record_egress_event(NewEgressEvent {
        kind: "proxy_test".into(),
        proxy: "http://user:pass@127.0.0.1:8080".into(),
        ip: "198.51.100.4".into(),
        provider: "journal-provider".into(),
        status: 200,
        ok: Some(true),
        message: "connect ok".into(),
        latency_ms: Some(21),
    });
    let addr = spawn(gw.app()).await;

    let (status, body) = call(addr, "GET", "/admin/stats", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(value(&body)["requests_total"], 2);

    let (status, body) = call(addr, "GET", "/admin/health", None).await;
    assert_eq!(status, StatusCode::OK);
    let doc = value(&body);
    assert_eq!(doc["ok"], true);
    assert_eq!(doc["daemon"], "arouter");
    assert_eq!(doc["module_api"]["available"], false);
    assert!(doc["module_api"]["detail"]
        .as_str()
        .unwrap_or_default()
        .contains("not ported"));

    let (status, body) = call(addr, "GET", "/admin/usage?days=90", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    assert_eq!(doc["days"], 90);
    assert_eq!(doc["totals"]["requests"], 2);

    let (status, body) = call(addr, "GET", "/admin/daily?days=90", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    assert_eq!(doc["available"], true);
    assert_eq!(doc["requests"], 2);

    let (status, body) = call(addr, "GET", "/admin/requests?limit=10", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    let rows = doc["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["rid"], "rid-02");
    assert_eq!(rows[1]["rid"], "rid-01");
    assert!(
        !String::from_utf8_lossy(&body).contains("sk-header-secret"),
        "request journal leaked an upstream credential: {}",
        String::from_utf8_lossy(&body)
    );

    let id = rows[0]["id"].as_i64().unwrap();
    let (status, body) = call(addr, "GET", &format!("/admin/requests/{id}"), None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(value(&body)["rid"], "rid-02");

    let (status, body) = call(addr, "GET", "/admin/requests/999999", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(value(&body)["error"]["code"], "not_found");

    let (status, body) = call(addr, "GET", "/admin/proxies?limit=10", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    assert_eq!(doc["count"], 1);
    assert_eq!(doc["rows"][0]["kind"], "proxy_test");
    assert!(
        !String::from_utf8_lossy(&body).contains("pass@"),
        "proxy userinfo leaked: {}",
        String::from_utf8_lossy(&body)
    );

    let (status, body) = call(addr, "GET", "/admin/usage?days=30", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(value(&body)["error"]["code"], "bad_days");

    let (status, body) = call(addr, "GET", "/admin/config", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(value(&body)["error"]["code"], "config_unavailable");

    // A gateway without a SQLite ledger refuses journal reads with a stable
    // 503; an empty 200 would look like a healthy, quiet process.
    let bare = Gateway::new(Config::default(), Arc::new(NoopLedger));
    let bare_addr = spawn(bare.app()).await;
    for path in [
        "/admin/requests",
        "/admin/usage",
        "/admin/daily",
        "/admin/proxies",
    ] {
        let (status, body) = call(bare_addr, "GET", path, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(value(&body)["error"]["code"], "store_unavailable", "{path}");
    }
}

#[tokio::test]
async fn removed_admin_subsystems_are_structured_501s() {
    // The four `/admin/bypass*` routes belong to the bypass-sweep subsystem
    // (`bypass_sweep.rs` and its own tests); this suite does not pin their
    // sweep semantics, only the admin guard they share.
    let gw = Gateway::new(Config::default(), Arc::new(NoopLedger));
    let addr = spawn(gw.app()).await;
    let cases: &[(&str, &str, &str, &str)] = &[
        (
            "POST",
            "/admin/reload",
            "config_reload_unavailable",
            "hot-reload",
        ),
        (
            "GET",
            "/admin/modules",
            "module_api_unavailable",
            "hub registration",
        ),
        (
            "POST",
            "/admin/modules/demo/start",
            "module_api_unavailable",
            "action mux",
        ),
        (
            "POST",
            "/admin/actions/chat.complete",
            "module_api_unavailable",
            "action mux",
        ),
        (
            "POST",
            "/admin/opencode/config-merge",
            "opencode_config_merge_unavailable",
            "external agent",
        ),
    ];
    for (method, path, code, needle) in cases {
        let (status, body) = call(addr, method, path, None).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{path}");
        let doc = value(&body);
        assert_eq!(doc["error"]["code"], *code, "{path}: {doc}");
        let message = doc["error"]["message"].as_str().unwrap_or_default();
        assert!(!message.is_empty(), "{path} has no message");
        assert!(
            message.to_lowercase().contains(&needle.to_lowercase()),
            "{path}: {message}"
        );
    }
}

fn scratch_root(label: &str) -> String {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let path = std::env::temp_dir()
        .join(format!(
            "rr-gateway-admin-{label}-{}-{stamp}",
            std::process::id()
        ))
        .display()
        .to_string();
    std::fs::create_dir_all(&path).expect("scratch root");
    path
}

#[tokio::test]
async fn admin_proxy_control_forwards_to_wrouter_and_the_ui_action_shares_it() {
    let pool = Arc::new(FakePool::default());
    let pool_addr = spawn_pool(pool.clone()).await;
    let gw = Arc::new(Gateway::new(
        Config {
            pool_url: Some(format!("http://{pool_addr}")),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    ));
    let addr = spawn(gw.app()).await;

    let (status, body) = call_json(
        addr,
        "POST",
        "/admin/proxy/connect",
        None,
        Some(json!({"server": "node-7"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    assert_eq!(doc["ok"], true);
    assert_eq!(doc["data"]["status"], "connected");
    assert_eq!(pool.connects.load(Ordering::SeqCst), 1);
    assert_eq!(*pool.connect_server.lock().unwrap(), "node-7");

    // The panel uses the same handler through the UI action table.
    let result = gw
        .run_action(UiAction::ProxyConnect {
            server: "node-8".into(),
        })
        .await;
    assert!(result.ok, "{result:?}");
    assert_eq!(result.data["status"], "connected");
    assert_eq!(pool.connects.load(Ordering::SeqCst), 2);
    assert_eq!(*pool.connect_server.lock().unwrap(), "node-8");

    let (status, body) = call(addr, "POST", "/admin/proxy/disconnect", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(value(&body)["data"]["status"], "disconnected");
    assert_eq!(pool.disconnects.load(Ordering::SeqCst), 1);
    let result = gw.run_action(UiAction::ProxyDisconnect).await;
    assert!(result.ok, "{result:?}");
    assert_eq!(pool.disconnects.load(Ordering::SeqCst), 2);

    // No pool is a stated refusal, not a 501 subsystem stub.
    let bare = Gateway::new(Config::default(), Arc::new(NoopLedger));
    let result = bare
        .run_action(UiAction::ProxyConnect {
            server: String::new(),
        })
        .await;
    assert!(!result.ok);
    assert!(result.message.contains("configured pool API"));
}

#[tokio::test]
async fn admin_deepai_login_mints_through_a_loopback_exchange() {
    let exchange_addr = spawn(AxumRouter::new().route("/exchange", post(deepai_exchange))).await;
    let data_root = scratch_root("admin-deepai");
    let gw = Arc::new(Gateway::new(
        Config {
            data_root: data_root.clone(),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    ));
    let exchange_url = format!("http://{exchange_addr}/exchange");
    gw.set_deepai_mint(move || {
        let exchange = exchange_url.clone();
        let open = move |auth_url: &str| -> Result<(), String> {
            let state = auth_url
                .split("state=")
                .nth(1)
                .and_then(|rest| rest.split('&').next())
                .ok_or_else(|| "auth url has no state".to_string())?
                .to_string();
            let port: u16 = auth_url
                .split("port=")
                .nth(1)
                .and_then(|rest| rest.split('&').next())
                .ok_or_else(|| "auth url has no port".to_string())?
                .parse()
                .map_err(|err| format!("auth port: {err}"))?;
            std::thread::spawn(move || {
                use std::io::{Read, Write};
                if let Ok(mut socket) = std::net::TcpStream::connect(("127.0.0.1", port)) {
                    let request = format!(
                        "GET /auth-callback?code=loopback-code&state={state} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(request.as_bytes());
                    let mut sink = [0u8; 256];
                    let _ = socket.read(&mut sink);
                }
            });
            Ok(())
        };
        rr_gateway::deepai::login_with_exchange(&open, &exchange)
    });
    let addr = spawn(gw.app()).await;
    let (status, body) = call_json(
        addr,
        "POST",
        "/admin/deepai/login",
        None,
        Some(json!({"provider": "deepai-code"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    assert_eq!(doc["ok"], true);
    assert_eq!(doc["data"]["provider"], "deepai-code");
    let provider = gw.router.provider("deepai-code").expect("provider minted");
    assert!(
        provider
            .api_keys
            .iter()
            .any(|key| key == "sk-deepai-loopback"),
        "minted key must be appended: {:?}",
        provider.api_keys
    );
    let _ = std::fs::remove_dir_all(data_root);
}

#[tokio::test]
async fn admin_health_probe_and_rotate_aliases_share_the_single_pool() {
    let pool = Arc::new(FakePool::default());
    let pool_addr = spawn_pool(pool.clone()).await;
    let gw = Gateway::new(
        Config {
            pool_url: Some(format!("http://{pool_addr}")),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    );
    let addr = spawn(gw.app()).await;

    // No providers configured: the sweep is a successful empty one, not a
    // fabricated healthy row.
    let (status, body) = call(addr, "POST", "/admin/health/test", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc = value(&body);
    assert_eq!(doc["count"], 0);
    assert_eq!(doc["rows"].as_array().unwrap().len(), 0);

    let (status, body) = call(addr, "POST", "/admin/rotate", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(value(&body)["rotated"], true);
    assert_eq!(pool.rotates.load(Ordering::SeqCst), 1);

    let (status, body) = call(addr, "POST", "/admin/proxy/rotate", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(value(&body)["rotated"], true);
    assert_eq!(pool.rotates.load(Ordering::SeqCst), 2);

    let (status, body) = call(addr, "POST", "/admin/proxy/rotate?provider=opencode", None).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(value(&body)["error"]["code"], "not_implemented");
    assert_eq!(
        pool.rotates.load(Ordering::SeqCst),
        2,
        "a provider-scoped refusal must not rotate the shared pool"
    );
}

#[tokio::test]
async fn reload_book_action_refreshes_the_pool_and_is_honest_without_one() {
    let pool = Arc::new(FakePool::default());
    let pool_addr = spawn_pool(pool).await;
    let gw = Gateway::new(
        Config {
            pool_url: Some(format!("http://{pool_addr}")),
            ..Default::default()
        },
        Arc::new(NoopLedger),
    );
    assert_eq!(gw.snapshot().pool.up, 0, "the cached view starts empty");
    assert!(
        !gw.snapshot()
            .unavailable
            .iter()
            .any(|line| line.starts_with("book:")),
        "a live pool makes ReloadBook reachable from the panel"
    );

    let result = gw.run_action(UiAction::ReloadBook).await;
    assert!(result.ok, "{result:?}");
    assert_eq!(result.data["reloaded"], true);
    assert_eq!(result.data["lanes"], POOL_UP);
    assert_eq!(
        gw.snapshot().pool.up,
        POOL_UP,
        "the action updates the cached panel view"
    );

    // No pool is a state, not an error toast: the action carries the same
    // honest detail the admin route reports.
    let bare = Gateway::new(Config::default(), Arc::new(NoopLedger));
    let result = bare.run_action(UiAction::ReloadBook).await;
    assert!(result.ok, "{result:?}");
    assert_eq!(result.data["reloaded"], false);
    assert!(result.data["lanes"].is_null());
    assert!(
        result.data["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("no pool"),
        "{result:?}"
    );
    assert!(
        bare.snapshot()
            .unavailable
            .iter()
            .any(|line| line.starts_with("book:")),
        "without a live pool the panel disables the button with a reason"
    );
}
