//! End-to-end stand: real mock provider, real router, real gateway, real
//! HTTP. Only the ports are ephemeral (29000-29999 per docs/PORTS.md).

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{HeaderMap, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rr_gateway::ledger::MemoryLedger;
use rr_gateway::mock;
use rr_gateway::{Config, Gateway, ProviderConfig};
use serde_json::{json, Value};
use tokio::net::TcpListener;

static NEXT_PORT: AtomicU16 = AtomicU16::new(29000);

async fn spawn(app: Router) -> SocketAddr {
    for _ in 0..200 {
        let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        if port >= 30000 {
            NEXT_PORT.store(29000, Ordering::Relaxed);
            continue;
        }
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)).await {
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            return addr;
        }
    }
    panic!("no free test port in 29000-29999");
}

struct Stand {
    gateway: SocketAddr,
    ui: SocketAddr,
    ledger: Arc<MemoryLedger>,
}

async fn stand() -> Stand {
    let mock_addr = spawn(mock::mock_app()).await;
    let cfg = Config {
        listen: None,
        admin_token: None,
        ui_token: Some(UI_TOKEN.into()),
        api_keys: Vec::new(),
        virtual_keys: Vec::new(),
        control: Default::default(),
        ui_listen: None,
        data_root: "D:/OMP_TMP/rr-gateway-test".into(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{mock_addr}/v1"),
            models: [
                "mock-text",
                "mock-tools",
                "mock-split",
                "mock-invent",
                "mock-reasoning",
                "mock-empty",
                "mock-redirect",
                "mock-429",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect(),
            api_keys: Vec::new(),
            transport: "direct".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        mock: false,
        mock_listen: None,
        ledger: String::new(),
        pool_url: None,
        pool_token: None,
        prices: Default::default(),
        pool_static: Vec::new(),
        ..Default::default()
    };
    let ledger = Arc::new(MemoryLedger::new());
    let gateway = Gateway::new(cfg, ledger.clone());
    let gateway_addr = spawn(gateway.app()).await;
    let ui_addr = spawn(gateway.ui_app()).await;
    Stand {
        gateway: gateway_addr,
        ui: ui_addr,
        ledger,
    }
}

const UI_TOKEN: &str = "ui-secret";

async fn ui_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Bytes) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"));
    if let Some(token) = token {
        builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = match body {
        Some(value) => {
            builder = builder.header(CONTENT_TYPE, "application/json");
            Full::new(Bytes::from(value.to_string()))
        }
        None => Full::new(Bytes::new()),
    };
    let resp = client.request(builder.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, bytes)
}

async fn post(addr: SocketAddr, body: Value) -> (StatusCode, Bytes) {
    post_path(addr, "/v1/chat/completions", body).await
}

async fn post_path(addr: SocketAddr, path: &str, body: Value) -> (StatusCode, Bytes) {
    post_path_auth(addr, path, body, None, None).await
}

async fn post_path_auth(
    addr: SocketAddr,
    path: &str,
    body: Value,
    token: Option<&str>,
    request_id: Option<&str>,
) -> (StatusCode, Bytes) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}{path}"))
        .header(CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(id) = request_id {
        builder = builder.header("x-request-id", id);
    }
    let req = builder
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

async fn post_path_auth_headers(
    addr: SocketAddr,
    path: &str,
    body: Value,
    token: Option<&str>,
    request_id: Option<&str>,
) -> (StatusCode, HeaderMap, Bytes) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}{path}"))
        .header(CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(id) = request_id {
        builder = builder.header("x-request-id", id);
    }
    let req = builder
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, bytes)
}

async fn post_path_headers(
    addr: SocketAddr,
    path: &str,
    body: Value,
) -> (StatusCode, HeaderMap, Bytes) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}{path}"))
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, bytes)
}

async fn stand_with_control(requests_per_day: u64, idempotency_ttl_seconds: u64) -> SocketAddr {
    let mock_addr = spawn(mock::mock_app()).await;
    let cfg = Config {
        listen: None,
        admin_token: None,
        ui_token: None,
        api_keys: Vec::new(),
        virtual_keys: vec![rr_gateway::router::VirtualKeyConfig {
            name: "test".into(),
            secret: VIRTUAL_KEY.into(),
            models: vec!["mock-text".into()],
            requests_per_day: Some(requests_per_day),
            tokens_per_day: None,
            max_concurrency: None,
            budget_cents: 0,
        }],
        control: rr_gateway::router::ControlConfig {
            idempotency_ttl_seconds,
            ..Default::default()
        },
        ui_listen: None,
        data_root: "D:/OMP_TMP/rr-gateway-control-test".into(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{mock_addr}/v1"),
            models: vec!["mock-text".into(), "mock-tools".into()],
            api_keys: Vec::new(),
            transport: "direct".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        mock: false,
        mock_listen: None,
        ledger: String::new(),
        pool_url: None,
        pool_token: None,
        prices: Default::default(),
        pool_static: Vec::new(),
        ..Default::default()
    };
    let gateway = Gateway::new(cfg, Arc::new(MemoryLedger::new()));
    spawn(gateway.app()).await
}

const VIRTUAL_KEY: &str = "sk-test-control";

fn sse_events(bytes: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(bytes);
    text.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(str::to_string)
        .collect()
}

/// Concatenate the arguments of every tool-call delta, as an OpenAI client
/// does, and parse the result as one JSON document.
fn assembled_arguments(events: &[String]) -> String {
    let mut args = String::new();
    for event in events {
        let Ok(v) = serde_json::from_str::<Value>(event) else {
            continue;
        };
        let Some(choices) = v.get("choices").and_then(Value::as_array) else {
            continue;
        };
        for choice in choices {
            let Some(calls) = choice
                .get("delta")
                .and_then(|d| d.get("tool_calls"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            for call in calls {
                if let Some(a) = call
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                {
                    args.push_str(a);
                }
            }
        }
    }
    args
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn virtual_key_auth_quota_and_idempotent_replay() {
    let gateway = stand_with_control(1, 60).await;
    let body = json!({
        "model": "mock-text",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": false
    });

    let (status, _) =
        post_path_auth(gateway, "/v1/chat/completions", body.clone(), None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = post_path_auth(
        gateway,
        "/v1/chat/completions",
        body.clone(),
        Some("sk-wrong"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, first) = post_path_auth(
        gateway,
        "/v1/chat/completions",
        body.clone(),
        Some(VIRTUAL_KEY),
        Some("idem-1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Same idempotency key + same body is a replay and must not consume the
    // single daily request a second time.
    let (status, replay_headers, replay) = post_path_auth_headers(
        gateway,
        "/v1/chat/completions",
        body.clone(),
        Some(VIRTUAL_KEY),
        Some("idem-1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first, replay);
    assert_eq!(
        replay_headers
            .get("x-airouter-idempotent")
            .and_then(|v| v.to_str().ok()),
        Some("replay")
    );
    assert_eq!(
        replay_headers
            .get("x-idempotent-replay")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    // A different idempotency key is a fresh request; the daily budget is
    // already spent, so the control plane refuses it with 429.
    let (status, _) = post_path_auth(
        gateway,
        "/v1/chat/completions",
        body.clone(),
        Some(VIRTUAL_KEY),
        Some("idem-2"),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);

    // A model outside the key allowlist is a 403 before quota admission.
    let (status, _) = post_path_auth(
        gateway,
        "/v1/chat/completions",
        json!({"model": "mock-tools", "messages": [], "stream": false}),
        Some(VIRTUAL_KEY),
        Some("idem-3"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responses_api_non_stream_and_stream() {
    let stand = stand().await;

    let (status, body) = post_path(
        stand.gateway,
        "/v1/responses",
        json!({"model": "mock-text", "input": "say hi", "stream": false}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["object"], "response");
    assert_eq!(doc["status"], "completed");
    assert_eq!(doc["output"][0]["type"], "message");
    assert!(doc["output"][0]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("MOCK_OK"));

    let (status, body) = post_path(
        stand.gateway,
        "/v1/responses",
        json!({"model": "mock-text", "input": "say hi", "stream": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("event: response.created"), "{text}");
    assert!(text.contains("event: response.output_text.delta"), "{text}");
    assert!(text.contains("event: response.completed"), "{text}");
    assert!(text.contains("MOCK_OK"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_stream_text_and_four_level_ledger() {
    let s = stand().await;
    let (status, body) = post(
        s.gateway,
        json!({"model": "mock-text", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let v: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "MOCK_OK non-stream");

    let requests = s.ledger.requests();
    assert_eq!(requests.len(), 1);
    let id = &requests[0].id;
    assert!(!s.ledger.upstream_records(id).is_empty(), "upstream level");
    assert_eq!(s.ledger.responses(id).len(), 1, "response level");
    assert_eq!(s.ledger.usages(id).len(), 1, "usage level");
    assert_eq!(s.ledger.usages(id)[0].total_tokens, 15);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_stream_tool_call_is_relayed() {
    let s = stand().await;
    let (status, body) = post(
        s.gateway,
        json!({
            "model": "mock-tools",
            "messages": [{"role": "user", "content": "time"}],
            "tools": [{"type": "function", "function": {"name": "get_time", "parameters": {}}}],
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let v: Value = serde_json::from_slice(&body).unwrap();
    let call = &v["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(call["function"]["name"], "get_time");
    let args: Value =
        serde_json::from_str(call["function"]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(args["command"], "echo MOCK_OK");
    assert_eq!(v["choices"][0]["finish_reason"], "tool_calls");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_split_tool_name_is_joined_end_to_end() {
    let s = stand().await;
    let (status, body) = post(
        s.gateway,
        json!({
            "model": "mock-split",
            "stream": true,
            "messages": [{"role": "user", "content": "read"}],
            "tools": [{"type": "function", "function": {"name": "read_file", "parameters": {}}}],
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let events = sse_events(&body);
    let joined = events.join("|");
    assert!(joined.contains("\"name\":\"read_file\""), "{joined}");
    assert!(!joined.contains("\"name\":\"read\""), "{joined}");
    assert!(
        joined.contains("\"finish_reason\":\"tool_calls\""),
        "{joined}"
    );
    assert_eq!(events.last().unwrap(), "[DONE]");
    let args = assembled_arguments(&events);
    let parsed: Value = serde_json::from_str(&args).expect("assembled args");
    assert_eq!(parsed["command"], "echo MOCK_OK");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_undeclared_tool_is_refused() {
    let s = stand().await;
    let (status, body) = post(
        s.gateway,
        json!({
            "model": "mock-invent",
            "stream": true,
            "messages": [{"role": "user", "content": "go"}],
            "tools": [{"type": "function", "function": {"name": "allowed_tool", "parameters": {}}}],
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let events = sse_events(&body);
    let joined = events.join("|");
    assert!(!joined.contains("\"tool_calls\""), "{joined}");
    assert!(joined.contains("get_weather is not declared"), "{joined}");
    assert!(joined.contains("\"finish_reason\":\"stop\""), "{joined}");
    assert_eq!(events.last().unwrap(), "[DONE]");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streaming_upstream_429_keeps_the_real_status_and_retry_after() {
    let s = stand().await;
    let (status, headers, body) = post_path_headers(
        s.gateway,
        "/v1/chat/completions",
        json!({
            "model": "mock-429",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": true
        }),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        headers.get("retry-after").and_then(|v| v.to_str().ok()),
        Some("30")
    );
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert!(doc["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .contains("mock free usage limit"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_routes_require_admin_and_report_pool_honestly() {
    let s = stand().await;
    let (status, headers, body) =
        post_path_headers(s.gateway, "/admin/pool/rotate", json!({})).await;
    assert_eq!(status, StatusCode::OK, "open stand has no auth");
    let rotate: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(rotate["rotated"], false);
    let _ = headers;

    // Bypass is implemented; this stand has no gate provider, so a run is
    // rejected synchronously instead of starting a dead background job.
    let (status, body) = post_path(s.gateway, "/admin/bypass/run", json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert!(
        doc["message"]
            .as_str()
            .unwrap_or_default()
            .contains("no gate provider"),
        "{doc}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redirect_is_followed_with_the_post_body() {
    let s = stand().await;
    let (status, body) = post(
        s.gateway,
        json!({"model": "mock-redirect", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let v: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "MOCK_OK non-stream");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ui_api_authenticates_and_reports_real_stats() {
    let stand = stand().await;

    // Missing and wrong tokens are rejected; the listener is not open.
    let (status, _, _) = ui_request(stand.ui, "GET", "/api/v1/ui/snapshot", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, _) =
        ui_request(stand.ui, "GET", "/api/v1/ui/snapshot", Some("wrong"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // One real turn for the counters.
    let (status, _) = post(
        stand.gateway,
        json!({"model": "mock-text", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, body) =
        ui_request(stand.ui, "GET", "/api/v1/ui/snapshot", Some(UI_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK);
    let snap: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(snap["gateway"]["requests_total"], 1);
    assert_eq!(snap["gateway"]["tokens_in"], 10);
    assert_eq!(snap["gateway"]["tokens_out"], 5);
    assert_eq!(snap["gateway"]["active_requests"], 0);
    assert_eq!(snap["providers"][0]["name"], "mock");
    assert_eq!(snap["providers"][0]["requests"], 1);
    assert_eq!(snap["providers"][0]["errors"], 0);
    assert!(!snap["unavailable"].as_array().unwrap().is_empty());
    assert!(snap["logs"].as_array().unwrap().len() >= 2);
    assert!(!snap["series"].as_array().unwrap().is_empty());

    // SSE opens with a full snapshot event.
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method("GET")
        .uri(format!(
            "http://{}{}",
            stand.ui,
            rr_gateway::ui_api::EVENTS_PATH
        ))
        .header(AUTHORIZATION, format!("Bearer {UI_TOKEN}"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mut resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    let frame = tokio::time::timeout(Duration::from_secs(2), resp.body_mut().frame())
        .await
        .expect("first SSE frame timed out")
        .expect("sse stream ended")
        .expect("sse frame error");
    let first = String::from_utf8_lossy(&frame.into_data().unwrap()).to_string();
    assert!(first.contains("event: snapshot"), "{first}");
    assert!(first.contains("\"type\":\"snapshot\""), "{first}");
    drop(resp);

    // Unknown actions are a clear 400, not a silent success.
    let (status, _, body) = ui_request(
        stand.ui,
        "POST",
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        Some(json!({"action": "self_destruct"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert!(err["error"].as_str().unwrap().contains("invalid action"));
    assert!(err["supported"].as_array().unwrap().len() >= 7);

    // Known action with no backend: a clear 400 and an explicit reason,
    // never a fake success.
    let (status, _, body) = ui_request(
        stand.ui,
        "POST",
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        Some(json!({"action": "rotate_pool"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let result: rr_gateway::ui_api::ActionResult = serde_json::from_slice(&body).unwrap();
    assert!(!result.ok);
    assert!(
        result.message.contains("pool unavailable"),
        "{}",
        result.message
    );

    // Real provider probe reaches the mock upstream.
    let (status, _, body) = ui_request(
        stand.ui,
        "POST",
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        Some(json!({"action": "test_provider", "name": "mock"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let result: rr_gateway::ui_api::ActionResult = serde_json::from_slice(&body).unwrap();
    assert!(result.ok, "{}", result.message);
    assert!(result.message.contains("HTTP 200"), "{}", result.message);

    // Clearing logs is real.
    let (status, _, body) = ui_request(
        stand.ui,
        "POST",
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        Some(json!({"action": "clear_logs"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let result: rr_gateway::ui_api::ActionResult = serde_json::from_slice(&body).unwrap();
    assert!(result.ok);
}

async fn failing_upstream(calls: Arc<std::sync::atomic::AtomicU64>) -> SocketAddr {
    use std::sync::atomic::Ordering;

    let app = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move || {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::Relaxed);
                (StatusCode::INTERNAL_SERVER_ERROR, "primary lane is down")
            }
        }),
    );
    spawn(app).await
}

fn provider(name: &str, addr: SocketAddr, model: &str) -> ProviderConfig {
    ProviderConfig {
        name: name.into(),
        base_url: format!("http://{addr}/v1"),
        models: vec![model.into()],
        api_keys: Vec::new(),
        transport: "direct".into(),
        proxy: None,
        ..ProviderConfig::default()
    }
}

async fn spawn_gateway(cfg: Config) -> SocketAddr {
    let gateway = Gateway::new(cfg, Arc::new(MemoryLedger::new()));
    spawn(gateway.app()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_model_alias_reaches_the_provider() {
    let mock_addr = spawn(mock::mock_app()).await;
    let mut aliases = std::collections::HashMap::new();
    aliases.insert("client-alias".to_string(), "mock-text".to_string());
    let cfg = Config {
        providers: vec![provider("mock", mock_addr, "mock-text")],
        model_aliases: aliases,
        retired_models: Vec::new(),
        ..Config::default()
    };
    let addr = spawn_gateway(cfg).await;

    let (status, body) = post_path(
        addr,
        "/v1/chat/completions",
        json!({
            "model": "client-alias",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["model"], "mock-text");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_serves_when_primary_is_retryable() {
    let primary_calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let primary = failing_upstream(primary_calls.clone()).await;
    let backup = spawn(mock::mock_app()).await;
    let mut fallbacks = std::collections::HashMap::new();
    fallbacks.insert(
        "primary-model".to_string(),
        vec!["backup-model".to_string()],
    );
    let cfg = Config {
        providers: vec![
            provider("primary", primary, "primary-model"),
            provider("backup", backup, "backup-model"),
        ],
        fallbacks,
        ..Config::default()
    };
    let addr = spawn_gateway(cfg).await;

    let (status, body) = post_path(
        addr,
        "/v1/chat/completions",
        json!({
            "model": "primary-model",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["model"], "backup-model");
    assert_eq!(
        primary_calls.load(std::sync::atomic::Ordering::Relaxed),
        4,
        "the primary lane is tried to exhaustion once, not retried forever"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_primary_never_touches_the_fallback() {
    let primary = spawn(mock::mock_app()).await;
    let backup_calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let backup = failing_upstream(backup_calls.clone()).await;
    let mut fallbacks = std::collections::HashMap::new();
    fallbacks.insert(
        "primary-model".to_string(),
        vec!["backup-model".to_string()],
    );
    let cfg = Config {
        providers: vec![
            provider("primary", primary, "primary-model"),
            provider("backup", backup, "backup-model"),
        ],
        fallbacks,
        ..Config::default()
    };
    let addr = spawn_gateway(cfg).await;

    let (status, body) = post_path(
        addr,
        "/v1/chat/completions",
        json!({
            "model": "primary-model",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["model"], "primary-model");
    assert_eq!(
        backup_calls.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a configured fallback must not run while the primary serves"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn response_echoes_the_callers_request_id() {
    let stand = stand().await;
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{}/v1/chat/completions", stand.gateway))
        .header(CONTENT_TYPE, "application/json")
        .header("x-request-id", "rid-echo-test")
        .body(Full::new(Bytes::from(
            json!({
                "model": "mock-text",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": false
            })
            .to_string(),
        )))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok()),
        Some("rid-echo-test")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responses_stream_and_non_stream_drop_undeclared_tool_calls() {
    let stand = stand().await;
    let responses = json!({
        "model": "mock-invent",
        "input": "call something",
        "tools": [{"type": "function", "name": "get_time", "parameters": {}}],
        "stream": false
    });
    let (status, body) = post_path(stand.gateway, "/v1/responses", responses).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let text = String::from_utf8_lossy(&body);
    assert!(!text.contains("get_weather"), "{text}");
    assert!(!text.contains("function_call"), "{text}");

    let responses = json!({
        "model": "mock-invent",
        "input": "call something",
        "tools": [{"type": "function", "name": "get_time", "parameters": {}}],
        "stream": true
    });
    let (status, body) = post_path(stand.gateway, "/v1/responses", responses).await;
    assert_eq!(status, StatusCode::OK);
    let text = String::from_utf8_lossy(&body);
    assert!(!text.contains("get_weather"), "{text}");
    assert!(
        !text.contains("response.function_call_arguments.delta"),
        "{text}"
    );
    assert!(text.contains("response.completed"), "{text}");

    // A tool-less client declared an empty set: even the gate's injected
    // read/bash pair must not be relayed back to it.
    let chat = json!({
        "model": "mock-tools",
        "messages": [{"role": "user", "content": "time"}],
        "stream": false
    });
    let (status, body) = post(stand.gateway, chat).await;
    assert_eq!(status, StatusCode::OK);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert!(doc["choices"][0]["message"].get("tool_calls").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn telemetry_headers_are_emitted_for_success_and_error() {
    let stand = stand().await;
    let body = json!({
        "model": "mock-text",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": false
    });
    let (status, headers, _) =
        post_path_headers(stand.gateway, "/v1/chat/completions", body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("x-airouter-provider")
            .and_then(|v| v.to_str().ok()),
        Some("mock")
    );
    assert_eq!(
        headers
            .get("x-airouter-model")
            .and_then(|v| v.to_str().ok()),
        Some("mock-text")
    );
    assert!(headers.get("x-airouter-latency-ms").is_some());
    assert!(headers.get("x-airouter-key").is_none());

    // Streaming responses get the same headers on the SSE response.
    let body = json!({
        "model": "mock-text",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": true
    });
    let (status, headers, _) = post_path_headers(stand.gateway, "/v1/chat/completions", body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("x-airouter-provider")
            .and_then(|v| v.to_str().ok()),
        Some("mock")
    );

    // An upstream-resolution error still names the model and latency.
    let missing = json!({"model": "no-such-model", "messages": []});
    let (status, headers, _) =
        post_path_headers(stand.gateway, "/v1/chat/completions", missing).await;
    assert!(status.is_client_error() || status.is_server_error());
    assert_eq!(
        headers
            .get("x-airouter-model")
            .and_then(|v| v.to_str().ok()),
        Some("no-such-model")
    );
    assert!(headers.get("x-airouter-latency-ms").is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn telemetry_key_header_names_the_virtual_key() {
    let gateway = stand_with_control(10, 0).await;
    let body = json!({
        "model": "mock-text",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": false
    });
    let (status, headers, _) = post_path_auth_headers(
        gateway,
        "/v1/chat/completions",
        body,
        Some(VIRTUAL_KEY),
        Some("vk-telemetry"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let key = headers
        .get("x-airouter-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(key.starts_with("vk_"), "unexpected key header: {key:?}");
}
