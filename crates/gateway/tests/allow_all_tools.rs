//! `AI_ROUTER_ALLOW_ALL_TOOLS=1` operator switch (Go gateway parity).
//!
//! The variable is process-global, so this file holds ONE test: both relay
//! paths are exercised inside it, before and after the switch, with no other
//! test in the binary racing the environment.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rr_gateway::ledger::MemoryLedger;
use rr_gateway::mock;
use rr_gateway::{Config, Gateway, ProviderConfig};
use serde_json::{json, Value};
use tokio::net::TcpListener;

const ENV: &str = "AI_ROUTER_ALLOW_ALL_TOOLS";

static NEXT_PORT: AtomicU16 = AtomicU16::new(29200);

async fn spawn(app: Router) -> SocketAddr {
    for _ in 0..200 {
        let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        if port >= 29300 {
            NEXT_PORT.store(29200, Ordering::Relaxed);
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
    panic!("no free test port in 29200-29299");
}

async fn stand() -> SocketAddr {
    let mock_addr = spawn(mock::mock_app()).await;
    let cfg = Config {
        listen: None,
        admin_token: None,
        ui_token: None,
        api_keys: Vec::new(),
        virtual_keys: Vec::new(),
        control: Default::default(),
        ui_listen: None,
        data_root: "D:/OMP_TMP/rr-gateway-test".into(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{mock_addr}/v1"),
            models: vec!["mock-invent".into()],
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
    let gateway = Gateway::new(cfg, ledger);
    spawn(gateway.app()).await
}

async fn post(addr: SocketAddr, body: Value) -> (StatusCode, String) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}/v1/chat/completions"))
        .header(CONTENT_TYPE, "application/json")
        .header(AUTHORIZATION, "Bearer test")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(30), client.request(req))
        .await
        .expect("request timed out")
        .expect("request failed");
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).to_string())
}

/// The client declares `allowed_tool`; the mock always answers with
/// `get_weather`, so only the filter decides whether that call survives.
fn invent_request(stream: bool) -> Value {
    json!({
        "model": "mock-invent",
        "stream": stream,
        "messages": [{"role": "user", "content": "go"}],
        "tools": [{"type": "function", "function": {"name": "allowed_tool", "parameters": {}}}],
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allow_all_tools_switch_bypasses_filter_on_both_paths() {
    std::env::remove_var(ENV);
    let addr = stand().await;

    // Default off: the invented call is dropped on both paths.
    let (status, body) = post(addr, invent_request(false)).await;
    assert_eq!(status, StatusCode::OK);
    let doc: Value = serde_json::from_slice(body.as_bytes()).unwrap();
    assert!(
        doc["choices"][0]["message"].get("tool_calls").is_none(),
        "{body}"
    );

    let (status, body) = post(addr, invent_request(true)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!body.contains("\"tool_calls\""), "{body}");
    assert!(body.contains("get_weather is not declared"), "{body}");

    // Switch on: the same requests relay the call verbatim.
    std::env::set_var(ENV, "1");

    let (status, body) = post(addr, invent_request(false)).await;
    assert_eq!(status, StatusCode::OK);
    let doc: Value = serde_json::from_slice(body.as_bytes()).unwrap();
    assert_eq!(
        doc["choices"][0]["message"]["tool_calls"][0]["function"]["name"], "get_weather",
        "{body}"
    );
    assert_eq!(doc["choices"][0]["finish_reason"], "tool_calls");

    let (status, body) = post(addr, invent_request(true)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("\"tool_calls\""), "{body}");
    assert!(body.contains("\"name\":\"get_weather\""), "{body}");
    assert!(!body.contains("is not declared"), "{body}");

    std::env::remove_var(ENV);
}
