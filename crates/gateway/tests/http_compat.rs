//! HTTP parity with the Go gateway's edge behaviour: the 64 MiB body cap and
//! auth-before-body ordering, the `/responses` alias, and the Responses input
//! item coverage Go implements (`item_reference`, unknown item types,
//! `input_file` flattening, `previous_response_id`/`store` echo).
//!
//! Only local ports are used; the provider is the in-crate mock.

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
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Same cap as `server::MAX_BODY_BYTES` and Go's `64<<20`.
const CAP: usize = 64 << 20;
const ADMIN_TOKEN: &str = "admin-secret";

static NEXT_PORT: AtomicU16 = AtomicU16::new(29100);

async fn spawn(app: Router) -> SocketAddr {
    for _ in 0..200 {
        let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        if port >= 29200 {
            NEXT_PORT.store(29100, Ordering::Relaxed);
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
    panic!("no free test port in 29100-29199");
}

async fn stand(admin_token: Option<&str>) -> (SocketAddr, Arc<MemoryLedger>) {
    let mock_addr = spawn(mock::mock_app()).await;
    let cfg = Config {
        listen: None,
        admin_token: admin_token.map(str::to_string),
        ui_token: None,
        api_keys: Vec::new(),
        virtual_keys: Vec::new(),
        control: Default::default(),
        ui_listen: None,
        data_root: "D:/OMP_TMP/rr-gateway-test".into(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{mock_addr}/v1"),
            models: ["mock-text", "mock-invent"]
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
    (spawn(gateway.app()).await, ledger)
}

async fn post_path(
    addr: SocketAddr,
    path: &str,
    token: Option<&str>,
    body: Bytes,
) -> (StatusCode, Bytes) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}{path}"))
        .header(CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    let resp = tokio::time::timeout(
        Duration::from_secs(60),
        client.request(builder.body(Full::new(body)).unwrap()),
    )
    .await
    .expect("request timed out")
    .expect("request failed");
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

fn oversized() -> Bytes {
    Bytes::from(vec![b'a'; CAP])
}

/// Send only the head and a body prefix, then wait for the status line. A
/// gateway that reads the body first cannot answer until all `CAP` bytes
/// arrive, so a prompt 401 proves auth ran before the read.
async fn status_before_body_completes(addr: SocketAddr, path: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        CAP + 16
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&[b'{'; 1024]).await.unwrap();
    let mut buf = vec![0u8; 4096];
    let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("gateway did not answer before the body was complete")
        .expect("socket read failed");
    String::from_utf8_lossy(&buf[..n]).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auth_rejects_before_body_read_and_cap_answers_413() {
    let (addr, _ledger) = stand(Some(ADMIN_TOKEN)).await;

    // No bearer at all with a 64 MiB content-length: 401, not 413/400.
    let raw = status_before_body_completes(addr, "/v1/chat/completions").await;
    assert!(raw.starts_with("HTTP/1.1 401"), "{raw}");

    let raw = status_before_body_completes(addr, "/responses").await;
    assert!(raw.starts_with("HTTP/1.1 401"), "{raw}");

    // Authenticated oversized chat body: Go's 413 shape.
    let (status, body) =
        post_path(addr, "/v1/chat/completions", Some(ADMIN_TOKEN), oversized()).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err["error"]["code"], "payload_too_large");
    assert_eq!(err["error"]["type"], "invalid_request_error");
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("exceeds 64MB"),
        "{err}"
    );

    // Authenticated oversized Responses body: Go's writeResponsesErr shape.
    let (status, body) = post_path(addr, "/v1/responses", Some(ADMIN_TOKEN), oversized()).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err["error"]["code"], "payload_too_large");
    assert_eq!(err["error"]["type"], "invalid_request_error");
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("exceeds 64MB"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responses_alias_is_served_and_recorded() {
    let (addr, ledger) = stand(None).await;
    let (status, body) = post_path(
        addr,
        "/responses",
        None,
        Bytes::from(json!({"model": "mock-text", "input": "say hi"}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["object"], "response");
    assert_eq!(doc["status"], "completed");
    assert_eq!(ledger.requests()[0].path, "/responses");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responses_accepts_chain_fields_and_input_item_variants() {
    let (addr, _ledger) = stand(None).await;
    let request = json!({
        "model": "mock-text",
        "previous_response_id": "resp_prev",
        "store": true,
        "input": [
            {"type": "item_reference", "id": "item_1"},
            {"type": "computer_call", "content": "clicked"},
            {"role": "user", "content": [
                {"type": "input_text", "text": "summarize:"},
                {"type": "input_file", "file_data": "data:text/plain;base64,QQ=="}
            ]}
        ]
    });
    let (status, body) = post_path(
        addr,
        "/v1/responses",
        None,
        Bytes::from(request.to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["previous_response_id"], "resp_prev");
    assert_eq!(doc["store"], true);
    assert_eq!(doc["status"], "completed");
}
