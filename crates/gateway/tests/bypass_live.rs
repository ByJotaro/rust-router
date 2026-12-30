//! Live-path acceptance for the manual bypass identity: apply persists and
//! changes the outbound UA and tool property names, reset restores the
//! built-in identity, and streamed/non-stream tool arguments are renamed back
//! while direct providers stay untouched.

use std::io::Read;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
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
use rr_gateway::{Config, Gateway, MemoryLedger, NoopLedger, ProviderConfig, Router};

#[derive(Clone, Debug)]
struct Seen {
    user_agent: String,
    body: Vec<u8>,
}

#[derive(Default)]
struct Upstream {
    seen: Mutex<Vec<Seen>>,
    calls: AtomicUsize,
}

fn sse(chunks: &[Value]) -> Response {
    let mut body = String::new();
    for chunk in chunks {
        body.push_str("data: ");
        body.push_str(&serde_json::to_string(chunk).unwrap());
        body.push_str("\n\n");
    }
    body.push_str("data: [DONE]\n\n");
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .body(axum::body::Body::from(body))
        .unwrap()
}

fn plain_sse() -> Response {
    sse(&[
        json!({"choices": [{"index": 0, "delta": {"content": "ok"}}]}),
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}),
    ])
}

fn tool_sse(fragments: &[&str]) -> Response {
    let mut chunks = Vec::new();
    for (index, fragment) in fragments.iter().enumerate() {
        let mut function = json!({"arguments": fragment});
        if index == 0 {
            function["name"] = json!("edit");
        }
        let mut call = json!({"index": 0, "function": function});
        if index == 0 {
            call["id"] = json!("call_1");
            call["type"] = json!("function");
        }
        chunks.push(json!({
            "choices": [{"index": 0, "delta": {"tool_calls": [call]}}]
        }));
    }
    chunks.push(json!({
        "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
    }));
    sse(&chunks)
}

async fn upstream_chat(
    State(state): State<Arc<Upstream>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    let body = if headers
        .get("content-encoding")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("gzip"))
    {
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(&body[..])
            .read_to_end(&mut decoded)
            .unwrap();
        decoded
    } else {
        body.to_vec()
    };
    state.seen.lock().unwrap().push(Seen {
        user_agent: headers
            .get("user-agent")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string(),
        body: body.clone(),
    });
    let text = String::from_utf8_lossy(&body);
    if text.contains("toolstream") {
        return tool_sse(&["{\"old", "Text\":\"a\",\"newText\":\"b\"}"]);
    }
    if text.contains("tooljson") {
        return tool_sse(&["{\"oldText\":\"a\",\"newText\":\"b\"}"]);
    }
    plain_sse()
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

fn scratch(label: &str) -> PathBuf {
    let root = std::env::temp_dir().join("rr-bypass-live");
    std::fs::create_dir_all(&root).unwrap();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let dir = root.join(format!("{label}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn chat_body(model: &str, user: &str, stream: bool) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "model": model,
        "messages": [{"role": "user", "content": user}],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "edit",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "old_string": {"type": "string", "description": "old text"},
                            "new_string": {"type": "string"},
                            "filePath": {"type": "string"}
                        },
                        "required": ["old_string", "new_string", "filePath"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "read",
                    "parameters": {
                        "type": "object",
                        "properties": {"path": {"type": "string"}}
                    }
                }
            }
        ],
        "stream": stream
    }))
    .unwrap()
}

fn tool_props(body: &[u8], tool: usize) -> Value {
    let doc: Value = serde_json::from_slice(body).unwrap();
    doc["tools"][tool]["function"]["parameters"]["properties"].clone()
}

fn last_seen(state: &Arc<Upstream>) -> Seen {
    state.seen.lock().unwrap().last().cloned().unwrap()
}

#[tokio::test]
async fn bypass_apply_persists_changes_gate_and_reset_restores() {
    let upstream_state = Arc::new(Upstream::default());
    let upstream = spawn_app(
        AxumRouter::new()
            .route("/inference/openai/v1/chat/completions", post(upstream_chat))
            .route("/v1/chat/completions", post(upstream_chat))
            .with_state(upstream_state.clone()),
    )
    .await;
    let proxy = spawn_connect_proxy(upstream).await;
    let dir = scratch("apply");
    let cfg = Config {
        data_root: dir.to_string_lossy().into_owned(),
        providers: vec![
            ProviderConfig {
                name: "gate".into(),
                base_url: format!("http://{upstream}/v1"),
                models: vec!["gate-test".into()],
                transport: "gate".into(),
                proxy: Some(format!("http://{proxy}")),
                ..ProviderConfig::default()
            },
            ProviderConfig {
                name: "direct".into(),
                base_url: format!("http://{upstream}/v1"),
                models: vec!["direct-test".into()],
                transport: "direct".into(),
                ..ProviderConfig::default()
            },
        ],
        ..Config::default()
    };
    let ledger = Arc::new(MemoryLedger::new());
    let router = Router::new(cfg.clone(), ledger.clone())
        .with_gate_client("gate", Arc::new(GateClient::new(Arc::new(PlainTcp))));
    let gateway = Gateway::new_with_router(cfg.clone(), ledger, None, router);
    let addr = spawn_app(gateway.app()).await;

    // Baseline: gate body is renamed by the built-in camel kit; direct body
    // is whatever the router would always send.
    let gate_body = chat_body("gate-test", "gate", false);
    let (status, _) = post_chat(addr, &gate_body).await;
    assert_eq!(status, 200);
    let baseline = last_seen(&upstream_state);
    assert_eq!(baseline.user_agent, rr_gate::OPENCODE_UA_2X);
    assert!(tool_props(&baseline.body, 0).get("oldString").is_some());
    assert!(tool_props(&baseline.body, 0).get("old_string").is_none());

    let direct_body = chat_body("direct-test", "direct", false);
    let (status, _) = post_chat(addr, &direct_body).await;
    assert_eq!(status, 200);
    let direct_baseline = last_seen(&upstream_state).body;

    // Apply the current official UA and a parameter kit; both must persist.
    let active = gateway.router.bypass_apply("ua:2.6.6").unwrap();
    assert_eq!(active.ua, rr_gate::OPENCODE_UA_2X);
    let active = gateway.router.bypass_apply("kit:text").unwrap();
    assert_eq!(active.kit, "text");
    assert_eq!(active.kit_map["old_string"], "oldText");
    assert!(dir.join("bypass_override.json").exists());

    let (status, _) = post_chat(addr, &gate_body).await;
    assert_eq!(status, 200);
    let changed = last_seen(&upstream_state);
    assert_eq!(changed.user_agent, active.ua);
    let props = tool_props(&changed.body, 0);
    assert_eq!(
        props["oldText"],
        json!({"type": "string", "description": "old text"})
    );
    assert_eq!(props["newText"], json!({"type": "string"}));
    assert!(props.get("old_string").is_none());
    let required = &serde_json::from_slice::<Value>(&changed.body).unwrap()["tools"][0]["function"]
        ["parameters"]["required"];
    assert_eq!(required, &json!(["oldText", "newText", "filePath"]));

    // The direct provider is untouched by the gate identity.
    let (status, _) = post_chat(addr, &direct_body).await;
    assert_eq!(status, 200);
    let direct_after = last_seen(&upstream_state);
    assert_eq!(direct_after.body, direct_baseline);
    assert_ne!(direct_after.user_agent, active.ua);

    // A fresh router over the same data root loads the persisted tuple.
    let reloaded = Router::new(cfg.clone(), Arc::new(NoopLedger));
    let loaded = reloaded.bypass_active();
    assert_eq!(loaded.ua, active.ua);
    assert_eq!(loaded.kit, "text");
    assert_eq!(loaded.kit_map["old_string"], "oldText");

    // Reset returns to the built-in identity (fixed UA, camel kit).
    gateway.router.bypass_reset().unwrap();
    let (status, _) = post_chat(addr, &gate_body).await;
    assert_eq!(status, 200);
    let reset = last_seen(&upstream_state);
    assert_eq!(reset.user_agent, rr_gate::OPENCODE_UA_2X);
    assert!(tool_props(&reset.body, 0).get("oldString").is_some());
    assert!(tool_props(&reset.body, 0).get("oldText").is_none());
    assert!(gateway.router.bypass_active().ua.is_empty());
}

#[tokio::test]
async fn bypass_streamed_and_nonstream_tool_arguments_are_reversed() {
    let upstream_state = Arc::new(Upstream::default());
    let upstream = spawn_app(
        AxumRouter::new()
            .route("/inference/openai/v1/chat/completions", post(upstream_chat))
            .route("/v1/chat/completions", post(upstream_chat))
            .with_state(upstream_state.clone()),
    )
    .await;
    let proxy = spawn_connect_proxy(upstream).await;
    let dir = scratch("reverse");
    let cfg = Config {
        data_root: dir.to_string_lossy().into_owned(),
        providers: vec![ProviderConfig {
            name: "gate".into(),
            base_url: format!("http://{upstream}/v1"),
            models: vec!["gate-test".into()],
            transport: "gate".into(),
            proxy: Some(format!("http://{proxy}")),
            ..ProviderConfig::default()
        }],
        ..Config::default()
    };
    let ledger = Arc::new(MemoryLedger::new());
    let router = Router::new(cfg.clone(), ledger.clone())
        .with_gate_client("gate", Arc::new(GateClient::new(Arc::new(PlainTcp))));
    let gateway = Gateway::new_with_router(cfg, ledger, None, router);
    gateway.router.bypass_apply("kit:text").unwrap();
    let addr = spawn_app(gateway.app()).await;

    // Non-stream: the gateway reassembles the SSE turn, then the reverse
    // rename must run on the completion body.
    let (status, body) = post_chat(addr, &chat_body("gate-test", "tooljson", false)).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap();
    let arguments = doc["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
        .as_str()
        .expect("tool call arguments");
    let arguments: Value = serde_json::from_str(arguments).unwrap();
    assert_eq!(arguments["old_string"], "a");
    assert_eq!(arguments["new_string"], "b");
    assert!(arguments.get("oldText").is_none());

    // Stream: arguments arrive as two fragments split inside the key; the
    // transformer must hold the ambiguous tail and rename it.
    let (status, body) = post_chat(addr, &chat_body("gate-test", "toolstream", true)).await;
    assert_eq!(status, 200);
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("old_string"),
        "stream lost the reverse rename: {text}"
    );
    assert!(
        text.contains("new_string"),
        "stream lost the reverse rename: {text}"
    );
    assert!(
        !text.contains("oldText"),
        "wire name leaked to the client: {text}"
    );
    assert!(text.contains("call_1"), "tool identity was dropped: {text}");
    assert!(text.contains("edit"), "tool name was dropped: {text}");
}
