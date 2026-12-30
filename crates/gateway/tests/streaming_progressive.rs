//! End-to-end progressive SSE check through the real gateway and HTTP stack:
//! a paced mock upstream emits reasoning, content and tool-call deltas over
//! time, and the client must observe each delta at its own arrival, not as
//! one burst when the turn closes.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rr_gateway::ledger::MemoryLedger;
use rr_gateway::{Config, Gateway, ProviderConfig};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const GAP: Duration = Duration::from_millis(70);

#[derive(Default)]
struct MockState {
    retry_calls: AtomicUsize,
}

fn mock_app(state: Arc<MockState>) -> Router {
    Router::new()
        .route("/v1/chat/completions", post(chat))
        .with_state(state)
}

async fn chat(State(state): State<Arc<MockState>>, req: Request<Body>) -> Response {
    let body = axum::body::to_bytes(req.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let model = doc.get("model").and_then(Value::as_str).unwrap_or("");
    let stream = doc.get("stream").and_then(Value::as_bool).unwrap_or(false);

    if model.contains("retry") && state.retry_calls.fetch_add(1, Ordering::SeqCst) == 0 {
        return Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"error": {"type": "rate_limit_error", "message": "mock 429"}}).to_string(),
            ))
            .unwrap();
    }

    if !stream {
        let payload = json!({
            "id": "chatcmpl-nonstream",
            "object": "chat.completion",
            "created": 1,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "non-stream ok"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap();
    }

    let events: Vec<String> = vec![
        json!({"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]})
            .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{"reasoning_content":"think-1 "},"finish_reason":null}]})
            .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{"reasoning_content":"think-2"},"finish_reason":null}]})
            .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{"content":"ans-1 "},"finish_reason":null}]})
            .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{"content":"ans-2"},"finish_reason":null}]})
            .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{
            "index":0,"id":"call_1","type":"function",
            "function":{"name":"read"}
        }]},"finish_reason":null}]})
        .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{
            "index":0,
            "function":{"arguments":"{\"path\":"}
        }]},"finish_reason":null}]})
        .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{
            "index":0,
            "function":{"arguments":"\"x\"}"}
        }]},"finish_reason":null}]})
        .to_string(),
        json!({"id":"c1","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]})
            .to_string(),
        json!({"id":"c1","choices":[],"usage":{"prompt_tokens":7,"completion_tokens":5,"total_tokens":12}})
            .to_string(),
    ];
    let (tx, mut rx) = mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
    tokio::spawn(async move {
        for event in events {
            let mut framed = Vec::with_capacity(event.len() + 8);
            framed.extend_from_slice(b"data: ");
            framed.extend_from_slice(event.as_bytes());
            framed.extend_from_slice(b"\n\n");
            if tx.send(Ok(Bytes::from(framed))).is_err() {
                return;
            }
            tokio::time::sleep(GAP).await;
        }
        let _ = tx.send(Ok(Bytes::from_static(b"data: [DONE]\n\n")));
    });
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(stream))
        .unwrap()
}

struct Stand {
    gateway: SocketAddr,
}

async fn stand() -> Stand {
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_app(Arc::new(MockState::default()))).await;
    });
    let cfg = Config {
        listen: None,
        admin_token: None,
        ui_token: None,
        api_keys: Vec::new(),
        virtual_keys: Vec::new(),
        control: Default::default(),
        ui_listen: None,
        data_root: std::env::temp_dir()
            .join("rr-gateway-streaming-data")
            .display()
            .to_string(),
        providers: vec![ProviderConfig {
            name: "pace".into(),
            base_url: format!("http://{mock_addr}/v1"),
            models: vec!["pace".into(), "retry-pace".into()],
            api_keys: vec!["test-key-1".into(), "test-key-2".into()],
            transport: "direct".into(),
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, gateway.app()).await;
    });
    Stand {
        gateway: gateway_addr,
    }
}

fn stream_request(model: &str) -> Value {
    json!({
        "model": model,
        "stream": true,
        "stream_options": {"include_usage": true},
        "messages": [
            {"role": "system", "content": "<env>\n  Working directory: /tmp\n  Workspace root folder: /tmp\n  Is directory a git repo: no\n  Platform: win32\n  Today's date: 2026-12-19\n</env>"},
            {"role": "user", "content": "Use the read tool on x"}
        ],
        "tools": [
            {"type": "function", "function": {"name": "read", "description": "Read a file", "parameters": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]}}},
            {"type": "function", "function": {"name": "bash", "description": "Run a command", "parameters": {"type": "object", "properties": {"command": {"type": "string"}}, "required": ["command"]}}}
        ]
    })
}

async fn post_json(addr: SocketAddr, body: Value) -> Response<hyper::body::Incoming> {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}/v1/chat/completions"))
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    client.request(req).await.unwrap()
}

#[derive(Debug, Default)]
struct Observed {
    frames: Vec<(Duration, String)>,
    reasoning: String,
    content: String,
    call_names: String,
    call_id: String,
    call_args: String,
    finish: Option<String>,
    usage: Option<Value>,
    done: bool,
    first_reason_at: Option<Duration>,
    first_tool_at: Option<Duration>,
    first_args_at: Option<Duration>,
    finish_at: Option<Duration>,
    done_at: Option<Duration>,
}

async fn pump(mut resp: Response<hyper::body::Incoming>, started: Instant) -> Observed {
    let mut out = Observed::default();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), resp.body_mut().frame())
            .await
            .expect("SSE frame timed out")
            .expect("stream ended before [DONE]")
            .expect("frame error");
        let Some(data) = frame.into_data().ok() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        let at = started.elapsed();
        let text = String::from_utf8_lossy(&data).into_owned();
        for line in text.lines() {
            let Some(payload) = line.strip_prefix("data:") else {
                continue;
            };
            let payload = payload.strip_prefix(' ').unwrap_or(payload).trim();
            if payload.is_empty() {
                continue;
            }
            if payload == "[DONE]" {
                out.done = true;
                out.done_at = Some(at);
                continue;
            }
            let value: Value = serde_json::from_str(payload).expect("valid SSE JSON chunk");
            if let Some(usage) = value.get("usage") {
                out.usage = Some(usage.clone());
            }
            let Some(choices) = value.get("choices").and_then(Value::as_array) else {
                continue;
            };
            for choice in choices {
                if let Some(finish) = choice.get("finish_reason").and_then(Value::as_str) {
                    if !finish.is_empty() {
                        out.finish = Some(finish.to_string());
                        out.finish_at = Some(at);
                    }
                }
                let Some(delta) = choice.get("delta") else {
                    continue;
                };
                if let Some(reason) = delta.get("reasoning_content").and_then(Value::as_str) {
                    if !reason.is_empty() {
                        out.reasoning.push_str(reason);
                        out.first_reason_at.get_or_insert(at);
                    }
                }
                if let Some(content) = delta.get("content").and_then(Value::as_str) {
                    out.content.push_str(content);
                }
                if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                    out.first_tool_at.get_or_insert(at);
                    for call in calls {
                        if let Some(id) = call.get("id").and_then(Value::as_str) {
                            if !id.is_empty() {
                                out.call_id = id.to_string();
                            }
                        }
                        if let Some(name) = call
                            .get("function")
                            .and_then(|f| f.get("name"))
                            .and_then(Value::as_str)
                        {
                            out.call_names.push_str(name);
                        }
                        if let Some(args) = call
                            .get("function")
                            .and_then(|f| f.get("arguments"))
                            .and_then(Value::as_str)
                        {
                            if !args.is_empty() {
                                out.first_args_at.get_or_insert(at);
                            }
                            out.call_args.push_str(args);
                        }
                    }
                }
            }
        }
        out.frames.push((at, text));
        if out.done {
            break;
        }
    }
    out
}

fn assert_streaming_turn(out: &Observed) {
    assert!(out.done, "missing [DONE]");
    assert_eq!(out.reasoning, "think-1 think-2");
    assert_eq!(out.content, "ans-1 ans-2");
    assert_eq!(out.call_names, "read", "tool name must be emitted once");
    assert_eq!(out.call_id, "call_1");
    let parsed: Value = serde_json::from_str(&out.call_args).expect("assembled tool args");
    assert_eq!(parsed["path"], "x");
    assert_eq!(out.finish.as_deref(), Some("tool_calls"));
    assert_eq!(
        out.usage.as_ref().and_then(|u| u["total_tokens"].as_i64()),
        Some(12)
    );
    let first_reason = out.first_reason_at.expect("reasoning delta");
    let first_tool = out.first_tool_at.expect("tool delta");
    let first_args = out.first_args_at.expect("tool arguments delta");
    let finish = out.finish_at.expect("finish chunk");
    let done = out.done_at.expect("[DONE]");
    assert!(
        first_reason + GAP * 4 <= done,
        "reasoning/content did not stream progressively: {out:#?}"
    );
    // A name-only frame is intentionally held until its first arguments (or
    // the finish) arrive: an apparently complete `read` may still be the first
    // fragment of `read_file`, and emitting it early would execute the wrong
    // tool. It must still precede the finish and the rest of the arguments.
    assert!(
        first_tool <= first_args,
        "tool call arrived before its arguments: {out:#?}"
    );
    assert!(
        first_args + GAP <= finish,
        "tool call deltas were delayed until the finish: {out:#?}"
    );
    assert!(finish <= done, "finish must precede [DONE]");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_is_progressive_with_reasoning_content_and_tool_calls() {
    let s = stand().await;
    let started = Instant::now();
    let resp = post_json(s.gateway, stream_request("pace")).await;
    let head_at = started.elapsed();
    assert_eq!(resp.status(), StatusCode::OK);
    let headers = resp.headers().clone();
    assert_eq!(
        headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    assert_eq!(
        headers.get(CACHE_CONTROL).and_then(|v| v.to_str().ok()),
        Some("no-cache")
    );
    assert_eq!(
        headers
            .get("x-accel-buffering")
            .and_then(|v| v.to_str().ok()),
        Some("no")
    );
    let out = pump(resp, started).await;
    assert_streaming_turn(&out);
    let done = out.done_at.unwrap();
    // Headers reach the client before generation finishes.
    assert!(
        head_at + GAP * 2 <= done,
        "SSE headers waited for the upstream: head={head_at:?} done={done:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_survives_a_429_retry_on_the_next_key() {
    let s = stand().await;
    let started = Instant::now();
    let resp = post_json(s.gateway, stream_request("retry-pace")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let out = pump(resp, started).await;
    assert_streaming_turn(&out);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_stream_request_still_returns_json() {
    let s = stand().await;
    let body = json!({
        "model": "pace",
        "stream": false,
        "messages": [{"role": "user", "content": "hi"}]
    });
    let resp = post_json(s.gateway, body).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["choices"][0]["message"]["content"], "non-stream ok");
    assert_eq!(value["choices"][0]["finish_reason"], "stop");
    assert_eq!(value["usage"]["total_tokens"], 5);
}
