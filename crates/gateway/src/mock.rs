//! Local fake provider for the arouter stand (`19100`).
//!
//! It speaks just enough OpenAI chat completions to exercise every relay
//! path: split tool-call deltas (name and arguments in separate frames), a
//! tool call with no arguments, reasoning-only turns, empty turns, plain
//! text, and a one-hop 307 redirect. Mode selection is by model name
//! (`mock-tools`, `mock-reasoning`, `mock-empty`, `mock-text`) or the
//! `x-mock-mode` header.

use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::header::{CACHE_CONTROL, CONNECTION, CONTENT_TYPE};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use bytes::Bytes;
use serde_json::{json, Value};
use tokio::sync::mpsc;

pub fn mock_app() -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/v1/models",
            get(|| async { json!({"object":"list","data":[]}).to_string() }),
        )
        .route("/v1/chat/completions", post(chat))
}

async fn chat(req: Request) -> Response {
    let headers = req.headers().clone();
    let query = req.uri().query().unwrap_or("").to_string();
    let body = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
        Ok(b) => b,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": {"type": "invalid_request", "message": e.to_string()}}),
            )
        }
    };
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let model = doc.get("model").and_then(Value::as_str).unwrap_or("mock");
    let stream = doc.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let mode = headers
        .get("x-mock-mode")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| mode_from_model(model));

    if mode == "429" {
        return Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(CONTENT_TYPE, "application/json")
            .header("retry-after", "30")
            .body(Body::from(
                json!({"error": {"type": "rate_limit_error", "message": "mock free usage limit reached"}})
                    .to_string(),
            ))
            .unwrap();
    }

    if mode == "redirect" && !query.contains("redirected=1") {
        return Response::builder()
            .status(StatusCode::TEMPORARY_REDIRECT)
            .header("location", "/v1/chat/completions?redirected=1")
            .body(Body::empty())
            .unwrap();
    }

    let tool_name = if mode == "invent" {
        "get_weather".to_string()
    } else {
        first_declared_tool(&doc).unwrap_or_else(|| "get_time".to_string())
    };
    if stream {
        let events = stream_events(&mode, &tool_name);
        sse_response(events)
    } else {
        let payload = non_stream_body(&mode, &tool_name, model);
        json_response(StatusCode::OK, &payload)
    }
}

fn mode_from_model(model: &str) -> String {
    let m = model.to_lowercase();
    if m.contains("429") {
        "429".into()
    } else if m.contains("redirect") {
        "redirect".into()
    } else if m.contains("invent") {
        "invent".into()
    } else if m.contains("split") {
        "split".into()
    } else if m.contains("tools") {
        "tools".into()
    } else if m.contains("reasoning") {
        "reasoning".into()
    } else if m.contains("empty") {
        "empty".into()
    } else {
        "text".into()
    }
}

fn first_declared_tool(doc: &Value) -> Option<String> {
    let tools = doc.get("tools")?.as_array()?;
    tools.iter().find_map(|t| {
        t.get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .or_else(|| t.get("name").and_then(Value::as_str))
            .map(str::to_string)
            .filter(|n| !n.is_empty())
    })
}

fn non_stream_body(mode: &str, tool: &str, model: &str) -> Value {
    let message = match mode {
        "tools" | "split" | "invent" => json!({
            "role": "assistant",
            "content": null,
            "tool_calls": [{
                "id": "call_mock_1",
                "type": "function",
                "function": {
                    "name": tool,
                    "arguments": "{\"command\":\"echo MOCK_OK\"}",
                }
            }],
        }),
        "reasoning" => json!({
            "role": "assistant",
            "content": "",
            "reasoning_content": "I thought about it, but produced no visible answer.",
        }),
        "empty" => json!({"role": "assistant", "content": ""}),
        _ => json!({"role": "assistant", "content": "MOCK_OK non-stream"}),
    };
    let finish = match mode {
        "tools" | "split" | "invent" => "tool_calls",
        "empty" | "reasoning" => "stop",
        _ => "stop",
    };
    json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "created": 0,
        "model": model,
        "choices": [{"index": 0, "message": message, "finish_reason": finish}],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
    })
}

fn stream_events(mode: &str, tool: &str) -> Vec<String> {
    let mut out = Vec::new();
    out.push(json!({"choices": [{"index": 0, "delta": {"role": "assistant"}}]}).to_string());
    match mode {
        "tools" | "split" | "invent" => {
            let args = "{\"command\":\"echo MOCK_OK\"}";
            if mode == "split" {
                // Two name frames: the shape that broke undeclared filtering.
                let mid = (0..=tool.len() / 2)
                    .rev()
                    .find(|i| tool.is_char_boundary(*i))
                    .unwrap_or(0);
                out.push(
                    json!({"choices": [{"index": 0, "delta": {"tool_calls": [{
                        "index": 0, "id": "call_mock_1", "type": "function",
                        "function": {"name": &tool[..mid], "arguments": ""}
                    }]}}]})
                    .to_string(),
                );
                out.push(
                    json!({"choices": [{"index": 0, "delta": {"tool_calls": [{
                        "index": 0,
                        "function": {"name": &tool[mid..], "arguments": args}
                    }]}}]})
                    .to_string(),
                );
                out.push(
                    json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]})
                        .to_string(),
                );
                out.push(
                    json!({"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}})
                        .to_string(),
                );
                return out;
            }
            out.push(
                json!({"choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0, "id": "call_mock_1", "type": "function",
                    "function": {"name": tool}
                }]}}]})
                .to_string(),
            );
            let mid = (0..=args.len() / 2)
                .rev()
                .find(|i| args.is_char_boundary(*i))
                .unwrap_or(0);
            for part in [&args[..mid], &args[mid..]] {
                out.push(
                    json!({"choices": [{"index": 0, "delta": {"tool_calls": [{
                        "index": 0, "function": {"arguments": part}
                    }]}}]})
                    .to_string(),
                );
            }
            out.push(
                json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]})
                    .to_string(),
            );
        }
        "reasoning" => {
            out.push(
                json!({"choices": [{"index": 0, "delta": {"reasoning_content": "thinking about it"}}]})
                    .to_string(),
            );
            out.push(
                json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
                    .to_string(),
            );
        }
        "empty" => {
            out.push(json!({"choices": [{"index": 0, "delta": {}}]}).to_string());
        }
        _ => {
            out.push(
                json!({"choices": [{"index": 0, "delta": {"content": "MOCK_OK "}}]}).to_string(),
            );
            out.push(
                json!({"choices": [{"index": 0, "delta": {"content": "stream"}}]}).to_string(),
            );
            out.push(
                json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
                    .to_string(),
            );
        }
    }
    out.push(
        json!({"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}})
            .to_string(),
    );
    out
}

fn sse_response(events: Vec<String>) -> Response {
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
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let _ = tx.send(Ok(Bytes::from_static(b"data: [DONE]\n\n")));
    });
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .body(Body::from_stream(stream))
        .unwrap()
}

fn json_response(status: StatusCode, value: &Value) -> Response {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(value.to_string()))
        .unwrap()
}

/// Serve the mock provider on `addr`.
pub async fn serve_mock(addr: &str) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, mock_app()).await
}
