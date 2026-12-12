//! Local fake opencode/OpenAI upstream for integration tests.
//!
//! Modes are selected by `x-mock-mode`; tool-call shapes by `x-mock-tool`.
//! Nothing here talks to the network.

use std::convert::Infallible;
use std::net::SocketAddr;

use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{
    sse::{Event, Sse},
    IntoResponse, Response,
};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};

#[derive(Clone, Default)]
struct AppState {
    mode: String,
    tool: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_env_filter("info").init();
    let state = AppState {
        mode: std::env::var("MOCKUP_MODE").unwrap_or_default(),
        tool: std::env::var("MOCKUP_TOOL").unwrap_or_default(),
    };
    let app = Router::new()
        .route("/health", get(health))
        .route("/_echo", post(echo))
        .route("/inference/v1/chat/completions", post(chat))
        .route("/v1/chat/completions", post(chat))
        .with_state(state);

    let addr: SocketAddr = std::env::var("MOCKUP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:19100".to_string())
        .parse()?;
    tracing::info!(%addr, "mockup listening");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn health() -> Json<Value> {
    Json(json!({"ok": true, "service": "mockup"}))
}

async fn echo(headers: HeaderMap, body: axum::body::Bytes) -> Json<Value> {
    let mut h = serde_json::Map::new();
    for (k, v) in &headers {
        h.insert(
            k.as_str().to_string(),
            Value::String(v.to_str().unwrap_or("<bin>").to_string()),
        );
    }
    Json(json!({
        "headers": h,
        "body_len": body.len(),
        "body": String::from_utf8_lossy(&body),
    }))
}

fn mode<'a>(headers: &'a HeaderMap, state: &'a AppState) -> &'a str {
    headers
        .get("x-mock-mode")
        .and_then(|v| v.to_str().ok())
        .or_else(|| (!state.mode.is_empty()).then_some(state.mode.as_str()))
        .unwrap_or("ok")
}

fn tool_mode<'a>(headers: &'a HeaderMap, state: &'a AppState) -> &'a str {
    headers
        .get("x-mock-tool")
        .and_then(|v| v.to_str().ok())
        .or_else(|| (!state.tool.is_empty()).then_some(state.tool.as_str()))
        .unwrap_or("")
}

async fn chat(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let m = mode(&headers, &state).to_string();
    match m.as_str() {
        "429-short" => return too_many(5, "short window").into_response(),
        "429-day" => return too_many(86400, "Free usage limit reached").into_response(),
        "403-shape" => return (
            StatusCode::FORBIDDEN,
            Json(
                json!({"type":"error","error":{"type":"FreeTierError","message":"shape refused"}}),
            ),
        )
            .into_response(),
        "400" => return (
            StatusCode::BAD_REQUEST,
            Json(json!({"type":"error","error":{"type":"InvalidRequestError","message":"bad payload"}})),
        )
            .into_response(),
        "500" => return (StatusCode::INTERNAL_SERVER_ERROR, "upstream exploded").into_response(),
        _ => {}
    }

    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let tm = tool_mode(&headers, &state).to_string();
    if stream {
        sse_response(&tm).into_response()
    } else {
        Json(json!({
            "id":"chatcmpl-mock",
            "object":"chat.completion",
            "model": body.get("model").cloned().unwrap_or(json!("mock")),
            "choices":[{
                "index":0,
                "message":{"role":"assistant","content":"mock ok"},
                "finish_reason":"stop"
            }],
            "usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}
        }))
        .into_response()
    }
}

fn too_many(secs: u64, msg: &str) -> Response {
    let mut resp = (
        StatusCode::TOO_MANY_REQUESTS,
        Json(json!({"type":"error","error":{"type":"FreeUsageLimitError","message":msg}})),
    )
        .into_response();
    resp.headers_mut().insert(
        header::RETRY_AFTER,
        HeaderValue::from_str(&secs.to_string()).unwrap(),
    );
    resp
}

fn sse_response(
    tool_mode: &str,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let mut chunks: Vec<String> = Vec::new();
    chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}).to_string());
    match tool_mode {
        "split" => {
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_mock","type":"function","function":{"name":"read","arguments":""}}]},"finish_reason":null}]}).to_string());
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"_file","arguments":"{\"path\":"}}]},"finish_reason":null}]}).to_string());
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"D:/x\"}"}}]},"finish_reason":null}]}).to_string());
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}).to_string());
        }
        "empty" => {
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_mock","type":"function","function":{"name":"read","arguments":""}}]},"finish_reason":null}]}).to_string());
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}).to_string());
        }
        "undeclared" => {
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_mock","type":"function","function":{"name":"not_declared","arguments":"{}"}}]},"finish_reason":null}]}).to_string());
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}).to_string());
        }
        "finish-content" => {
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"tail"},"finish_reason":null}]}).to_string());
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}).to_string());
        }
        _ => {
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"mock ok"},"finish_reason":null}]}).to_string());
            chunks.push(json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}).to_string());
        }
    }
    chunks.push("[DONE]".to_string());
    let events = chunks.into_iter().map(|c| Ok(Event::default().data(c)));
    Sse::new(futures_util::stream::iter(events))
}
