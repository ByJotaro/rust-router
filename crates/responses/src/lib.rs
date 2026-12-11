//! rr-responses: OpenAI Responses API <-> Chat Completions adapter.
//!
//! Pure protocol transformation; the gateway supplies the transport and
//! streaming sinks. No provider-specific policy (gate shaping, pool routing,
//! tool filtering) lives here.
//!
//! # Forward direction (Responses client -> chat upstream)
//!
//! * [`translate_request`] parses a Responses request and returns a chat body.
//! * [`chat_completion_to_response`] maps a non-stream `chat.completion` to a
//!   Response object.
//! * [`ChatToResponsesStream`] maps `chat.completion.chunk` SSE frames to
//!   Responses SSE events, including split tool-call arguments, usage and
//!   finish frames that also carry content.
//!
//! # Inverse direction (chat client -> Responses upstream)
//!
//! * [`chat_request_to_responses`] maps a chat request body to Responses.
//! * [`responses_object_to_chat_completion`] maps a whole Response object.
//! * [`ResponsesToChatStream`] maps Responses SSE to chat-completion SSE.
//!
//! Every function returns [`AdapterError`] instead of panicking. Unknown
//! top-level request fields are ignored; unknown input item types are read as
//! messages (Go parity), and only a request with no usable input is rejected.

mod error;
mod ids;
mod inverse;
mod inverse_stream;
mod model;
mod request;
mod response;
mod stream;

pub use error::{AdapterError, ErrorKind};
pub use inverse::{
    chat_request_to_responses, infer_error_status, responses_object_to_chat_completion,
    usage_from_responses, ChatCompletionOutcome,
};
pub use inverse_stream::ResponsesToChatStream;
pub use model::{
    parse_request, ChatRequestOptions, MaxTokensField, ResponseContext, ResponsesRequest,
};
pub use request::to_chat;
pub use response::{chat_completion_to_response, error_response_document, ErrorDetail, Usage};
pub use stream::{event_frame, parse_event_frame, ChatToResponsesStream};

use serde_json::Value;

/// Serialize a JSON value compactly. `Value` is finite by construction, so
/// this cannot fail; it exists so callers do not reach for `unwrap`.
pub fn json_bytes(value: &Value) -> Vec<u8> {
    value.to_string().into_bytes()
}

/// High-level integration helper: one Responses request body -> chat body.
pub fn translate_request(
    request_body: &[u8],
    options: &ChatRequestOptions,
) -> Result<Vec<u8>, AdapterError> {
    let request = parse_request(request_body)?;
    let chat = to_chat(&request, options)?;
    Ok(json_bytes(&chat))
}

/// High-level integration helper: Responses request + `chat.completion`
/// body -> Response object body.
pub fn translate_response(request_body: &[u8], chat_body: &[u8]) -> Result<Vec<u8>, AdapterError> {
    let request = parse_request(request_body)?;
    let ctx = ResponseContext::from_request(&request);
    let response = chat_completion_to_response(chat_body, &ctx)?;
    Ok(json_bytes(&response))
}

/// High-level integration helper: begin a streaming Response translator.
pub fn begin_response_stream(request_body: &[u8]) -> Result<ChatToResponsesStream, AdapterError> {
    let request = parse_request(request_body)?;
    Ok(ChatToResponsesStream::new(ResponseContext::from_request(
        &request,
    )))
}

/// Inverse helper: chat request -> Responses request bytes.
pub fn translate_chat_request(chat_body: &[u8]) -> Result<Vec<u8>, AdapterError> {
    let body = chat_request_to_responses(chat_body)?;
    Ok(json_bytes(&body))
}

/// Inverse helper: Responses object -> chat completion outcome.
pub fn translate_responses_response(
    responses_body: &[u8],
    fallback_model: Option<&str>,
) -> Result<ChatCompletionOutcome, AdapterError> {
    responses_object_to_chat_completion(responses_body, fallback_model)
}

/// Crate identity used by startup logs.
pub const CRATE: &str = "rr-responses";
