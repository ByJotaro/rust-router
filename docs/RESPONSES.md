# rr-responses — OpenAI Responses API adapter

`crates/responses` is the pure protocol layer between the OpenAI Responses
API (`POST /v1/responses`, `POST /responses`) and Chat Completions. It has no
network, routing, pool or provider-policy code: the gateway owns transport and
feeds bytes in and frames out.

## Public surface

| Function / type | Direction | Purpose |
|---|---|---|
| `parse_request(&[u8]) -> ResponsesRequest` | request | Parse + validate one Responses body |
| `to_chat(&ResponsesRequest, &ChatRequestOptions)` | request | Build the chat body |
| `translate_request(&[u8], &ChatRequestOptions) -> Vec<u8>` | request | Parse + map + serialize |
| `chat_completion_to_response(&[u8], &ResponseContext)` | response | `chat.completion` -> Response object |
| `translate_response(request, chat) -> Vec<u8>` | response | Parse request for echo + map |
| `ChatToResponsesStream` | streaming | Chat SSE -> Responses SSE state machine |
| `begin_response_stream(request) -> ChatToResponsesStream` | streaming | High-level constructor |
| `chat_request_to_responses(&[u8]) -> Value` | inverse request | Chat body -> Responses body |
| `responses_object_to_chat_completion(&[u8], model)` | inverse response | Response object -> chat completion or failure |
| `ResponsesToChatStream` | inverse streaming | Responses SSE -> chat SSE |
| `ErrorDetail`, `Usage`, `AdapterError` | shared | Error/usage values and typed errors |

`AdapterError` carries `ErrorKind::{InvalidRequest, Unsupported, InvalidJson}`,
`http_status() == 400`, and OpenAI `type`/`code` strings. No adapter path
panics on unknown fields.

## Request mapping (Responses -> chat)

| Responses | Chat |
|---|---|
| `model` | `model` (required) |
| `instructions` string / content array | one leading `system` message |
| `input` string | one `user` message |
| `{role, content}` / `{type:"message", role, content}` | one chat message |
| content parts `input_text` / `output_text` / `text` | text concatenated into the message content |
| `input_image` | `image_url` content part (detail preserved) |
| `input_file` with `file_data`/`file_id`/`filename` | chat `file` content part; `file_url` becomes text |
| `function_call` items | assistant `tool_calls`; consecutive calls share one assistant message |
| `function_call_output` | `tool` message with `tool_call_id` (missing ids reuse the preceding call, else a matching call item is synthesized) |
| `reasoning` item | dropped (model-internal, not a chat turn) |
| `tools` flat `{type,name,description,parameters,strict}` | nested `{type:"function",function:{...}}`; non-function tools pass through |
| `tool_choice` `auto`/`none`/`required` | same string |
| `tool_choice` `{type:"function",name}` | `{type:"function",function:{name}}` |
| `max_output_tokens` | `max_completion_tokens` by default; `MaxTokensField::MaxTokens` selects `max_tokens` |
| `temperature`, `top_p` | same |
| `stream` | same; `ChatRequestOptions::force_stream` forces `true` |
| `parallel_tool_calls` | same |
| `metadata`, `user` | same where the chat body accepts them |
| `reasoning.effort` / `reasoning_effort` | chat `reasoning_effort` plus a `reasoning` object |

Unknown **top-level** fields are ignored so a newer OpenAI field cannot break
a request. Unknown input-item types are rejected explicitly.

### Explicitly unsupported

* `previous_response_id` (non-empty): the gateway is stateless; a chained id
  would silently lose context. Error: `unsupported_feature`.
* `store: true`: the gateway cannot store responses. `store:false` or an
  omitted field is accepted; the response envelope reports `store:false`.
* `item_reference` input items and unknown item types (`computer_call`,
  `web_search_call`, ...): `unsupported_feature`.
* `max_output_tokens <= 0`: `invalid_request`.
* Empty string input / empty message set: `invalid_request`.

`max_output_tokens` is passed through unchanged (the provider decides its
ceiling). The inverse direction preserves the chat value it receives.

## Non-stream response mapping (chat -> Response)

`chat_completion_to_response` builds the same object shape carried by
`response.created`/`response.completed`:

* `id` = `resp_<hex>` (a chat id already starting with `resp_` is preserved);
* `created_at` = chat `created` (or now), `object` = `response`;
* `status`:
  * `completed` for normal stops and `tool_calls`;
  * `incomplete` + `incomplete_details.reason = "max_output_tokens"` for
    `finish_reason:"length"`;
  * `incomplete` + `"content_filter"` for `finish_reason:"content_filter"`;
  * `failed` + `error` for an upstream error body or `finish_reason:"error"`.
* `output`:
  * message item (`msg_...`) with `output_text` parts and `annotations: []`;
    refusal parts stay `refusal`;
  * `function_call` items (`fc_...`) with `call_id`, `name`, `arguments`; a
    chat tool id is preserved as `call_id`;
* `usage`: `input_tokens`, `output_tokens`, `total_tokens`,
  `input_tokens_details.cached_tokens`, `output_tokens_details.reasoning_tokens`;
* request echo: `instructions`, `tools`, `tool_choice`,
  `parallel_tool_calls`, `temperature`, `top_p`, `reasoning`, `text`,
  `truncation`, `metadata`, `user`, `max_output_tokens`, `store:false`,
  `previous_response_id:null`.

An upstream `{"error":{...}}` body or a completion with no choices becomes a
`failed` Response object instead of a fake success.

## Streaming mapping (chat SSE -> Responses SSE)

`ChatToResponsesStream` accepts arbitrary byte chunks (frames split anywhere),
buffers complete SSE frames, and emits complete `event:` + `data:` frames:

```
response.created
response.in_progress
response.output_item.added        (message, output_index 0)
response.content_part.added
response.output_text.delta        (one per content delta)
response.output_text.done         (full accumulated text)
response.content_part.done
response.output_item.done
response.completed                (full Response object + usage)
```

Function calls emit `response.output_item.added` with the call id/name,
`response.function_call_arguments.delta` per fragment,
`response.function_call_arguments.done` with the joined arguments, and
`response.output_item.done` with the full `function_call` item. The completed
Response carries the same items.

Properties:

* text is appended in arrival order; the terminal chunk (`finish()`/`[DONE]`)
  never drops a delta, including a chat frame that carries **both**
  `delta.content` and `finish_reason`;
* split tool arguments are concatenated exactly once (a full-arguments blob
  after deltas is recognised as a repeat, not appended);
* text and tool calls can coexist; output indexes follow emission order;
* `finish_reason:"length"`/`"content_filter"` -> `response.incomplete`;
  `"error"` -> `response.failed`;
* an SSE error chunk (`{"error":{...}}` or `{"type":"error",...}`) emits an
  `error` event followed by `response.failed`; later bytes are ignored;
* each event has `type` and a monotonic `sequence_number`;
* a non-SSE `chat.completion` body returned despite `stream:true` can be fed
  to `push_json_completion`, which synthesizes the same event sequence;
* malformed individual frames are skipped rather than corrupting the turn.

The gateway only has to call `start()` (optional; `push` does it), feed
chunks, and call `finish()` at EOF.

## Inverse mapping (chat -> Responses)

`chat_request_to_responses` converts messages, images, tool calls, tool
outputs, tools/tool_choice, output caps, reasoning, `response_format` and
sampling fields into a Responses request. `responses_object_to_chat_completion`
returns `ChatCompletionOutcome::Completion` or `Failure { http_status, body }`
(403 region/account gate, 429 rate limit, 504 timeout, 5xx, else 500).
`ResponsesToChatStream` relays Responses SSE deltas into chat-completion
chunks and can assemble one `chat.completion` via `completion()` for a
non-stream client.

## Gateway integration example

```rust
use rr_responses::{
    begin_response_stream, translate_request, translate_response,
    AdapterError, ChatRequestOptions,
};

/// Non-stream /v1/responses.
/// `call_upstream` is gateway policy: send `chat_body`, get the chat JSON
/// (or de-stream it when force_stream is used), return the bytes.
pub fn responses_non_stream(
    request_body: &[u8],
    call_upstream: impl FnOnce(&[u8]) -> Result<Vec<u8>, String>,
) -> Result<Vec<u8>, AdapterError> {
    let chat_body = translate_request(
        request_body,
        &ChatRequestOptions { force_stream: true, ..Default::default() },
    )?;
    let chat_response = call_upstream(&chat_body)
        .map_err(|e| AdapterError::invalid(format!("upstream: {e}")))?;
    translate_response(request_body, &chat_response)
}

/// Streaming /v1/responses: feed upstream chunks, write every returned frame.
pub fn responses_stream(
    request_body: &[u8],
    upstream_chunks: &[&[u8]],
    mut write: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), AdapterError> {
    let mut stream = begin_response_stream(request_body)?;
    for chunk in upstream_chunks {
        for frame in stream.push(chunk) {
            write(&frame).map_err(|e| AdapterError::invalid(format!("client: {e}")))?;
        }
    }
    for frame in stream.finish() {
        write(&frame).map_err(|e| AdapterError::invalid(format!("client: {e}")))?;
    }
    Ok(())
}
```

If the upstream answers plain JSON despite `stream:true`, call
`stream.push_json_completion(&body)` once and write the frames; do not feed
the JSON to `push`.

## Tests

`CARGO_TARGET_DIR=D:/rr-target-responses cargo test -p rr-responses` runs 27
integration tests. Golden fixtures live in `crates/responses/tests/fixtures`:

| Fixture | Covers |
|---|---|
| `request_text.json` | instructions, string input, max cap, temperature, unknown field |
| `request_tools.json` | input items, function calls/outputs, flat tools, named choice |
| `chat_text.json` | non-stream text + usage details |
| `chat_tool.json` | non-stream parallel tool calls |
| `stream_text.sse` | event order, usage, sequence numbers, byte-split frames |
| `stream_split_tool.sse` | split arguments joined exactly once |
| `stream_error.sse` | `error` + `response.failed`, terminal idempotence |
| `stream_finish_content.sse` | finish frame carrying content: no text loss |
| `stream_parallel_tools.sse` | interleaved parallel tool calls keep their indexes/arguments |
| `inverse_chat_request.json` | chat -> Responses request mapping |
| `responses_stream_text.sse` | Responses SSE -> chat SSE + assembled completion |
