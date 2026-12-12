# Responses adapter: intentional deviations from the Go oracle

Scope: the inbound `/v1/responses` adapter in `crates/responses`. The oracle is
`D:/src/ai-router` (`internal/gateway/responses_in.go`,
`internal/stream/stream.go`), pinned in
`port/judge/gen/responses_oracle/README.md`; the golden is
`crates/responses/tests/fixtures/go_oracle_matrix.json`, consumed by
`crates/responses/tests/oracle_matrix.rs`.

Request bodies and non-stream Response objects match the oracle field for
field. The five stream-shape deviations below are deliberate supersets or a
more-consistent close; `oracle_matrix.rs:143-260` asserts that every Go event
is still present (in order for text-only turns), that `sequence_number` is
contiguous, and that the terminal Response object, status, delta/done text and
usage match.

## 1. Tool-call event order and `function_call_arguments.done`

- rr-responses emits a function call's `response.output_item.added` before its
  argument deltas (`crates/responses/src/stream.rs:520-555`) and emits
  `response.function_call_arguments.done` at close
  (`crates/responses/src/stream.rs:673-685`).
- Go streams argument deltas before any function-call item exists and emits
  `output_item.added`/`done` only when the turn closes
  (`internal/gateway/responses_in.go:1075-1081`, `1155-1172`); it never emits
  `function_call_arguments.done`.
- Safety: the Go event set remains present; the additional events make the
  stream self-describing and spec-shaped, and the terminal object, status and
  usage are identical. Test evidence: fixture cases `chat_sse_tool_call`,
  `chat_sse_split_tool_arguments`; adapter tests
  `stream_split_tool_name_is_not_emitted_until_complete`
  (`tests/adapter.rs:427`).

## 2. `error` event before `response.failed`, terminating on error

- rr-responses emits a top-level `error` event and then `response.failed`,
  setting `terminal` (`crates/responses/src/stream.rs:808-827`).
- Go records the error, keeps scanning the upstream stream, and emits only
  `response.failed` at close
  (`internal/gateway/responses_in.go:1024-1030`, `1177-1183`).
- Safety: failed status, error object, output and usage match the oracle; the
  extra `error` event is the OpenAI spec shape, and terminating avoids
  publishing deltas after a terminal failure. Test evidence: fixture cases
  `chat_sse_error_chunk`, `json_error_with_usage`; adapter test
  `stream_error_becomes_error_and_failed` (`tests/adapter.rs:519`).

## 3. Tool-name and argument fragment assembly

- rr-responses stitches split names and arguments: `merge_name` ignores a
  repeated full/prefix/suffix fragment and appends the next fragment
  (`crates/responses/src/stream.rs:888`); `merge_args` treats a full blob as a
  supersede and ignores repeated prefixes
  (`crates/responses/src/stream.rs:907`).
- Go overwrites the name with the latest fragment
  (`internal/gateway/responses_in.go:1043-1044`) and blindly appends every
  argument fragment (`internal/gateway/responses_in.go:1058,1075`), so a
  repeated full blob or re-sent prefix corrupts the arguments.
- Safety: for normal monotonic fragments both produce the same string; for
  repeats, rr keeps valid JSON instead of duplicating it. Test evidence:
  `stream_split_tool_arguments_are_joined_exactly` (`tests/adapter.rs:394`),
  `stream_split_tool_name_is_not_emitted_until_complete`
  (`tests/adapter.rs:427`), `stream_repeated_partial_name_prefix_is_ignored`
  (`tests/adapter.rs:459`); fixture cases `chat_sse_split_tool_arguments`,
  `chat_sse_arguments_before_name`, `chat_sse_id_only_then_arguments`.

## 4. Missing streamed tool arguments close as `{}`

- rr-responses normalizes an argument-less call to `{}` before closing it
  (`crates/responses/src/stream.rs:648-653`).
- Go forwards the empty string (`internal/gateway/responses_in.go:1161-1172`).
- Safety: both are valid Responses `function_call` payloads; `{}` is what tool
  handlers expect and what the adapter already guarantees for non-stream calls.
  Calls that carry arguments are untouched. Test evidence: the terminal
  function-call assertions in `oracle_matrix.rs:225-260` and the adapter
  empty-argument test.

## 5. Whitespace-only text before tool calls keeps the streamed message item

- rr-responses emits a message item as soon as any non-empty text delta arrives
  (including `"\n"`) and closes it at turn end
  (`crates/responses/src/stream.rs:585-640`).
- Go suppresses the message from the final output when the trimmed text is
  empty and tool calls exist (`internal/gateway/responses_in.go:1103`), after
  having already streamed its deltas.
- Safety: rr never leaves an added/delta item unclosed; the divergence is at
  most an empty/whitespace message item, while status, tool calls and usage
  match. Fixture coverage: text-with-tools is exercised by the differential
  parity run and the terminal-object comparison; the oracle stream cases in
  `go_oracle_matrix.json` pin the non-whitespace paths.

## Adjacent non-stream extension: malformed upstream chat bodies

This is not one of the five stream-shape deviations, but it is intentional.
rr-responses reads text/refusal parts from non-string message content and
ignores non-array `tool_calls` (`crates/responses/src/stream.rs:310-335`),
preserving usable output. Go decodes the synthesized non-SSE body into strict
Go structs (`internal/gateway/responses_in.go:914-937`); a type mismatch leaves
the decoded struct zero-valued, producing an empty completed Response. Only
malformed upstream bodies that Go silently empties are affected; well-formed
oracle cases are field-for-field identical.

No Go behavior was dropped for this slice; there is no `docs/DROPPED.md`
change associated with these deviations.
