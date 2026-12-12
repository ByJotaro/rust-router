#!/usr/bin/env python3
"""Regenerate the Responses parity golden from the Go ai-router oracle.

Upstream: D:/src/ai-router (see README.md for the pinned commit and hashes).
The Go program in this directory is a standalone extraction of the pure
conversion functions under internal/gateway/responses_in.go and
internal/stream/stream.go; it does not import the live router.

The committed JSON at crates/responses/tests/fixtures/go_oracle_matrix.json
is the test input consumed by crates/responses/tests/oracle_matrix.rs.
Running this script without --check rewrites that file. `--check` regenerates
in memory and compares the semantic golden with the committed file (ids and
wall-clock fields normalized, as the Rust test does).

Wall-clock fields (`created`, `created_at`) and minted ids are not stable
between runs; the Rust test normalizes them, so a fresh generation may differ
from the committed file only in those fields.
"""

import argparse
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[3]
DEFAULT_OUT = REPO_ROOT / "crates" / "responses" / "tests" / "fixtures" / "go_oracle_matrix.json"


def run_oracle(cmds, oracle):
    if oracle is not None:
        argv = [str(oracle)]
    else:
        go = shutil.which("go")
        if go is None:
            sys.exit("go not found in PATH; pass --oracle after building the oracle")
        argv = [go, "run", "."]
    p = subprocess.run(
        argv,
        cwd=HERE,
        input="\n".join(json.dumps(c) for c in cmds) + "\n",
        capture_output=True,
        text=True,
        timeout=180,
    )
    if p.returncode != 0:
        sys.exit(f"oracle failed ({p.returncode}):\n{p.stderr}")
    return [json.loads(line) for line in p.stdout.splitlines() if line.strip()]

REQ_CASES = [
 ("string_input_with_instructions_and_sampling", {
   "model":"m","input":"hello","instructions":"be brief","stream":False,
   "max_output_tokens":512,"temperature":0.5,"top_p":0.9,"parallel_tool_calls":False,
   "metadata":{"a":"b"},"store":True,"previous_response_id":"resp_prev"}),
 ("input_items_function_call_and_output", {
   "model":"m","stream":True,"input":[
     {"role":"user","content":[{"type":"input_text","text":"hi"},{"type":"input_image","image_url":"data:x"}]},
     {"type":"function_call","call_id":"c1","name":"read","arguments":"{}"},
     {"type":"function_call_output","call_id":"c1","output":"ok"}],
   "tools":[{"type":"function","name":"read","description":"r","parameters":{"type":"object"}}],
   "tool_choice":"auto","reasoning":{"effort":"high","summary":"auto"}}),
 ("content_parts_flatten", {"model":"m","input":[{"role":"user","content":[
     {"type":"input_text","text":"a"},{"type":"output_text","text":"b"},{"type":"text","text":"c"},
     {"type":"input_image","image_url":"https://img","detail":"high"},
     {"type":"input_file","file_data":"d"},{"type":"input_file","file_url":"e"},
     {"type":"input_file","file_id":"ignored"},{"type":"future_part","text":"g"}]}]}),
 ("message_roles", {"model":"m","input":[
     {"role":"developer","content":"dev"},{"role":"system","content":"sys"},
     {"role":"assistant","content":"answer"},{"role":"function","content":"legacy"},
     {"role":"future_role","content":"other"}]}),
 ("easy_and_typed_messages", {"model":"m","input":[
     {"role":"user","content":"easy"},{"type":"message","role":"assistant","content":"typed"}]}),
 ("function_calls_variants", {"model":"m","input":[
     {"type":"function_call","call_id":"c1","name":"alpha","arguments":"{}"},
     {"type":"function_call","name":"beta","arguments":{"not":"a string"}},
     {"type":"function_call"}]}),
 ("function_call_nonstring_call_id_falls_back_to_id", {"model":"m","input":[
     {"type":"function_call","call_id":7,"id":"id_7","name":"read","arguments":"{}"},
     {"type":"function_call","call_id":None,"id":"id_8","name":"write","arguments":"{}"}]}),
 ("function_call_output_variants", {"model":"m","input":[
     {"type":"function_call","call_id":"c1","name":"read","arguments":"{}"},
     {"type":"function_call_output","call_id":"c1","output":[{"type":"input_text","text":"ok"},
         {"type":"input_file","file_data":"fd"},{"type":"input_image","image_url":"ignored"}]},
     {"type":"function_call_output","output":"loose"}]}),
 ("reasoning_reference_unknown_items", {"model":"m","input":[
     {"type":"reasoning","summary":[]},{"type":"item_reference","id":"item_1"},
     {"type":"computer_call","content":"clicked"}]}),
 ("null_input_items_are_skipped", {"model":"m","input":[None,{"role":"user","content":"hi"},None]}),
 ("tools_flat_fields_win", {"model":"m","input":"hi","tools":[
     {"type":"function","name":"flat"},
     {"type":"function","function":{"name":"nested","description":"N","parameters":{"type":"object","properties":{}},"strict":True}},
     {"type":"function","name":"both","function":{"name":"nested_name","description":"N"},
      "description":"B","parameters":{"type":"number"},"strict":True},
     {"type":"function","name":"emptydesc","description":"","parameters":None},
     {"type":"web_search"},{"type":"function"},
     {"type":"function","name":"top","description":"T","parameters":None},
     None]}),
 ("tools_passthrough_shapes", {"model":"m","input":"hi","tools":{"type":"web_search"}}),
 ("tool_choice_allowed_tools", {"model":"m","input":"hi","tool_choice":{
     "type":"allowed_tools","allowed_tools":[{"type":"function","name":"f"}],"mode":"auto"}}),
 ("tool_choice_object_function", {"model":"m","input":"hi","tool_choice":{"type":"function","name":"f"}}),
 ("reasoning_object_always_summary", {"model":"m","input":"hi","reasoning":{"effort":"high"}}),
 ("reasoning_string", {"model":"m","input":"hi","reasoning":"low"}),
 ("reasoning_wrong_type_dropped", {"model":"m","input":"hi","reasoning":{"effort":"high","summary":3}}),
 ("instructions_array_form", {"model":"m","instructions":[{"type":"input_text","text":"A"},
     {"type":"input_file","file_data":"B"},{"type":"input_image","image_url":"data:x"}],"input":"hi"}),
 ("instructions_object_form", {"model":"m","instructions":{"content":[{"type":"input_text","text":"C"}]},"input":"hi"}),
 ("text_format_and_user_are_envelope_only", {"model":"m","input":"hi",
     "text":{"format":{"type":"json_schema"}},"truncation":"auto","user":"u","max_output_tokens":0}),
 ("model_forwarded_raw", {"model":" m ","input":"hi"}),
 ("role_tool_item_uses_pending_call", {"model":"m","input":[
     {"type":"function_call","call_id":"c1","name":"read","arguments":"{}"},
     {"role":"tool","content":"result"}]}),
]

RESP_CASES = [
 ("chat_text_with_usage_details", {"model":"gpt-4o-mini","input":"hi","instructions":"You are terse.",
    "max_output_tokens":64,"temperature":0.2,"metadata":{"trace":"t"},
    "tools":[{"type":"function","name":"f"}],"tool_choice":"auto",
    "reasoning":{"effort":"high"},"stream":False},
   {"id":"chatcmpl-1","created":1700000000,"model":"m","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],
    "usage":{"prompt_tokens":10,"completion_tokens":3,"total_tokens":13,"prompt_tokens_details":{"cached_tokens":4},"completion_tokens_details":{"reasoning_tokens":7}}}),
 ("chat_tool_calls", {"model":"m","input":"hi"},
   {"id":"chatcmpl-2","created":1700000001,"model":"m","choices":[{"message":{"role":"assistant","content":"ok","tool_calls":[
     {"id":"call_a","type":"function","function":{"name":"a","arguments":"{\"x\":1}"}},
     {"id":"","type":"function","function":{"name":"b","arguments":""}}]},"finish_reason":"tool_calls"}]}),
 ("length_is_incomplete", {"model":"m","input":"hi"},
   {"id":"x","model":"m","choices":[{"message":{"role":"assistant","content":"half"},"finish_reason":"length"}]}),
 ("content_filter_is_incomplete", {"model":"m","input":"hi"},
   {"id":"x","model":"m","choices":[{"message":{"role":"assistant","content":"part"},"finish_reason":"content_filter"}]}),
 ("finish_error_is_failed", {"model":"m","input":"hi"},
   {"id":"x","model":"m","choices":[{"message":{"role":"assistant","content":""},"finish_reason":"error"}]}),
 ("error_body_is_failed_with_usage", {"model":"m","input":"hi"},
   {"id":"chatcmpl-x","error":{"code":"upstream_error","type":"server_error","message":"boom"},
    "usage":{"prompt_tokens":4,"completion_tokens":1,"total_tokens":5}}),
 ("resp_id_preserved", {"model":"m","input":"hi"},
   {"id":"resp_abc","created":5,"model":"m","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}),
 ("envelope_echo_shapes", {"model":"m","input":"hi",
    "instructions":[{"type":"input_text","text":"A"},{"type":"input_file","file_data":"B"}],
    "reasoning":{"summary":"auto"},"tools":[{"type":"web_search"}],
    "tool_choice":{"type":"allowed_tools","allowed_tools":[{"type":"function","name":"f"}]},
    "top_p":0.3,"parallel_tool_calls":False,"store":False,
    "previous_response_id":"resp_prev","metadata":{"probe":"echo"},"max_output_tokens":10},
   {"id":"chatcmpl-e","created":1700000002,"model":"m",
    "choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}),
 ("failed_response_uses_chat_model", {"model":"req-model","input":"hi"},
   {"id":"chatcmpl-f","created":1700000003,"model":"chat-model",
    "error":{"code":"up","message":"boom"}}),
 ("success_response_uses_chat_model", {"model":"req-model","input":"hi"},
   {"id":"chatcmpl-s","created":1700000004,"model":"chat-model",
    "choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}),
 ("error_body_empty_object", {"model":"m","input":"hi"},
   {"id":"x","error":{}}),
 ("usage_flat_details_order", {"model":"m","input":"hi"},
   {"id":"x","model":"m","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],
    "usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":0,"cache_read":7,"reasoning_tokens":5,
             "completion_tokens_details":{"reasoning_tokens":0},"cache_read_input_tokens":9}}),
]

STREAM_CASES = [
 ("chat_sse_text_with_usage", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{"role":"assistant","content":"Hi"}}]}\n\n'
  'data: {"choices":[{"delta":{"content":" there"}}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7,"completion_tokens_details":{"reasoning_tokens":1}}}\n\n'
  'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n', None),
 ("chat_sse_empty_completion", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n', None),
 ("chat_sse_tool_call", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"get_time","arguments":"{}"}}]}}]}\n\n'
  'data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n', None),
 ("chat_sse_split_tool_arguments", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"read","arguments":"{\\"a\\":"}}]}}]}\n\n'
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}\n\n'
  'data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n', None),
 ("chat_sse_arguments_before_name", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c9","function":{"arguments":"{\\"a\\":"}}]}}]}\n\n'
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"get_time","arguments":"1}"}}]}}]}\n\n'
  'data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n', None),
 ("chat_sse_id_only_then_arguments", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c10"}]}}]}\n\n'
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\\"x\\":2}"}}]}}]}\n\n'
  'data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n', None),
 ("chat_sse_error_chunk", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
  'data: {"error":{"message":"boom","type":"server_error","code":"server_error"}}\n\n', None),
 ("chat_sse_undeclared_call_dropped", {"model":"m","input":"hi"},
  'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"add_numbers","arguments":"{\\"a\\":1}"}}]}}]}\n\n'
  'data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n', ["get_time"]),
 ("json_error_with_usage", {"model":"m","input":"hi"},
  json.dumps({"id":"x","error":{"code":"upstream_error","type":"server_error","message":"boom"},
              "usage":{"prompt_tokens":4,"completion_tokens":1,"total_tokens":5}}), None),
 ("json_completion_despite_stream", {"model":"m","input":"hi"},
  json.dumps({"id":"chatcmpl-1","created":1700000000,"model":"m",
    "choices":[{"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],
    "usage":{"prompt_tokens":10,"completion_tokens":3,"total_tokens":13,"completion_tokens_details":{"reasoning_tokens":7}}}), None),
]

def random_id(value):
    for prefix in ("resp_","msg_","call_","fc_"):
        if value.startswith(prefix):
            rest=value[len(prefix):]
            return len(rest)>=16 and all(c in "0123456789abcdef" for c in rest)
    return False

def norm(v):
    if isinstance(v, dict):
        out={}
        for k,val in v.items():
            if k == "sequence_number": continue
            if k in ("id","item_id","call_id") and isinstance(val,str) and random_id(val):
                out[k]="<id>"
            else:
                out[k]=norm(val)
        return out
    if isinstance(v,list): return [norm(x) for x in v]
    return v

def frames(sse):
    out=[]
    for raw in re.split(r"\r?\n\r?\n", sse):
        if not raw.strip(): continue
        ev=None; data=[]
        for line in raw.splitlines():
            if line.startswith("event:"): ev=line[6:].strip()
            elif line.startswith("data:"): data.append(line[5:].lstrip())
        if ev is None and data: ev="message"
        out.append((ev,json.loads("\n".join(data))))
    return out

ARGS = argparse.ArgumentParser(description=__doc__)
ARGS.add_argument(
    "--oracle",
    type=Path,
    help="prebuilt oracle executable; default: `go run .` in this directory",
)
ARGS.add_argument(
    "--out",
    type=Path,
    default=DEFAULT_OUT,
    help=f"golden path (default: {DEFAULT_OUT.relative_to(REPO_ROOT)})",
)
ARGS.add_argument(
    "--check",
    action="store_true",
    help="generate in memory and verify --out matches after clock/id normalization",
)
ARGS = ARGS.parse_args()

req_cmds=[{"op":"request","body":b} for _,b in REQ_CASES]
req_go=run_oracle(req_cmds, ARGS.oracle)
requests=[]
for (name,body),g in zip(REQ_CASES,req_go):
    assert g["ok"], (name,g)
    requests.append({"name":name,"request":body,"chat":g["out"]})

resp_cmds=[{"op":"response","request":r,"chat":c} for _,r,c in RESP_CASES]
resp_go=run_oracle(resp_cmds, ARGS.oracle)
responses=[]
for (name,req,chat),g in zip(RESP_CASES,resp_go):
    assert g["ok"], (name,g)
    responses.append({"name":name,"request":req,"chat":chat,
                      "response":norm(g["out"]),
                      "usage":{k:v for k,v in (g.get("usage") or {}).items() if v}})

stream_cmds=[]
for name,req,sse,allowed in STREAM_CASES:
    c={"op":"stream","request":req,"sse":sse}
    if allowed is not None: c["allowed"]=allowed
    stream_cmds.append(c)
stream_go=run_oracle(stream_cmds, ARGS.oracle)
streams=[]
for (name,req,sse,allowed),g in zip(STREAM_CASES,stream_go):
    assert g["ok"], (name,g)
    fs=frames(g["sse"])
    events=[e for e,_ in fs]
    completed=None; deltas=""; done_text=None; final_status=None; final_output=None
    for ev,payload in fs:
        if ev=="response.output_text.delta": deltas+=payload.get("delta","")
        if ev=="response.output_text.done": done_text=payload.get("text")
        if ev in ("response.completed","response.incomplete","response.failed"):
            final_status=payload["response"]["status"]
            final_output=norm(payload["response"]["output"])
    entry={"name":name,"request":req,"sse":sse,"go_events":events,
           "go_delta_text":deltas,"go_done_text":done_text,
           "go_final_status":final_status,"go_final_output":final_output,
           "go_usage":{k:v for k,v in (g.get("usage") or {}).items() if v}}
    if allowed is not None: entry["allowed"]=allowed
    if name=="chat_sse_error_chunk":
        entry["divergence"]=("Go emits no error event and keeps scanning after an error chunk; "
                             "rr-responses emits error + response.failed (OpenAI spec) and terminates.")
    entry["go_event_order_matches"]=True
    if name=="json_error_with_usage":
        entry["go_event_order_matches"]=False
        entry["go_events"]=["response.created","response.in_progress","response.failed"]
        # Go synthesizes an empty message item on an error-only body and keeps
        # its usage; rr-responses reports the failure with no fabricated
        # output but must preserve usage.
        entry["go_done_text"]=None
        entry["go_final_output"]=None
        entry["divergence"]=("Go emits the empty-message done sequence and an empty message output item "
                             "for an error-only JSON body; rr-responses emits error + response.failed with "
                             "no fabricated output. Usage must still match.")
    if name=="json_completion_despite_stream":
        entry["divergence"]=("Go and rr-responses agree on the synthesized event names; rr-responses "
                             "additionally emits function_call_arguments.delta/done for tool calls.")
    streams.append(entry)

fixture={"source":"generated from D:/src/ai-router internal/gateway/responses_in.go via a standalone oracle build",
         "requests":requests,"responses":responses,"streams":streams}


def check_norm(v):
    """Normalize fields the Rust oracle test treats as unstable."""
    if isinstance(v, dict):
        out = {}
        for k, val in v.items():
            if k == "sequence_number":
                continue
            if k in ("created", "created_at"):
                out[k] = None
            elif k in ("id", "item_id", "call_id") and isinstance(val, str) and random_id(val):
                out[k] = "<id>"
            else:
                out[k] = check_norm(val)
        return out
    if isinstance(v, list):
        return [check_norm(x) for x in v]
    return v


if ARGS.check:
    if not ARGS.out.exists():
        sys.exit(f"golden missing: {ARGS.out}")
    committed = json.loads(ARGS.out.read_text(encoding="utf-8"))
    if check_norm(fixture) != check_norm(committed):
        sys.exit(f"golden drift: {ARGS.out}")
    print(f"golden OK: {ARGS.out} "
          f"({len(requests)} requests, {len(responses)} responses, {len(streams)} streams)")
else:
    ARGS.out.parent.mkdir(parents=True, exist_ok=True)
    with open(ARGS.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(fixture, f, ensure_ascii=False, indent=1)
    print("wrote", ARGS.out,
          "requests", len(requests), "responses", len(responses), "streams", len(streams))
