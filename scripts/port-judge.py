#!/usr/bin/env python3
"""Differential judge for the P0 gateway contract (Go oracle vs rust-router).

The Go binary from port/UPSTREAM.lock and the Rust arouter run side by side on
isolated ports. Both are pointed at the same local mock upstreams; the judge
compares status, wire headers, JSON, SSE event order and tool-call reassembly.
No live port, no live config, no model output.

Exit 0 only when every case passes or has an explicitly allowed divergence.
A report is written under port/reports/.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LIVE_PORTS = {9001, 8787, 8750, 8751, 8752, 8753, 8754, 8755, 8756, 8757,
              8758, 8759, 8760, 8761, 8762, 8763, 8764, 8765, 8766, 8767,
              8768, 8769, 8250, 8251, 8252, 8253, 8254, 8255, 8256, 8257,
              8258, 8259, 8260, 8261, 8262, 8263, 8264, 8265, 8266, 8267,
              8268, 8269, 1080, 8118, 17890}

RUST_PORT = 19021
RUST_UI_PORT = 19022
GO_PORT = 19031
MOCK_OK = 19110
MOCK_429 = 19111
MOCK_TOOL = 19112
MOCK_400 = 19113
MOCK_500 = 19114
MOCK_403 = 19115
JUDGE_KEY = "sk-judge"
ADMIN_TOKEN = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

CONFIG_TEMPLATE = """server:
  host: 127.0.0.1
  port: {port}
  log_level: warn
admin_token: "{admin}"
providers:
  mock:
    type: openai-compatible
    base_url: http://127.0.0.1:{mock_ok}/v1
    api_keys: []
    auth_mode: none
    models: [mock-text]
    transport:
      mode: direct
  mock429:
    type: openai-compatible
    base_url: http://127.0.0.1:{mock_429}/v1
    api_keys: []
    auth_mode: none
    models: [mock-text]
    transport:
      mode: direct
  mocktools:
    type: openai-compatible
    base_url: http://127.0.0.1:{mock_tool}/v1
    api_keys: []
    auth_mode: none
    models: [mock-text]
    transport:
      mode: direct
  mock400:
    type: openai-compatible
    base_url: http://127.0.0.1:{mock_400}/v1
    api_keys: []
    auth_mode: none
    models: [mock-text]
    transport:
      mode: direct
  mock500:
    type: openai-compatible
    base_url: http://127.0.0.1:{mock_500}/v1
    api_keys: []
    auth_mode: none
    models: [mock-text]
    transport:
      mode: direct
  mock403:
    type: openai-compatible
    base_url: http://127.0.0.1:{mock_403}/v1
    api_keys: []
    auth_mode: none
    models: [mock-text]
    transport:
      mode: direct
keys:
  - name: judge
    key: {key}
    models: []
"""

TOOL = {
    "type": "function",
    "function": {
        "name": "read_file",
        "parameters": {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
        },
    },
}


def log(msg: str) -> None:
    print(f"judge: {msg}", flush=True)


def port_open(port: int) -> bool:
    with socket.socket() as sock:
        sock.settimeout(0.2)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def require_ports_free(ports: list[int]) -> None:
    bad = [p for p in ports if p in LIVE_PORTS or port_open(p)]
    if bad:
        raise SystemExit(f"judge: refusing to use busy/live ports: {bad}")


def md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def lock_value(key: str) -> str:
    text = (REPO / "port" / "UPSTREAM.lock").read_text(encoding="utf-8")
    for line in text.splitlines():
        if line.startswith(key + "="):
            return line.split("=", 1)[1].strip()
    raise SystemExit(f"judge: {key} missing in port/UPSTREAM.lock")


def wait_http(url: str, headers: dict[str, str] | None = None, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            req = urllib.request.Request(url, headers=headers or {})
            with urllib.request.urlopen(req, timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001 - report the last probe
            last = str(exc)
        time.sleep(0.25)
    raise SystemExit(f"judge: health timeout {url}: {last}")


def post(port: int, body: dict, stream: bool = False,
         auth: bool = True) -> tuple[int, dict[str, str], bytes]:
    data = json.dumps(body).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if auth:
        headers["Authorization"] = f"Bearer {JUDGE_KEY}"
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/v1/chat/completions",
        data=data,
        method="POST",
        headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers), exc.read()


def parse_sse(raw: bytes) -> list[object]:
    events: list[object] = []
    for line in raw.decode("utf-8", "replace").splitlines():
        if not line.startswith("data:"):
            continue
        payload = line[5:].strip()
        if payload == "[DONE]":
            events.append("[DONE]")
            continue
        try:
            events.append(json.loads(payload))
        except json.JSONDecodeError:
            events.append(payload)
    return events


def stream_semantics(raw: bytes) -> dict:
    events = parse_sse(raw)
    content = ""
    roles = 0
    finishes: list[str] = []
    tools: dict[int, dict] = {}
    for event in events:
        if not isinstance(event, dict):
            continue
        for choice in event.get("choices", []):
            delta = choice.get("delta") or {}
            if delta.get("role"):
                roles += 1
            if isinstance(delta.get("content"), str):
                content += delta["content"]
            for call in delta.get("tool_calls") or []:
                idx = call.get("index", 0)
                slot = tools.setdefault(idx, {"id": "", "name": "", "arguments": ""})
                if call.get("id"):
                    slot["id"] = call["id"]
                fn = call.get("function") or {}
                if fn.get("name"):
                    slot["name"] += fn["name"]
                if fn.get("arguments"):
                    slot["arguments"] += fn["arguments"]
            if choice.get("finish_reason"):
                finishes.append(choice["finish_reason"])
    return {
        "content": content,
        "roles": roles,
        "finishes": finishes,
        "tool_calls": [tools[k] for k in sorted(tools)],
        "done": events.count("[DONE]"),
    }


def wire_headers(headers: dict[str, str]) -> dict[str, str]:
    """Headers that are part of the OpenAI wire contract.

    Date, latency, content-length and the x-airouter-* diagnostics are
    volatile; the content type and Retry-After are part of the client contract.
    """
    lower = {k.lower(): v for k, v in headers.items()}
    out = {}
    for key in ("content-type", "retry-after"):
        if key in lower:
            value = lower[key].split(";", 1)[0].strip().lower() \
                if key == "content-type" else lower[key].strip()
            out[key] = value
    return out


def compare_headers(go: tuple[int, dict[str, str], bytes],
                    rust: tuple[int, dict[str, str], bytes]) -> list[str]:
    gh = wire_headers(go[1])
    rh = wire_headers(rust[1])
    if gh == rh:
        return []
    return [f"headers differ: go={json.dumps(gh, ensure_ascii=False)} "
            f"rust={json.dumps(rh, ensure_ascii=False)}"]


def compare_nonstream(go: tuple[int, dict[str, str], bytes],
                      rust: tuple[int, dict[str, str], bytes]) -> list[str]:
    errors: list[str] = []
    if go[0] != rust[0]:
        errors.append(f"status go={go[0]} rust={rust[0]}")
    errors += compare_headers(go, rust)
    try:
        gj = json.loads(go[2])
        rj = json.loads(rust[2])
    except json.JSONDecodeError as exc:
        return errors + [f"json parse: {exc}"]
    if gj != rj:
        errors.append(f"body differs: go={json.dumps(gj, ensure_ascii=False)} "
                      f"rust={json.dumps(rj, ensure_ascii=False)}")
    return errors


def compare_stream(go: tuple[int, dict[str, str], bytes],
                   rust: tuple[int, dict[str, str], bytes]) -> list[str]:
    errors = compare_headers(go, rust)
    gs = stream_semantics(go[2])
    rs = stream_semantics(rust[2])
    if gs != rs:
        errors.append(f"stream differs: go={json.dumps(gs, ensure_ascii=False)} "
                      f"rust={json.dumps(rs, ensure_ascii=False)}")
    return errors


def self_test() -> None:
    base = {"choices": [{"message": {"content": "ok"}}]}
    mutated = {"choices": [{"message": {"content": "ok!"}}]}
    if compare_nonstream((200, {}, json.dumps(base).encode()),
                         (200, {}, json.dumps(mutated).encode())) == []:
        raise SystemExit("judge: self-test failed: mutation was not detected")
    log("self-test: mutation detected")


def spawn(cmd: list[str], cwd: Path, env: dict[str, str] | None = None,
          stdout=None) -> subprocess.Popen:
    flags = 0
    if os.name == "nt":
        flags = subprocess.CREATE_NO_WINDOW  # type: ignore[attr-defined]
    return subprocess.Popen(cmd, cwd=str(cwd), env=env, stdout=stdout,
                            stderr=subprocess.STDOUT, creationflags=flags)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--arouter", required=True)
    parser.add_argument("--mockup", required=True)
    parser.add_argument("--go-router", default=str(
        Path(os.environ.get("LOCALAPPDATA", "")) / "ai-router" / "ai-router.exe"))
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    arouter = Path(args.arouter).resolve()
    mockup = Path(args.mockup).resolve()
    go_router = Path(args.go_router).resolve()
    for path in (arouter, mockup, go_router):
        if not path.is_file():
            raise SystemExit(f"judge: missing binary {path}")
    expected = lock_value("md5_ai_router")
    actual = md5(go_router)
    if actual != expected:
        raise SystemExit(f"judge: Go oracle md5 {actual} != lock {expected}")

    ports = [RUST_PORT, RUST_UI_PORT, GO_PORT, MOCK_OK, MOCK_429, MOCK_TOOL,
             MOCK_400, MOCK_500, MOCK_403]
    require_ports_free(ports)
    self_test()

    root = Path(os.environ.get("RR_JUDGE_ROOT", "D:/OMP_TMP"))
    root.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="port-judge-", dir=str(root)))
    log(f"scratch {scratch}")

    go_cfg = scratch / "go" / "config.yaml"
    rust_cfg = scratch / "rust" / "config.yaml"
    go_cfg.parent.mkdir()
    rust_cfg.parent.mkdir()
    fields = dict(admin=ADMIN_TOKEN, mock_ok=MOCK_OK, mock_429=MOCK_429,
                  mock_tool=MOCK_TOOL, mock_400=MOCK_400, mock_500=MOCK_500,
                  mock_403=MOCK_403, key=JUDGE_KEY)
    go_cfg.write_text(CONFIG_TEMPLATE.format(port=GO_PORT, **fields), encoding="utf-8")
    rust_cfg.write_text(CONFIG_TEMPLATE.format(port=RUST_PORT, **fields), encoding="utf-8")

    logs = scratch / "logs"
    logs.mkdir()
    procs: list[subprocess.Popen] = []

    def start_mock(port: int, name: str, extra_env: dict[str, str]) -> None:
        env = os.environ.copy()
        env.update({"MOCKUP_ADDR": f"127.0.0.1:{port}", **extra_env})
        out = (logs / f"{name}.log").open("wb")
        procs.append(spawn([str(mockup)], scratch, env, out))

    try:
        start_mock(MOCK_OK, "mock", {})
        start_mock(MOCK_429, "mock429", {"MOCKUP_MODE": "429-day"})
        start_mock(MOCK_TOOL, "mocktools", {"MOCKUP_TOOL": "split"})
        start_mock(MOCK_400, "mock400", {"MOCKUP_MODE": "400"})
        start_mock(MOCK_500, "mock500", {"MOCKUP_MODE": "500"})
        start_mock(MOCK_403, "mock403", {"MOCKUP_MODE": "403-shape"})
        for port in (MOCK_OK, MOCK_429, MOCK_TOOL, MOCK_400, MOCK_500, MOCK_403):
            wait_http(f"http://127.0.0.1:{port}/health")

        rust_env = os.environ.copy()
        rust_out = (logs / "arouter.log").open("wb")
        procs.append(spawn([
            str(arouter),
            "--config", str(rust_cfg),
            "--data-root", str(scratch / "rust" / "data"),
            "--listen", f"127.0.0.1:{RUST_PORT}",
            "--ui-listen", f"127.0.0.1:{RUST_UI_PORT}",
            "--ui-token", "judge-ui-token",
        ], scratch, rust_env, rust_out))

        go_env = os.environ.copy()
        go_env["LOCALAPPDATA"] = str(scratch / "go" / "appdata")
        go_out = (logs / "ai-router.log").open("wb")
        procs.append(spawn([
            str(go_router), "--config", str(go_cfg),
            "serve", "--cli", "--no-autostart",
        ], scratch, go_env, go_out))

        models_headers = {"Authorization": f"Bearer {JUDGE_KEY}"}
        wait_http(f"http://127.0.0.1:{RUST_PORT}/v1/models", models_headers, 45)
        wait_http(f"http://127.0.0.1:{GO_PORT}/v1/models", models_headers, 45)

        cases: list[dict] = []

        def run_case(name: str, body: dict, kind: str, auth: bool = True) -> None:
            go = post(GO_PORT, body, auth=auth)
            rust = post(RUST_PORT, body, auth=auth)
            if kind == "stream" and go[0] == rust[0] == 200:
                errors = compare_stream(go, rust)
            else:
                errors = compare_nonstream(go, rust)
            cases.append({
                "name": name,
                "kind": kind,
                "go_status": go[0],
                "rust_status": rust[0],
                "errors": errors,
                "go_headers": wire_headers(go[1]),
                "rust_headers": wire_headers(rust[1]),
                "go_body": go[2].decode("utf-8", "replace")[:2000],
                "rust_body": rust[2].decode("utf-8", "replace")[:2000],
            })
            log(f"{name}: {'PASS' if not errors else 'DIFF'}")

        run_case("chat-auth-401", {"model": "mock/mock-text", "messages": []},
                 "nonstream", auth=False)
        run_case("chat-nonstream", {
            "model": "mock/mock-text",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": False,
            "max_tokens": 8,
        }, "nonstream")
        run_case("chat-stream", {
            "model": "mock/mock-text",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": True,
            "max_tokens": 8,
        }, "stream")
        for name, model in (
            ("chat-429", "mock429/mock-text"),
            ("chat-400", "mock400/mock-text"),
            ("chat-500", "mock500/mock-text"),
            ("chat-403-shape", "mock403/mock-text"),
        ):
            run_case(name, {
                "model": model,
                "messages": [{"role": "user", "content": "hi"}],
                "stream": False,
                "max_tokens": 8,
            }, "nonstream")
        run_case("chat-unknown-model", {
            "model": "mock/missing",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": False,
            "max_tokens": 8,
        }, "nonstream")

        # Declared split tool call. The Go oracle rejects the split name and
        # emits a refusal; the Rust relay reassembles it into read_file. This
        # is an explicit `better` divergence, not a hidden pass.
        tool_body = {
            "model": "mocktools/mock-text",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": True,
            "max_tokens": 8,
            "tools": [TOOL],
            "tool_choice": "auto",
        }
        go_tool = post(GO_PORT, tool_body)
        rust_tool = post(RUST_PORT, tool_body)
        rust_sem = stream_semantics(rust_tool[2])
        calls = rust_sem["tool_calls"]
        tool_ok = (
            rust_tool[0] == 200
            and len(calls) == 1
            and calls[0]["name"] == "read_file"
            and calls[0]["arguments"] == '{"path":"D:/x"}'
        )
        tool_divergence = {
            "allowed": tool_ok,
            "reason": "Go refuses split tool names (read + _file); Rust reassembles "
                      "read_file and keeps the arguments. Owner standing requirement: "
                      "tool calls must not break.",
            "go_status": go_tool[0],
            "go_stream": stream_semantics(go_tool[2]),
            "rust_stream": rust_sem,
        }
        cases.append({
            "name": "chat-tool-split",
            "kind": "divergence",
            "go_status": go_tool[0],
            "rust_status": rust_tool[0],
            "errors": [] if tool_ok else ["rust did not reassemble the split tool call"],
            "divergence": tool_divergence,
        })
        log(f"chat-tool-split: {'PASS (better)' if tool_ok else 'DIFF'}")

        failed = [case for case in cases if case["errors"]]
        report = {
            "judge": "GW-CHAT-RELAY",
            "oracle_md5": actual,
            "rust_binary": str(arouter),
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "cases": cases,
            "result": "FAIL" if failed else "PASS",
        }
        reports = REPO / "port" / "reports"
        reports.mkdir(parents=True, exist_ok=True)
        out = reports / f"gateway-chat-{time.strftime('%Y%m%d-%H%M%S')}.json"
        out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                       encoding="utf-8")
        log(f"report {out}")
        log(f"result {report['result']} ({len(cases) - len(failed)}/{len(cases)} cases)")
        return 1 if failed else 0
    finally:
        for proc in reversed(procs):
            if proc.poll() is None:
                proc.terminate()
        for proc in reversed(procs):
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        if not args.keep:
            shutil.rmtree(scratch, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
