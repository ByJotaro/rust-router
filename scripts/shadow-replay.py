#!/usr/bin/env python3
"""Paired A/B replay for the gateway shadow: same request to two endpoints.

The tool refuses live ports, sends each corpus request to endpoint A and B in
ABBA order (even index A->B, odd B->A), and compares the protocol result:
status, assistant content, tool names/arguments, finish reason and SSE
`[DONE]`. Response ids, timestamps and usage counters are intentionally not
part of the equality check.

Input is JSONL. Each line may contain:
  {"path": "/v1/chat/completions", "body": {...}, "stream": false}
or just the body object. Without --corpus, a deterministic prompt ladder is
generated. Both endpoints must already be running on test ports; this tool
starts and stops nothing.

  python scripts/shadow-replay.py \
    --a http://127.0.0.1:28091 --a-token test-only-admin-token \
    --b http://127.0.0.1:28092 --b-token test-only-admin-token \
    --model mock --requests 20 --stream-every 5 \
    --report D:/OMP_TMP/shadow-replay.json

Exit 0 only when every request matches and no endpoint returned 5xx.
"""
from __future__ import annotations

import argparse
import http.client
import json
import statistics
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any

LIVE_PORTS = {9001, 9002, 8787, 17890, 1080, 8118}
LIVE_RANGES = (range(8750, 8770), range(8250, 8270))


def refuse_live(url: str) -> None:
    port = urllib.parse.urlsplit(url).port
    if port is None:
        raise SystemExit(f"endpoint has no port: {url}")
    if port in LIVE_PORTS or any(port in r for r in LIVE_RANGES):
        raise SystemExit(f"refusing live port {port}; use a test port")


def post(url: str, token: str, path: str, body: bytes, timeout: float) -> tuple[int, bytes, float]:
    parts = urllib.parse.urlsplit(url)
    scheme = parts.scheme or "http"
    if scheme != "http":
        raise SystemExit(f"only http endpoints are supported, got {scheme}")
    conn = http.client.HTTPConnection(parts.hostname or "127.0.0.1", parts.port, timeout=timeout)
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}",
        "Connection": "close",
    }
    prefix = parts.path.rstrip("/")
    started = time.perf_counter()
    try:
        conn.request("POST", prefix + path, body=body, headers=headers)
        response = conn.getresponse()
        payload = response.read()
        status = response.status
    finally:
        conn.close()
    return status, payload, (time.perf_counter() - started) * 1000.0


def tool_calls_from_message(message: dict[str, Any]) -> list[dict[str, Any]]:
    calls = []
    for call in message.get("tool_calls") or []:
        function = call.get("function") or {}
        calls.append({
            "name": function.get("name") or "",
            "arguments": normalize_arguments(function.get("arguments")),
        })
    return calls


def normalize_arguments(value: Any) -> str:
    if isinstance(value, str):
        try:
            return json.dumps(json.loads(value), sort_keys=True, separators=(",", ":"))
        except (TypeError, ValueError):
            return value
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def tool_calls_from_deltas(deltas: dict[int, dict[str, Any]]) -> list[dict[str, Any]]:
    calls = []
    for index in sorted(deltas):
        item = deltas[index]
        function = item.get("function") or {}
        calls.append({
            "name": function.get("name") or "",
            "arguments": normalize_arguments(function.get("arguments") or ""),
        })
    return calls


def canonical_nonstream(payload: bytes) -> dict[str, Any]:
    obj = json.loads(payload.decode("utf-8"))
    choices = []
    for choice in obj.get("choices") or []:
        message = choice.get("message") or {}
        choices.append({
            "content": message.get("content") or "",
            "tool_calls": tool_calls_from_message(message),
            "finish_reason": choice.get("finish_reason"),
        })
    return {"choices": choices}


def canonical_stream(payload: bytes) -> dict[str, Any]:
    content: list[str] = []
    tools: dict[int, dict[str, Any]] = {}
    finish = None
    done = False
    for raw_line in payload.decode("utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line.startswith("data:"):
            continue
        data = line[5:].strip()
        if data == "[DONE]":
            done = True
            continue
        try:
            obj = json.loads(data)
        except ValueError:
            continue
        for choice in obj.get("choices") or []:
            delta = choice.get("delta") or choice.get("message") or {}
            if delta.get("content"):
                content.append(str(delta["content"]))
            for call in delta.get("tool_calls") or []:
                index = int(call.get("index") or 0)
                entry = tools.setdefault(index, {"function": {"name": "", "arguments": ""}})
                function = call.get("function") or {}
                if function.get("name"):
                    entry["function"]["name"] += str(function["name"])
                if function.get("arguments"):
                    entry["function"]["arguments"] += str(function["arguments"])
            if choice.get("finish_reason"):
                finish = choice["finish_reason"]
    return {
        "choices": [{"content": "".join(content), "tool_calls": tool_calls_from_deltas(tools),
                     "finish_reason": finish}],
        "done": done,
    }


def canonical(status: int, payload: bytes, stream: bool) -> dict[str, Any]:
    if status != 200:
        return {"status": status, "body_prefix": payload[:300].decode("utf-8", errors="replace")}
    try:
        text = payload.decode("utf-8")
        if stream or "data:" in text[:2000]:
            parsed = canonical_stream(payload)
        else:
            parsed = canonical_nonstream(payload)
    except (ValueError, UnicodeDecodeError) as exc:
        return {"status": status, "decode_error": str(exc), "raw_len": len(payload)}
    return {"status": status, **parsed}


def corpus_requests(args: argparse.Namespace) -> list[dict[str, Any]]:
    if args.corpus:
        cases = []
        for number, line in enumerate(Path(args.corpus).read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except ValueError as exc:
                raise SystemExit(f"{args.corpus}:{number}: {exc}")
            if "body" not in item:
                item = {"body": item}
            cases.append({
                "path": item.get("path") or "/v1/chat/completions",
                "body": item["body"],
                "stream": bool(item.get("stream", False)),
            })
        if not cases:
            raise SystemExit(f"empty corpus: {args.corpus}")
        return cases

    cases = []
    for index in range(args.requests):
        stream = args.stream_every > 0 and index % args.stream_every == args.stream_every - 1
        body: dict[str, Any] = {
            "model": args.model,
            "messages": [{"role": "user", "content": f"shadow replay {index}: reply with the single word ok"}],
        }
        if stream:
            body["stream"] = True
        cases.append({"path": "/v1/chat/completions", "body": body, "stream": stream})
    return cases


def p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1))))
    return ordered[index]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--a", required=True, help="endpoint A base URL (test port)")
    parser.add_argument("--b", required=True, help="endpoint B base URL (test port)")
    parser.add_argument("--a-token", default="", help="endpoint A bearer token")
    parser.add_argument("--b-token", default="", help="endpoint B bearer token")
    parser.add_argument("--corpus", help="JSONL request corpus; default is a generated prompt ladder")
    parser.add_argument("--requests", type=int, default=20, help="generated request count (default 20)")
    parser.add_argument("--model", default="mock", help="model for generated requests (default mock)")
    parser.add_argument("--stream-every", type=int, default=5, help="make every Nth generated request streaming; 0 disables")
    parser.add_argument("--timeout", type=float, default=60.0, help="per-request timeout seconds")
    parser.add_argument("--report", default="shadow-replay.json", help="JSON report path")
    parser.add_argument("--max-latency-delta", type=float, default=10.0,
                        help="allowed p95 latency increase of B over A in percent (default 10)")
    args = parser.parse_args(argv)

    refuse_live(args.a)
    refuse_live(args.b)
    if args.requests <= 0 and not args.corpus:
        raise SystemExit("--requests must be positive")

    cases = corpus_requests(args)
    rows = []
    diffs = 0
    errors = 0
    a_latency: list[float] = []
    b_latency: list[float] = []

    for index, case in enumerate(cases):
        body = dict(case["body"])
        if case["stream"]:
            body["stream"] = True
        payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
        order = ("a", "b") if index % 2 == 0 else ("b", "a")
        results: dict[str, tuple[int, bytes, float]] = {}
        for side in order:
            endpoint = args.a if side == "a" else args.b
            token = args.a_token if side == "a" else args.b_token
            try:
                results[side] = post(endpoint, token, case["path"], payload, args.timeout)
            except OSError as exc:
                results[side] = (0, str(exc).encode(), 0.0)
        a_status, a_payload, a_ms = results["a"]
        b_status, b_payload, b_ms = results["b"]
        a_latency.append(a_ms)
        b_latency.append(b_ms)
        a_canon = canonical(a_status, a_payload, case["stream"])
        b_canon = canonical(b_status, b_payload, case["stream"])
        equal = a_canon == b_canon
        if a_status >= 500 or b_status >= 500 or a_status == 0 or b_status == 0:
            errors += 1
        if not equal:
            diffs += 1
        rows.append({
            "index": index,
            "order": "".join(order),
            "path": case["path"],
            "stream": case["stream"],
            "a": {"status": a_status, "ms": round(a_ms, 2), "canonical": a_canon},
            "b": {"status": b_status, "ms": round(b_ms, 2), "canonical": b_canon},
            "equal": equal,
        })
        mark = "PASS" if equal else "DIFF"
        print(f"[{mark}] #{index} {case['path']} stream={case['stream']} "
              f"order={''.join(order)} a={a_status}/{a_ms:.0f}ms b={b_status}/{b_ms:.0f}ms")

    p95_a = p95(a_latency)
    p95_b = p95(b_latency)
    delta_pct = ((p95_b - p95_a) / p95_a * 100.0) if p95_a > 0 else 0.0
    latency_ok = delta_pct <= args.max_latency_delta
    report = {
        "a": args.a,
        "b": args.b,
        "corpus": args.corpus,
        "requests": len(cases),
        "diffs": diffs,
        "errors": errors,
        "p50_ms": {"a": round(statistics.median(a_latency), 2), "b": round(statistics.median(b_latency), 2)},
        "p95_ms": {"a": round(p95_a, 2), "b": round(p95_b, 2)},
        "p95_delta_pct": round(delta_pct, 2),
        "latency_ok": latency_ok,
        "max_latency_delta_pct": args.max_latency_delta,
        "rows": rows,
    }
    Path(args.report).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"summary: {len(cases) - diffs}/{len(cases)} equal, {errors} errors, "
          f"p95 A={p95_a:.1f}ms B={p95_b:.1f}ms ({delta_pct:+.1f}%)")
    print(f"report: {args.report}")
    if diffs or errors or not latency_ok:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
