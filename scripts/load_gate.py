#!/usr/bin/env python3
"""Concurrency gate for an arouter test stand.

Runs N non-stream completions and M concurrent streaming completions against a
local test gateway (default 127.0.0.1:19001, the frozen test port) and fails if
any request is non-200, returns empty content, or loses its stream terminator.

The script only speaks HTTP; it never starts or stops a daemon. Point it at a
test port, never at the live 9001 gateway.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed


LIVE_PORTS = {9001, 9002, 8787, 17890, 1080, 8118}


def refuse_live(url: str) -> None:
    port = urllib.parse.urlsplit(url).port
    if port is None:
        return
    if port in LIVE_PORTS or 8750 <= port <= 8769 or 8250 <= port <= 8269:
        raise SystemExit(f"refusing live port {port}; use a test gateway (docs/PORTS.md)")


def post(url: str, token: str, body: dict, timeout: float):
    data = json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method="POST")
    request.add_header("Content-Type", "application/json")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    return urllib.request.urlopen(request, timeout=timeout)


def non_stream(base: str, token: str, model: str, timeout: float) -> str:
    body = {
        "model": model,
        "messages": [{"role": "user", "content": "load gate"}],
        "stream": False,
        "max_tokens": 16,
    }
    with post(base.rstrip("/") + "/v1/chat/completions", token, body, timeout) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
        payload = json.loads(response.read())
    choices = payload.get("choices") or []
    content = ((choices[0].get("message") or {}).get("content") or "") if choices else ""
    if not content:
        raise RuntimeError("empty content")
    return content


def stream(base: str, token: str, model: str, idx: int, timeout: float) -> str:
    body = {
        "model": model,
        "messages": [{"role": "user", "content": f"load gate stream {idx}"}],
        "stream": True,
        "max_tokens": 16,
    }
    chunks: list[str] = []
    done = False
    with post(base.rstrip("/") + "/v1/chat/completions", token, body, timeout) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
        for raw in response:
            line = raw.decode("utf-8", "replace").strip()
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                done = True
                break
            try:
                frame = json.loads(data)
            except json.JSONDecodeError:
                continue
            for choice in frame.get("choices") or []:
                if choice.get("finish_reason"):
                    done = True
                delta = choice.get("delta") or {}
                if delta.get("content"):
                    chunks.append(delta["content"])
    text = "".join(chunks)
    if not text:
        raise RuntimeError("empty streamed content")
    if not done:
        raise RuntimeError("stream ended without finish_reason/[DONE]")
    return text


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:19001")
    parser.add_argument("--token", default="")
    parser.add_argument("--model", default="mock")
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--streams", type=int, default=16)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()
    refuse_live(args.base)

    started = time.time()
    failures: list[str] = []
    with ThreadPoolExecutor(max_workers=max(1, args.requests)) as pool:
        futures = [
            pool.submit(non_stream, args.base, args.token, args.model, args.timeout)
            for _ in range(args.requests)
        ]
        for index, future in enumerate(as_completed(futures)):
            try:
                future.result()
            except Exception as error:  # noqa: BLE001 - report every failure
                failures.append(f"non-stream[{index}]: {error}")

    stream_failures: list[str] = []
    with ThreadPoolExecutor(max_workers=max(1, args.streams)) as pool:
        futures = [
            pool.submit(stream, args.base, args.token, args.model, index, args.timeout)
            for index in range(args.streams)
        ]
        for index, future in enumerate(as_completed(futures)):
            try:
                future.result()
            except Exception as error:  # noqa: BLE001
                stream_failures.append(f"stream[{index}]: {error}")

    elapsed = time.time() - started
    report = {
        "base": args.base,
        "model": args.model,
        "requests": args.requests,
        "streams": args.streams,
        "non_stream_ok": args.requests - len(failures),
        "stream_ok": args.streams - len(stream_failures),
        "failures": failures + stream_failures,
        "elapsed_s": round(elapsed, 3),
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if not failures and not stream_failures else 1


if __name__ == "__main__":
    sys.exit(main())
