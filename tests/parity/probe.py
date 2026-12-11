#!/usr/bin/env python3
"""Probe one OpenAI-compatible endpoint and record a semantic fingerprint.

No third-party dependencies. Test ports only; never point this at live 9001.
"""
import argparse
import http.client
import json
import sys
import time
import urllib.parse

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--body", required=True)
    ap.add_argument("--header", action="append", default=[])
    ap.add_argument("--timeout", type=float, default=60)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    port = urllib.parse.urlsplit(args.url).port
    if port in {9001, 9002, 8787, 17890, 1080, 8118} or (
        port is not None and (8750 <= port <= 8769 or 8250 <= port <= 8269)
    ):
        raise SystemExit(f"refusing live port {port}; use a test endpoint (docs/PORTS.md)")

    u = urllib.parse.urlsplit(args.url)
    conn_cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
    conn = conn_cls(u.hostname, u.port, timeout=args.timeout)
    path = u.path
    if u.query:
        path += "?" + u.query
    body = open(args.body, "rb").read()
    headers = {"content-type": "application/json", "accept": "text/event-stream, application/json"}
    for h in args.header:
        k, _, v = h.partition(":")
        headers[k.strip()] = v.strip()
    t0 = time.time()
    try:
        conn.request("POST", path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        status = resp.status
        ctype = resp.getheader("content-type", "")
        retry = resp.getheader("retry-after", "")
    except Exception as e:
        print(json.dumps({"error": repr(e)}), file=sys.stderr)
        return 2
    finally:
        conn.close()
    elapsed = round(time.time() - t0, 3)
    result = {
        "status": status,
        "content_type": ctype,
        "retry_after": retry,
        "elapsed_s": elapsed,
        "bytes": len(raw),
        "body_head": raw[:400].decode("utf-8", "replace"),
    }
    text = raw.decode("utf-8", "replace")
    if "text/event-stream" in ctype or "\ndata:" in text or text.startswith("data:"):
        frames = []
        for line in text.splitlines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                frames.append({"done": True})
                continue
            try:
                frames.append(json.loads(data))
            except Exception:
                frames.append({"raw": data[:200]})
        result["frames"] = len(frames)
        result["done"] = any(f.get("done") for f in frames if isinstance(f, dict))
        result["content_len"] = sum(
            len((c.get("delta") or {}).get("content") or "")
            for f in frames if isinstance(f, dict)
            for c in (f.get("choices") or [])
        )
        result["finish_reasons"] = sorted({
            c.get("finish_reason") for f in frames if isinstance(f, dict)
            for c in (f.get("choices") or []) if c.get("finish_reason")
        })
        result["tool_calls"] = sum(
            1 for f in frames if isinstance(f, dict)
            for c in (f.get("choices") or [])
            if (c.get("delta") or {}).get("tool_calls")
        )
        tool_names = []
        tool_arg_chars = 0
        reasoning_chars = 0
        finish_with_content = 0
        for f in frames:
            if not isinstance(f, dict):
                continue
            for c in f.get("choices") or []:
                delta = c.get("delta") or {}
                content = delta.get("content") or ""
                reasoning_chars += len(
                    delta.get("reasoning_content") or delta.get("reasoning") or ""
                )
                if c.get("finish_reason") and content:
                    finish_with_content += 1
                for tc in delta.get("tool_calls") or []:
                    fn = tc.get("function") or {}
                    name = fn.get("name") or ""
                    if name:
                        tool_names.append(name)
                    tool_arg_chars += len(fn.get("arguments") or "")
        result["tool_names"] = tool_names
        result["tool_arg_chars"] = tool_arg_chars
        result["reasoning_chars"] = reasoning_chars
        result["finish_with_content"] = finish_with_content
    else:
        try:
            obj = json.loads(text)
            choice = (obj.get("choices") or [{}])[0]
            msg = choice.get("message") or {}
            result["content_len"] = len(msg.get("content") or "")
            result["finish_reason"] = choice.get("finish_reason")
            result["tool_calls"] = len(msg.get("tool_calls") or [])
            calls = msg.get("tool_calls") or []
            result["tool_names"] = [
                (tc.get("function") or {}).get("name") or "" for tc in calls
            ]
            result["tool_arg_chars"] = sum(
                len((tc.get("function") or {}).get("arguments") or "") for tc in calls
            )
            result["reasoning_chars"] = len(
                msg.get("reasoning_content") or msg.get("reasoning") or ""
            )
            result["usage"] = obj.get("usage")
            result["error"] = obj.get("error")
        except Exception:
            result["parse_error"] = True
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if 200 <= status < 300 else 1

if __name__ == "__main__":
    raise SystemExit(main())
