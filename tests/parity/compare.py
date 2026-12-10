#!/usr/bin/env python3
"""Compare two probe.py outputs on the fields that matter for parity."""
import json
import sys

FIELDS = ["status", "content_type", "retry_after", "bytes", "frames", "done",
          "content_len", "finish_reason", "finish_reasons", "tool_calls", "usage", "error"]

def main() -> int:
    if len(sys.argv) != 3:
        print("usage: compare.py a.json b.json", file=sys.stderr)
        return 2
    a = json.load(open(sys.argv[1], encoding="utf-8"))
    b = json.load(open(sys.argv[2], encoding="utf-8"))
    bad = 0
    for k in FIELDS:
        va, vb = a.get(k), b.get(k)
        same = va == vb
        print(f"{'OK ' if same else 'DIFF'} {k}: {va!r} | {vb!r}")
        if not same:
            bad += 1
    return 1 if bad else 0

if __name__ == "__main__":
    raise SystemExit(main())
