#!/usr/bin/env python3
"""Remove permanently failed MASQUE profiles from a mihomo fleet YAML.

A profile is considered dead when masque_profiles.json records at least
``--min-failures`` consecutive start failures (or dead_until_ms = u64::MAX).
The profile's MASQUE proxy, its upstream dialer proxy when no surviving MASQUE
profile references it, and the listeners bound to deleted profiles are removed.
The YAML is rewritten atomically as valid YAML.
"""
from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path

import yaml

U64_MAX = 2**64 - 1


def dead_names(stats: dict, min_failures: int) -> set[str]:
    dead: set[str] = set()
    for name, stat in stats.items():
        if not isinstance(stat, dict):
            continue
        if int(stat.get("consecutive_fail", 0) or 0) >= min_failures:
            dead.add(name)
        elif int(stat.get("dead_until_ms", 0) or 0) == U64_MAX:
            dead.add(name)
    return dead


def prune_file(path: Path, dead: set[str], dry_run: bool) -> tuple[int, int]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise SystemExit(f"{path}: not a mapping")
    proxies = list(data.get("proxies") or [])
    listeners = list(data.get("listeners") or [])

    removed_masque = {
        p.get("name")
        for p in proxies
        if isinstance(p, dict)
        and p.get("type") == "masque"
        and p.get("name") in dead
    }
    dead_upstreams = {
        p.get("dialer-proxy")
        for p in proxies
        if isinstance(p, dict)
        and p.get("type") == "masque"
        and p.get("name") in removed_masque
        and p.get("dialer-proxy")
    }
    live_upstreams = {
        p.get("dialer-proxy")
        for p in proxies
        if isinstance(p, dict)
        and p.get("type") == "masque"
        and p.get("name") not in removed_masque
        and p.get("dialer-proxy")
    }
    orphan_upstreams = dead_upstreams - live_upstreams
    removed = removed_masque | orphan_upstreams

    kept_proxies = [
        p
        for p in proxies
        if not (isinstance(p, dict) and p.get("name") in removed)
    ]
    kept_listeners = [
        l
        for l in listeners
        if not (isinstance(l, dict) and l.get("proxy") in removed)
    ]
    data["proxies"] = kept_proxies
    data["listeners"] = kept_listeners

    removed_proxy_count = len(proxies) - len(kept_proxies)
    removed_listener_count = len(listeners) - len(kept_listeners)
    print(
        f"{path.name}: proxies {len(proxies)} -> {len(kept_proxies)} "
        f"(-{removed_proxy_count}), listeners {len(listeners)} -> "
        f"{len(kept_listeners)} (-{removed_listener_count}), "
        f"dead masque={len(removed_masque)}, orphan upstream={len(orphan_upstreams)}"
    )
    if dry_run or removed_proxy_count == 0:
        return removed_proxy_count, removed_listener_count

    text = yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
    fd, tmp_name = tempfile.mkstemp(
        prefix=path.name + ".", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return removed_proxy_count, removed_listener_count


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stats", required=True, type=Path)
    parser.add_argument("--file", action="append", required=True, type=Path)
    parser.add_argument("--min-failures", type=int, default=3)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    stats = json.loads(args.stats.read_text(encoding="utf-8"))
    dead = dead_names(stats, args.min_failures)
    print(f"stats: {len(stats)} profiles, {len(dead)} marked dead")
    for path in args.file:
        prune_file(path, dead, args.dry_run)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
