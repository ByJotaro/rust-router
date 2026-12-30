#!/usr/bin/env python3
"""Soak runner for the Rust wrouter pool API on an isolated test stand.

Sends concurrent v1/v2 lease lifecycles, rotates lanes, performs one redraw,
samples lane counts and the control-plane status, drains leftover v2 leases and
writes a machine-readable JSON report. It never starts or stops a daemon and it
refuses live-stack ports (docs/PORTS.md); point it at a test listener only.

Kill-check notes: this runner deliberately does NOT kill anything. After a run,
verify the daemon and its listeners with the commands printed by
``--kill-check-pid <PID>`` (also embedded in the report). On some Windows hosts
a tokio listener row has a blank State and ``netstat`` omits it while the API
still serves; in that case trust the exact PID/socket table, a fresh instance
re-binding the same port, and a failing ``curl`` over a bare netstat row.

Exit codes:
  0  soak passed
  2  bad arguments, unreachable/unready pool, or report write failure
  3  unexpected 5xx/4xx, an acquire 409, a redraw error/rollback, or no v1/v2 cycle
  4  lane loss observed (a lane or the redraw reported down, or final up != size)
  5  a v2 lease remained after the drain attempts
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import random
import sys
import threading
import time
import urllib.parse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:  # optional, only used when --wrouter-pid is supplied
    import psutil
except Exception:  # pragma: no cover - stdlib stand can run without it
    psutil = None


LIVE_PORTS = (
    {9001, 8787, 17890, 1080, 8118}
    | set(range(8750, 8770))
    | set(range(8250, 8270))
    | set(range(8060, 9001))
)
DEFAULT_TOKEN = os.environ.get("WROUTER_TOKEN") or "test-only-wrouter-token"
DEFAULT_BASE = "http://127.0.0.1:18797"

KILL_CHECK_NOTES = """\
Kill/orphan check for a wrouter test stand (replace <PID> and <PORT>):

  Stop-Process -Id <PID> -Force; Start-Sleep -Seconds 2
  Get-Process -Id <PID> -ErrorAction SilentlyContinue          # must be empty
  Get-NetTCPConnection -OwningProcess <PID>                     # must be empty
  Get-CimInstance Win32_Process -Filter "ProcessId=<PID>"       # must be empty
  netstat -ano | findstr :<PORT>                                # no LISTENING row
  curl -sS -m 3 http://127.0.0.1:<PORT>/healthz                 # must fail
  # Also confirm the mock lane block (e.g. 28090..28099) has no listeners.

Mock lanes never bind pool.base_socks/base_http; with proxy.enabled=false the
daemon owns exactly one listener (the API port). Windows quirk: a tokio
listener row can have a blank State and be omitted by netstat even while the
API serves. Prefer the PID/socket-table checks, a successful re-bind of the
same port by a fresh instance, and a failing curl over a bare netstat row.

Never run the kill check against a live-stack port (9001/8787/etc.).
"""


class Response:
    __slots__ = ("status", "data", "raw_text")

    def __init__(self, status: int, data: Any, raw_text: str) -> None:
        self.status = status
        self.data = data
        self.raw_text = raw_text

    def __repr__(self) -> str:  # pragma: no cover - diagnostics only
        return f"Response(status={self.status}, data={self.data!r})"


class Client:
    """Minimal JSON HTTP client with per-call timeouts."""

    def __init__(self, base: str, token: str, timeout: float) -> None:
        scheme, host, port, prefix = split_base(base)
        self.scheme = scheme
        self.host = host
        self.port = port
        self.prefix = prefix
        self.token = token
        self.timeout = timeout

    def call(
        self,
        method: str,
        path: str,
        body: Any | None = None,
        timeout: float | None = None,
    ) -> Response:
        cls = (
            http.client.HTTPSConnection
            if self.scheme == "https"
            else http.client.HTTPConnection
        )
        conn = cls(self.host, self.port, timeout=timeout or self.timeout)
        headers = {"Accept": "application/json"}
        payload = None
        if body is not None:
            payload = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        try:
            conn.request(method, self.prefix + path, body=payload, headers=headers)
            response = conn.getresponse()
            raw = response.read()
            text = raw.decode("utf-8", "replace")
            try:
                data = json.loads(text) if text else None
            except ValueError:
                data = None
            return Response(response.status, data, text)
        except (OSError, http.client.HTTPException) as exc:
            return Response(0, None, f"{type(exc).__name__}: {exc}")
        finally:
            conn.close()


def wall() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3] + "Z"


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def split_base(raw: str) -> tuple[str, str, int, str]:
    base = raw.strip()
    if "://" not in base:
        base = "http://" + base
    parts = urllib.parse.urlsplit(base)
    if parts.scheme not in ("http", "https"):
        raise ValueError(f"unsupported scheme in base URL: {parts.scheme!r}")
    if not parts.hostname:
        raise ValueError(f"base URL has no host: {raw!r}")
    port = parts.port or (443 if parts.scheme == "https" else 80)
    if port in LIVE_PORTS:
        raise ValueError(f"refusing live port {port}; use a test listener (docs/PORTS.md)")
    prefix = parts.path.rstrip("/")
    return parts.scheme, parts.hostname, port, prefix


class Recorder:
    """Thread-safe status/error counters plus wall-clock error events."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.counts: defaultdict[str, Counter[int]] = defaultdict(Counter)
        self.errors: Counter[str] = Counter()
        self.events: list[dict[str, str]] = []

    def http(self, op: str, status: int) -> None:
        with self.lock:
            self.counts[op][status] += 1

    def error(self, op: str, message: str) -> None:
        key = message.split(":", 1)[0].strip() or "error"
        with self.lock:
            self.errors[key] += 1
            if len(self.events) < 2000:
                self.events.append({"at": wall(), "op": op, "error": message[:300]})

    def totals(self) -> dict[str, int]:
        with self.lock:
            return {op: sum(counter.values()) for op, counter in self.counts.items()}

    def error_total(self) -> int:
        with self.lock:
            return sum(self.errors.values())


def nap(deadline: float, seconds: float) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end and time.monotonic() < deadline:
        time.sleep(min(1.0, end - time.monotonic()))


class Soak:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.client = Client(args.base, args.token, args.timeout)
        self.recorder = Recorder()
        self.deadline = 0.0
        self.started = 0.0
        self.held_v1: set[str] = set()
        self.held_v2: set[str] = set()
        self.first_v1_id: list[str] = []
        self.initial_pool: dict[str, Any] = {}
        self.pool_samples: list[dict[str, Any]] = []
        self.health_latencies: list[float] = []
        self.health_gaps: list[float] = []
        self.last_health_at: float | None = None
        self.proc_samples: list[dict[str, Any]] = []
        self.redraw: dict[str, Any] = {}
        self.counters = Counter()  # v1_ok, v1_release_ok, v2_ok, v2_hb_ok, ...
        self.stop_requested = threading.Event()

    # -- HTTP wrappers -------------------------------------------------
    def call(self, op: str, method: str, path: str, body: Any | None = None,
             timeout: float | None = None) -> Response:
        response = self.client.call(method, path, body, timeout)
        self.recorder.http(op, response.status)
        if response.status == 0:
            self.recorder.error(op, response.raw_text)
        return response

    def bump(self, name: str, n: int = 1) -> None:
        with self.recorder.lock:
            self.counters[name] += n

    def hold_for(self, seconds: float) -> None:
        """Hold a lease without overshooting the run deadline by the hold time."""
        remaining = self.deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(seconds, remaining))

    def pool_snapshot(self, op: str = "pool_status") -> dict[str, Any] | None:
        response = self.call(op, "GET", "/api/v1/pool")
        if response.status != 200 or not isinstance(response.data, dict):
            return None
        backends = response.data.get("backends") or []
        snap = {
            "at": wall(),
            "t": round(time.monotonic() - self.started, 1),
            "declared_size": response.data.get("size"),
            "state": response.data.get("state"),
            "n": len(backends),
            "up": sum(1 for b in backends if b.get("state") == "up"),
            "down": sum(1 for b in backends if b.get("state") == "down"),
            "starting": sum(1 for b in backends if b.get("state") == "starting"),
            "ids": [b.get("id") for b in backends],
            "down_ids": [b.get("id") for b in backends if b.get("state") == "down"],
            "starting_ids": [b.get("id") for b in backends if b.get("state") == "starting"],
        }
        with self.recorder.lock:
            self.pool_samples.append(snap)
        return snap

    # -- lease cycles ---------------------------------------------------
    def release_v1(self, lease_id: str) -> dict[str, Any] | None:
        for attempt in range(3):
            response = self.call(
                "v1_release", "POST", "/api/v1/pool/release", {"lease_id": lease_id}
            )
            if response.status == 200:
                return response.data if isinstance(response.data, dict) else {}
            if response.status != 409:
                return None
            nap(self.deadline, 1.0 + attempt)
        return None

    def release_v2(self, lease_id: str) -> dict[str, Any] | None:
        for attempt in range(3):
            response = self.call(
                "v2_release", "POST", "/api/v2/pool/release", {"lease_ids": [lease_id]}
            )
            if response.status == 200:
                return response.data if isinstance(response.data, dict) else {}
            if response.status != 409:
                return None
            nap(self.deadline, 1.0 + attempt)
        return None

    def v1_cycle(self, rng: random.Random) -> None:
        response = self.call("v1_acquire", "POST", "/api/v1/pool/acquire")
        if response.status != 200 or not isinstance(response.data, dict):
            return
        lease_id = response.data.get("lease_id") or response.data.get("id")
        if not lease_id:
            self.bump("v1_missing_id")
            return
        self.bump("v1_acquired")
        with self.recorder.lock:
            self.held_v1.add(lease_id)
            self.first_v1_id.append(lease_id)
        try:
            self.hold_for(rng.uniform(1.0, 3.0))
            data = self.release_v1(lease_id)
            if data is not None and data.get("released"):
                self.bump("v1_released_ok")
        finally:
            with self.recorder.lock:
                self.held_v1.discard(lease_id)

    def v2_cycle(self, rng: random.Random, worker_id: int) -> None:
        response = self.call(
            "v2_acquire",
            "POST",
            "/api/v2/pool/acquire",
            {"n": 1, "ttl_s": self.args.lease_ttl, "owner": f"{self.args.owner}-w{worker_id}"},
        )
        if response.status != 200 or not isinstance(response.data, dict):
            return
        leases = response.data.get("leases") or []
        if not leases:
            self.bump("v2_missing_lease")
            return
        lease_id = leases[0].get("lease_id")
        if not lease_id:
            self.bump("v2_missing_id")
            return
        self.bump("v2_acquired")
        with self.recorder.lock:
            self.held_v2.add(lease_id)
        try:
            self.hold_for(rng.uniform(0.5, 1.5))
            heartbeat = self.call(
                "v2_heartbeat",
                "POST",
                "/api/v2/pool/heartbeat",
                {"lease_ids": [lease_id], "ttl_s": self.args.lease_ttl},
            )
            if heartbeat.status == 200 and isinstance(heartbeat.data, dict):
                if lease_id in (heartbeat.data.get("extended") or []):
                    self.bump("v2_heartbeat_ok")
                if lease_id in (heartbeat.data.get("unknown") or []):
                    self.bump("v2_heartbeat_unknown")
            data = self.release_v2(lease_id)
            if data is not None:
                if lease_id in (data.get("released") or []):
                    self.bump("v2_released_ok")
                if lease_id in (data.get("unknown") or []):
                    self.bump("v2_release_unknown")
        finally:
            with self.recorder.lock:
                self.held_v2.discard(lease_id)

    def worker(self, worker_id: int) -> None:
        rng = random.Random(1000 + worker_id)
        while not self.stop_requested.is_set() and time.monotonic() < self.deadline:
            if rng.random() < 0.5:
                self.v1_cycle(rng)
            else:
                self.v2_cycle(rng, worker_id)

    # -- monitors -------------------------------------------------------
    def sampler(self) -> None:
        while not self.stop_requested.is_set() and time.monotonic() < self.deadline:
            t0 = time.monotonic()
            health = self.call("healthz", "GET", "/healthz", timeout=min(self.args.timeout, 10))
            latency = time.monotonic() - t0
            with self.recorder.lock:
                now = time.monotonic()
                if health.status == 200:
                    self.health_latencies.append(round(latency, 3))
                if self.last_health_at is not None:
                    self.health_gaps.append(round(now - self.last_health_at, 2))
                self.last_health_at = now
            self.pool_snapshot()
            self.call("pool_stats", "GET", "/api/v1/pool/stats")
            nap(self.deadline, self.args.sample_every)

    def rotator(self) -> None:
        if self.args.rotate_every <= 0:
            return
        nap(self.deadline, min(5.0, self.args.rotate_every))
        while not self.stop_requested.is_set() and time.monotonic() < self.deadline:
            self.call(
                "rotate",
                "POST",
                f"/api/v1/pool/rotate?n={self.args.rotate_n}",
            )
            nap(self.deadline, self.args.rotate_every)

    def redraw_once(self) -> None:
        target = self.args.redraw_at
        if target is None or target < 0 or target >= self.args.seconds:
            self.redraw = {"skipped": True, "reason": "outside the run window"}
            return
        nap(self.deadline, target)
        if self.stop_requested.is_set() or time.monotonic() >= self.deadline:
            self.redraw = {"skipped": True, "reason": "deadline reached before redraw"}
            return
        with self.recorder.lock:
            lease_id = self.first_v1_id[0] if self.first_v1_id else None
        if lease_id is None:
            snap = self.pool_snapshot()
            ids = (snap or {}).get("ids") or []
            lease_id = ids[0] if ids else "lane-0"
        result: dict[str, Any] = {"id": lease_id, "at": wall(), "attempts": []}
        for attempt in range(3):
            response = self.call(
                "redraw", "POST", "/api/v1/pool/redraw", {"id": lease_id}
            )
            result["attempts"].append({"status": response.status, "body": response.data})
            if response.status == 200:
                result["http_status"] = 200
                result["body"] = response.data
                break
            if response.status != 409 or self.stop_requested.is_set():
                break
            time.sleep(2)
        nap(self.deadline, 2.0)
        result["pool_after"] = self.pool_snapshot("pool_status_after_redraw")
        self.redraw = result

    def proc_monitor(self) -> None:
        if not self.args.wrouter_pid:
            return
        proc = None
        if psutil is not None:
            try:
                proc = psutil.Process(self.args.wrouter_pid)
            except Exception:
                proc = None
        while not self.stop_requested.is_set() and time.monotonic() < self.deadline:
            sample: dict[str, Any] = {"at": wall(), "alive": False}
            if proc is not None:
                try:
                    if proc.is_running():
                        sample.update(
                            alive=True,
                            rss=proc.memory_info().rss,
                            threads=proc.num_threads(),
                            handles=(
                                proc.num_handles() if hasattr(proc, "num_handles") else None
                            ),
                            cpu_s=round(sum(proc.cpu_times()[:2]), 2),
                        )
                except Exception as exc:  # noqa: BLE001 - diagnostics only
                    sample.update(alive=False, error=type(exc).__name__)
            with self.recorder.lock:
                self.proc_samples.append(sample)
            nap(self.deadline, self.args.proc_every)

    # -- readiness / cleanup -------------------------------------------
    def wait_ready(self) -> dict[str, Any] | None:
        deadline = time.monotonic() + self.args.ready_timeout
        last: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            snap = self.pool_snapshot("pool_status_ready")
            last = snap
            if snap is not None:
                expected = self.args.expect_size
                size_ok = expected <= 0 or snap["declared_size"] == expected
                if (
                    snap.get("state") == "ready"
                    and size_ok
                    and snap["down"] == 0
                    and snap["up"] == snap["n"]
                    and (expected <= 0 or snap["up"] == expected)
                ):
                    return snap
            time.sleep(1)
        return last

    def drain_leases(self) -> dict[str, Any]:
        summary: dict[str, Any] = {"attempts": 0, "released": [], "unknown": [], "remaining": None}
        for _ in range(3):
            summary["attempts"] += 1
            response = self.call("leases_drain_get", "GET", "/api/v2/pool/leases")
            if response.status != 200 or not isinstance(response.data, dict):
                nap(self.deadline, 1.0)
                continue
            lease_ids = [lease.get("lease_id") for lease in response.data.get("leases") or []]
            lease_ids = [lease_id for lease_id in lease_ids if lease_id]
            if not lease_ids:
                summary["remaining"] = 0
                return summary
            release = self.call(
                "leases_drain_release", "POST", "/api/v2/pool/release", {"lease_ids": lease_ids}
            )
            if release.status == 200 and isinstance(release.data, dict):
                summary["released"].extend(release.data.get("released") or [])
                summary["unknown"].extend(release.data.get("unknown") or [])
            nap(self.deadline, 1.0)
        response = self.call("leases_drain_final", "GET", "/api/v2/pool/leases")
        if response.status == 200 and isinstance(response.data, dict):
            summary["remaining"] = len(response.data.get("leases") or [])
        else:
            summary["remaining"] = "error"
        return summary

    def server_stats(self, op: str = "pool_stats_final") -> dict[str, Any]:
        response = self.call(op, "GET", "/api/v1/pool/stats")
        return response.data if response.status == 200 and isinstance(response.data, dict) else {}

    # -- run ------------------------------------------------------------
    def run(self) -> int:
        self.started = time.monotonic()
        initial = self.wait_ready()
        if initial is None:
            print("soak: pool did not become ready; is the stand running?", file=sys.stderr)
            return 2
        if self.args.expect_size > 0 and initial["up"] != self.args.expect_size:
            print(
                f"soak: expected {self.args.expect_size} up lanes, saw {initial['up']}",
                file=sys.stderr,
            )
            return 2
        self.initial_pool = initial
        self.started = time.monotonic()
        self.deadline = self.started + self.args.seconds
        self.started_wall = utc_now()
        self.pool_samples.clear()
        print(
            f"soak: {wall()} base={self.args.base} duration={self.args.seconds}s "
            f"workers={self.args.workers} initial_up={initial['up']}",
            flush=True,
        )
        server_before = self.server_stats("pool_stats_before")

        workers = [
            threading.Thread(target=self.worker, args=(i,), daemon=True)
            for i in range(self.args.workers)
        ]
        for thread in workers:
            thread.start()
        monitors = [
            threading.Thread(target=self.sampler, daemon=True),
            threading.Thread(target=self.rotator, daemon=True),
            threading.Thread(target=self.redraw_once, daemon=True),
            threading.Thread(target=self.proc_monitor, daemon=True),
        ]
        for thread in monitors:
            thread.start()

        last_report = 0
        while any(thread.is_alive() for thread in workers):
            time.sleep(1)
            elapsed = int(time.monotonic() - self.started)
            if elapsed and elapsed // self.args.progress_every > last_report // self.args.progress_every:
                last_report = elapsed
                with self.recorder.lock:
                    held = (len(self.held_v1), len(self.held_v2))
                print(
                    f"[{elapsed}s] ops={self.recorder.totals()} held_v1={held[0]} "
                    f"held_v2={held[1]} errors={self.recorder.error_total()}",
                    flush=True,
                )
        self.stop_requested.set()
        for thread in monitors:
            thread.join(timeout=self.args.timeout + 5)
        self.duration_s = round(time.monotonic() - self.started, 1)

        server_after = self.server_stats()
        final_pool = self.pool_snapshot("pool_status_final")
        drain = self.drain_leases()
        self.stop_requested.set()

        with self.recorder.lock:
            counts = {op: dict(counter) for op, counter in sorted(self.recorder.counts.items())}
            errors = dict(self.recorder.errors)
            events = list(self.recorder.events)
            samples = list(self.pool_samples)
            proc_samples = list(self.proc_samples)
            counters = dict(self.counters)
            health_latencies = list(self.health_latencies)
            health_gaps = list(self.health_gaps)

        five_xx = {
            op: {status: n for status, n in statuses.items() if int(status) >= 500}
            for op, statuses in counts.items()
            if any(int(status) >= 500 for status in statuses)
        }
        other_4xx = {
            op: {
                status: n
                for status, n in statuses.items()
                if 400 <= int(status) < 500 and int(status) != 409
            }
            for op, statuses in counts.items()
            if any(400 <= int(status) < 500 and int(status) != 409 for status in statuses)
        }
        down_samples = [sample for sample in samples if sample.get("down", 0) > 0]
        lane_loss = bool(down_samples)
        final_up = final_pool.get("up") if final_pool else None
        final_size = final_pool.get("n") if final_pool else None
        if final_pool is None or final_up != final_size or final_pool.get("down", 0) > 0:
            lane_loss = True
        remaining = drain.get("remaining")
        drain_failed = remaining != 0
        acquire_409 = {
            op: statuses.get(409, 0)
            for op, statuses in counts.items()
            if op in ("v1_acquire", "v2_acquire") and statuses.get(409, 0)
        }
        redraw_body = (self.redraw or {}).get("body")
        redraw_state_down = (
            isinstance(redraw_body, dict) and redraw_body.get("state") == "down"
        )
        redraw_http_error = any(
            isinstance(attempt.get("status"), int)
            and attempt["status"] >= 400
            and attempt["status"] != 409
            for attempt in (self.redraw or {}).get("attempts", [])
        )
        redraw_failed = bool(
            isinstance(redraw_body, dict)
            and (redraw_body.get("rolled_back") or redraw_body.get("error"))
        )
        if redraw_state_down:
            lane_loss = True
        no_cycles = counters.get("v1_acquired", 0) == 0 or counters.get("v2_acquired", 0) == 0
        unexpected_5xx = bool(five_xx)
        unexpected_4xx = bool(other_4xx)
        passed = (
            not unexpected_5xx
            and not unexpected_4xx
            and not acquire_409
            and not redraw_http_error
            and not redraw_failed
            and not lane_loss
            and not drain_failed
            and not no_cycles
        )

        rss = [s["rss"] for s in proc_samples if s.get("alive") and s.get("rss")]
        handles = [
            s["handles"]
            for s in proc_samples
            if s.get("alive") and s.get("handles") is not None
        ]
        threads = [
            s["threads"]
            for s in proc_samples
            if s.get("alive") and s.get("threads") is not None
        ]

        report = {
            "tool": "scripts/soak.py",
            "base": self.args.base,
            "started": getattr(self, "started_wall", utc_now()),
            "duration_s": getattr(self, "duration_s", round(time.monotonic() - self.started, 1)),
            "workers": self.args.workers,
            "rotate_every_s": self.args.rotate_every,
            "redraw_at_s": self.args.redraw_at,
            "lease_ttl_s": self.args.lease_ttl,
            "token_used": bool(self.args.token),
            "status_counts": counts,
            "transport_errors": errors,
            "error_events": events,
            "v1": {
                "acquired": counters.get("v1_acquired", 0),
                "released_ok": counters.get("v1_released_ok", 0),
                "missing_id": counters.get("v1_missing_id", 0),
                "held_at_end": sorted(self.held_v1),
                "note": "v1 release is confirmation-only; it does not reserve a lane",
            },
            "v2": {
                "acquired": counters.get("v2_acquired", 0),
                "heartbeat_ok": counters.get("v2_heartbeat_ok", 0),
                "heartbeat_unknown": counters.get("v2_heartbeat_unknown", 0),
                "released_ok": counters.get("v2_released_ok", 0),
                "release_unknown": counters.get("v2_release_unknown", 0),
                "missing_id": counters.get("v2_missing_id", 0),
                "missing_lease": counters.get("v2_missing_lease", 0),
                "held_at_end": sorted(self.held_v2),
            },
            "rotate": {
                "responses": counts.get("rotate", {}),
                "conflicts_409": counts.get("rotate", {}).get(409, 0),
            },
            "redraw": self.redraw,
            "lanes": {
                "initial": self.initial_pool,
                "size": self.initial_pool.get("n"),
                "samples": len(samples),
                "min_up": min((s.get("up", 0) for s in samples), default=None),
                "down_samples": down_samples,
                "final": final_pool,
                "post_redraw": (self.redraw or {}).get("pool_after"),
            },
            "leases": {"drain": drain},
            "health": {
                "n": len(health_latencies),
                "max_latency_s": max(health_latencies) if health_latencies else None,
                "avg_latency_s": (
                    round(sum(health_latencies) / len(health_latencies), 4)
                    if health_latencies
                    else None
                ),
                "max_gap_s": max(health_gaps) if health_gaps else None,
            },
            "server_stats_before": server_before,
            "server_stats_after": server_after,
            "process": {
                "wrouter_pid": self.args.wrouter_pid or None,
                "samples": len(proc_samples),
                "rss_start": rss[0] if rss else None,
                "rss_end": rss[-1] if rss else None,
                "rss_min": min(rss) if rss else None,
                "rss_max": max(rss) if rss else None,
                "handles_start": handles[0] if handles else None,
                "handles_end": handles[-1] if handles else None,
                "handles_max": max(handles) if handles else None,
                "threads_start": threads[0] if threads else None,
                "threads_end": threads[-1] if threads else None,
                "threads_max": max(threads) if threads else None,
                "psutil": (psutil is not None) if self.args.wrouter_pid else None,
            },
            "checks": {
                "unexpected_5xx": five_xx,
                "unexpected_4xx": other_4xx,
                "unexpected_acquire_409": acquire_409,
                "redraw_state_down": redraw_state_down,
                "redraw_http_error": redraw_http_error,
                "redraw_failed": redraw_failed,
                "no_successful_cycles": no_cycles,
                "lane_loss": lane_loss,
                "drain_failed": drain_failed,
                "expected_409_conflicts": {
                    op: statuses.get(409, 0)
                    for op, statuses in counts.items()
                    if statuses.get(409, 0) and op not in ("v1_acquire", "v2_acquire")
                },
            },
            "kill_check": {
                "pid": self.args.kill_check_pid or None,
                "api_port": split_base(self.args.base)[2],
                "notes": (
                    KILL_CHECK_NOTES.replace("<PID>", str(self.args.kill_check_pid)).replace(
                        "<PORT>", str(split_base(self.args.base)[2])
                    )
                    if self.args.kill_check_pid
                    else KILL_CHECK_NOTES
                ),
            },
            "passed": passed,
            "sample_data": samples,
            "proc_samples": proc_samples,
        }

        report_path = Path(self.args.report)
        try:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_bytes(
                (json.dumps(report, indent=2) + "\n").encode("utf-8")
            )
        except OSError as exc:
            print(f"soak: cannot write report {report_path}: {exc}", file=sys.stderr)
            return 2

        print(
            json.dumps(
                {
                    "passed": passed,
                    "duration_s": report["duration_s"],
                    "v1": report["v1"],
                    "v2": report["v2"],
                    "rotate": report["rotate"],
                    "redraw": {
                        key: self.redraw.get(key)
                        for key in ("id", "http_status", "skipped", "reason")
                    },
                    "lanes": {
                        "size": report["lanes"]["size"],
                        "samples": report["lanes"]["samples"],
                        "min_up": report["lanes"]["min_up"],
                        "down_samples": len(down_samples),
                        "final_up": final_up,
                    },
                    "drain": drain,
                    "unexpected_5xx": five_xx,
                    "unexpected_4xx": other_4xx,
                    "unexpected_acquire_409": acquire_409,
                    "redraw_state_down": redraw_state_down,
                    "redraw_failed": redraw_failed,
                    "report": str(report_path),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
        if self.args.kill_check_pid:
            pid = self.args.kill_check_pid
            port = split_base(self.args.base)[2]
            notes = KILL_CHECK_NOTES.replace("<PID>", str(pid)).replace("<PORT>", str(port))
            print(notes, flush=True)

        if (
            unexpected_5xx
            or unexpected_4xx
            or acquire_409
            or redraw_http_error
            or redraw_failed
            or no_cycles
        ):
            return 3
        if lane_loss:
            return 4
        if drain_failed:
            return 5
        return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Soak a wrouter pool test stand with concurrent v1/v2 lease cycles, "
            "rotate, one redraw and lane/lease leak checks."
        ),
        epilog=KILL_CHECK_NOTES,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--base", default=DEFAULT_BASE,
                        help=f"control-plane base URL (default: {DEFAULT_BASE})")
    parser.add_argument("--token", default=DEFAULT_TOKEN,
                        help="bearer token (default: $WROUTER_TOKEN or the example stand token)")
    parser.add_argument("--seconds", type=float, default=600.0,
                        help="soak duration in seconds (default: 600)")
    parser.add_argument("--workers", type=int, default=8,
                        help="concurrent lease workers (default: 8)")
    parser.add_argument("--report", default="soak-report.json",
                        help="JSON report path (default: soak-report.json)")
    parser.add_argument("--rotate-every", type=float, default=None,
                        help="seconds between rotate calls; 0 disables "
                             "(default: min(20, seconds/6))")
    parser.add_argument("--rotate-n", type=int, default=2,
                        help="lanes requested per rotate (default: 2)")
    parser.add_argument("--redraw-at", type=float, default=None,
                        help="one redraw at this offset in seconds; negative skips "
                             "(default: min(90, max(1, seconds/3)))")
    parser.add_argument("--timeout", type=float, default=30.0,
                        help="per-request timeout in seconds (default: 30)")
    parser.add_argument("--lease-ttl", type=int, default=60,
                        help="v2 lease TTL in seconds (default: 60)")
    parser.add_argument("--owner", default="soak",
                        help="v2 lease owner prefix (default: soak)")
    parser.add_argument("--expect-size", type=int, default=0,
                        help="require this pool size before starting; 0 accepts the stand's size")
    parser.add_argument("--ready-timeout", type=float, default=30.0,
                        help="seconds to wait for a ready pool (default: 30)")
    parser.add_argument("--sample-every", type=float, default=10.0,
                        help="pool/health sample interval in seconds (default: 10)")
    parser.add_argument("--progress-every", type=float, default=60.0,
                        help="progress line interval in seconds (default: 60)")
    parser.add_argument("--wrouter-pid", type=int, default=0,
                        help="optional wrouter PID for RSS/thread/handle leak samples")
    parser.add_argument("--proc-every", type=float, default=30.0,
                        help="process sample interval in seconds (default: 30)")
    parser.add_argument("--kill-check-pid", type=int, default=0,
                        help="print PID-specific kill/orphan checks after the run (never kills)")
    args = parser.parse_args(argv)
    if args.seconds <= 0:
        parser.error("--seconds must be > 0")
    if not 1 <= args.workers <= 64:
        parser.error("--workers must be 1..64")
    if args.timeout <= 0:
        parser.error("--timeout must be > 0")
    if args.lease_ttl <= 0:
        parser.error("--lease-ttl must be > 0")
    if args.expect_size < 0:
        parser.error("--expect-size must be >= 0")
    if args.rotate_n < 1:
        parser.error("--rotate-n must be >= 1")
    if args.sample_every <= 0:
        parser.error("--sample-every must be > 0")
    if args.progress_every <= 0:
        parser.error("--progress-every must be > 0")
    if args.proc_every <= 0:
        parser.error("--proc-every must be > 0")
    if args.ready_timeout < 0:
        parser.error("--ready-timeout must be >= 0")
    if args.wrouter_pid < 0:
        parser.error("--wrouter-pid must be >= 0")
    if args.kill_check_pid < 0:
        parser.error("--kill-check-pid must be >= 0")
    if args.rotate_every is None:
        args.rotate_every = min(20.0, max(1.0, args.seconds / 6.0))
    if args.redraw_at is None:
        args.redraw_at = min(90.0, max(1.0, args.seconds / 3.0))
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        split_base(args.base)
    except ValueError as exc:
        print(f"soak: {exc}", file=sys.stderr)
        return 2
    soak = Soak(args)
    try:
        return soak.run()
    except KeyboardInterrupt:
        soak.stop_requested.set()
        print("soak: interrupted", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
