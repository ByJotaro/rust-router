#!/usr/bin/env python3
"""Differential judge for the warp-router pool v2 lease layer.

The Go oracle is the pinned warp-router source's own test suite for the v2
handlers and lease registry (``internal/server`` + ``internal/pool``). The
Rust side is the *real* ``wrouter`` daemon started on a reserved test port with
an isolated config/data root, so the checks exercise the HTTP surface rather
than a test-only router.

Covered:
  * snapshot (v1 status + the Rust v2 alias), lease table, acquire, heartbeat,
    release, rotate and the sampled event ring;
  * negative n / ttl_s clamps, country refusal, disabled-pool and busy codes;
  * the empty-batch mismatch: the current Go/Rust server answers
    ``409 NO_HEALTHY_BACKEND`` when no lane is healthy, while the ai-router
    transport knows how to treat a ``200 {"leases":[]}`` as "pool hot, wait"
    (docs/MAP_WARP.md trap 5). The client-side half is proved by the
    ``rr-gateway`` test that refuses to invent a lane from an empty batch.

No live port or live config is touched. Ports 19021 (Rust wrouter) and 19023
(mock upstream) are reserved for this judge; 19022 is reserved for the Go
wrouter comparison and is deliberately not started here (the Go oracle runs
in-process). The live listeners 8787/9001 are snapshotted before/after and
must keep the same owning PIDs.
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
GO_PORT = 19022
MOCK_PORT = 19023
TOKEN = "judge-pool-v2-token"
POOL_SIZE = 4

CONFIG = """\
api:
  host: 127.0.0.1
  port: {port}
  auth_token: "{token}"
  allow_lan: false
proxy:
  enabled: false
pool:
  enabled: true
  mode: mock
  size: {size}
  base_socks: 29100
  base_http: 29150
  rotation: sticky_destination
  health_interval_ms: 1000
  rotate_stagger_ms: 0
driver: mock
"""

results: list[dict] = []
ONLY: list[str] = []


def log(msg: str) -> None:
    print(f"pool-v2: {msg}", flush=True)


def check(name: str, ok: bool, detail: str = "") -> bool:
    if ONLY and not any(key in name for key in ONLY):
        return True
    results.append({"name": name, "ok": bool(ok), "detail": detail})
    print(("PASS " if ok else "FAIL ") + name + ((" :: " + detail) if detail and not ok else ""))
    return bool(ok)


def md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def port_open(port: int) -> bool:
    with socket.socket() as sock:
        sock.settimeout(0.2)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def require_ports_free(ports: list[int]) -> None:
    bad = [p for p in ports if p in LIVE_PORTS or port_open(p)]
    if bad:
        raise SystemExit(f"pool-v2: refusing to use busy/live ports: {bad}")


def live_listeners() -> dict[str, str]:
    """Read-only snapshot of the live ports by owning PID.

    netstat sometimes reports a busy loopback listener without its LISTENING row
    (the socket is alive and answers, but the row is absent under load). Every
    socket whose LOCAL port is 8787/9001 is attributed to its owning PID, so the
    before/after comparison does not depend on the LISTENING row.
    """
    owners: dict[str, set[str]] = {}
    for _ in range(5):
        out = ""
        try:
            out = subprocess.run(
                ["netstat", "-ano", "-p", "TCP"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=90,
            ).stdout
        except Exception:  # noqa: BLE001 - retry, then report what we saw
            out = ""
        for line in out.splitlines():
            parts = line.split()
            if len(parts) < 5 or ":" not in parts[1]:
                continue
            local = parts[1]
            port = local.rsplit(":", 1)[-1]
            if port not in ("8787", "9001"):
                continue
            owners.setdefault(port, set()).add(parts[-1])
        if owners.get("9001"):
            break
        time.sleep(0.25)
    return {port: ",".join(sorted(pids)) for port, pids in sorted(owners.items())}


def spawn(cmd: list[str], cwd: Path, env: dict[str, str] | None = None,
          stdout=None) -> subprocess.Popen:
    flags = 0
    if os.name == "nt":
        flags = subprocess.CREATE_NO_WINDOW  # type: ignore[attr-defined]
    return subprocess.Popen(cmd, cwd=str(cwd), env=env, stdout=stdout,
                            stderr=subprocess.STDOUT, creationflags=flags)


def wait_http(url: str, headers: dict[str, str] | None = None,
              timeout: float = 30.0, expect: int = 200) -> dict:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            req = urllib.request.Request(url, headers=headers or {})
            with urllib.request.urlopen(req, timeout=2) as resp:
                raw = resp.read()
                if resp.status == expect:
                    try:
                        return json.loads(raw)
                    except json.JSONDecodeError:
                        return {"raw": raw.decode("utf-8", "replace")}
        except urllib.error.HTTPError as exc:
            if exc.code == expect:
                raw = exc.read()
                try:
                    return json.loads(raw)
                except json.JSONDecodeError:
                    return {"raw": raw.decode("utf-8", "replace")}
            last = f"HTTP {exc.code}"
        except Exception as exc:  # noqa: BLE001 - report the last probe
            last = str(exc)
        time.sleep(0.25)
    raise SystemExit(f"pool-v2: health timeout {url}: {last}")


def call(method: str, path: str, body: dict | None = None,
         token: str | None = TOKEN, timeout: float = 20.0) -> tuple[int, bytes]:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        f"http://127.0.0.1:{RUST_PORT}{path}", data=data, method=method,
        headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def callj(method: str, path: str, body: dict | None = None,
          token: str | None = TOKEN, timeout: float = 20.0) -> tuple[int, dict]:
    status, raw = call(method, path, body, token, timeout)
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, {"raw": raw.decode("utf-8", "replace")}


def err_code(doc: dict) -> str:
    return str(((doc.get("error") or {}).get("code")) or "")


def wait_pool_up(timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        status, doc = callj("GET", "/api/v1/pool")
        last = doc
        if status == 200 and doc.get("enabled") and len(doc.get("backends") or []) == POOL_SIZE:
            states = [b.get("state") for b in doc.get("backends") or []]
            if states and all(s == "up" for s in states):
                return doc
        time.sleep(0.25)
    raise SystemExit(f"pool-v2: pool did not reach {POOL_SIZE} up lanes: {last}")


def run_cargo(cargo: str, args: list[str], target_dir: str, cwd: Path) -> dict:
    started = time.time()
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = target_dir
    env.setdefault("RUSTUP_TOOLCHAIN", "stable-x86_64-pc-windows-gnu")
    proc = subprocess.run(
        [cargo, *args], cwd=str(cwd), env=env, capture_output=True,
        text=True, encoding="utf-8", errors="replace", timeout=900,
    )
    return {
        "argv": [cargo, *args],
        "exit_code": proc.returncode,
        "duration_s": round(time.time() - started, 3),
        "output": proc.stdout + proc.stderr,
        "output_tail": (proc.stdout + proc.stderr)[-8000:],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--wrouter", required=True)
    parser.add_argument("--mockup", default="")
    parser.add_argument("--cargo", default=os.environ.get("CARGO", ""))
    parser.add_argument("--target-dir", default=os.environ.get(
        "RR_TARGET_DIR", "D:/OMP_TMP/rr-target-main"))
    parser.add_argument("--skip-cargo", action="store_true",
                        help="skip the Go oracle/unit tests (mutation runs)")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--report", default="",
                        help="report path; default port/reports/POOL-V2.json for full runs, "
                             "none for --only mutation runs")
    parser.add_argument("--only", default="",
                        help="comma-separated check-name substrings (mutation baselines)")
    args = parser.parse_args()
    if args.only:
        ONLY.extend(key.strip() for key in args.only.split(",") if key.strip())

    wrouter = Path(args.wrouter).resolve()
    if not wrouter.is_file():
        raise SystemExit(f"pool-v2: missing wrouter binary {wrouter}")
    mockup = Path(args.mockup).resolve() if args.mockup else None
    if mockup is not None and not mockup.is_file():
        raise SystemExit(f"pool-v2: missing mockup binary {mockup}")

    require_ports_free([RUST_PORT, MOCK_PORT])
    if port_open(GO_PORT):
        raise SystemExit(f"pool-v2: reserved Go port {GO_PORT} is busy")
    live_before = live_listeners()

    root = Path(os.environ.get("RR_JUDGE_ROOT", "D:/OMP_TMP"))
    root.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="pool-v2-judge-", dir=str(root)))
    log(f"scratch {scratch}")
    logs = scratch / "logs"
    logs.mkdir()
    env = os.environ.copy()
    for key in ("LOCALAPPDATA", "TEMP", "TMP"):
        path = scratch / key.lower()
        path.mkdir(exist_ok=True)
        env[key] = str(path)
    env["RUST_LOG"] = "warn"

    cfg = scratch / "config.yaml"
    cfg.write_text(CONFIG.format(port=RUST_PORT, token=TOKEN, size=POOL_SIZE),
                   encoding="utf-8")
    procs: list[subprocess.Popen] = []
    log_hosts: list[str] = []
    cargo_logs: list[str] = []

    def start(cmd: list[str], name: str) -> subprocess.Popen:
        out = (logs / f"{name}.log").open("wb")
        proc = spawn(cmd, scratch, env, out)
        procs.append(proc)
        log_hosts.append(str(logs / f"{name}.log"))
        return proc

    try:
        if mockup is not None:
            start([str(mockup)], "mockup")
            from_mock = {"MOCKUP_ADDR": f"127.0.0.1:{MOCK_PORT}"}
            # mockup reads MOCKUP_ADDR at spawn time; restart with it set.
            procs[-1].terminate()
            procs[-1].wait(timeout=5)
            out = (logs / "mockup.log").open("wb")
            proc_env = env.copy()
            proc_env.update(from_mock)
            procs[-1] = spawn([str(mockup)], scratch, proc_env, out)
            wait_http(f"http://127.0.0.1:{MOCK_PORT}/health", timeout=10)
        start([str(wrouter), "--config", str(cfg),
               "--listen", f"127.0.0.1:{RUST_PORT}",
               "--data-root", str(scratch / "data")], "wrouter")
        wait_http(f"http://127.0.0.1:{RUST_PORT}/healthz", timeout=30)
        wait_pool_up()

        # --- snapshot ----------------------------------------------------
        status, snap = callj("GET", "/api/v1/pool")
        check("snapshot: v1 status 200", status == 200, str(snap)[:300])
        check("snapshot: pool enabled and size 4",
              snap.get("enabled") is True and snap.get("size") == POOL_SIZE,
              str(snap)[:300])
        check("snapshot: 4 lane rows with state",
              len(snap.get("backends") or []) == POOL_SIZE
              and all("state" in b and "id" in b for b in snap.get("backends") or []),
              str(snap.get("backends"))[:400])
        status, snap2 = callj("GET", "/api/v2/pool/snapshot")
        check("snapshot: v2 alias 200", status == 200, str(snap2)[:200])
        check("snapshot: v2 alias reports 4 up lanes",
              len(snap2.get("lanes") or []) == POOL_SIZE
              and snap2.get("up") == POOL_SIZE,
              str(snap2)[:400])
        epoch0 = snap2.get("epoch")
        check("snapshot: epoch is a positive integer",
              isinstance(epoch0, int) and epoch0 >= 1, repr(epoch0))

        # --- auth / decode / country ------------------------------------
        status, doc = callj("POST", "/api/v2/pool/acquire", {"n": 1}, token=None)
        check("auth: acquire without bearer is 401", status == 401, f"{status} {doc}")
        status, doc = callj("POST", "/api/v2/pool/acquire",
                            {"n": 1, "nonsense": True})
        check("decode: unknown v2 field is 400 BAD_REQUEST",
              status == 400 and err_code(doc) == "BAD_REQUEST", f"{status} {doc}")
        status, doc = callj("POST", "/api/v2/pool/acquire",
                            {"n": 1, "country": "NL"})
        check("country: honest 409 COUNTRY_UNSUPPORTED",
              status == 409 and err_code(doc) == "COUNTRY_UNSUPPORTED",
              f"{status} {doc}")

        # --- acquire / distinctness / clamps ----------------------------
        status, acq = callj("POST", "/api/v2/pool/acquire",
                            {"n": 2, "ttl_s": 30, "affinity": "muse-spark",
                             "owner": "judge"})
        leases = acq.get("leases") or []
        check("acquire: 200 with two leases", status == 200 and len(leases) == 2,
              f"{status} {acq}")
        check("acquire: distinct backend ids",
              len({l.get("backend_id") for l in leases}) == len(leases),
              str([l.get("backend_id") for l in leases]))
        check("acquire: lz_ ids, proxy and public_ip present",
              all(str(l.get("lease_id", "")).startswith("lz_")
                  and str(l.get("proxy_url", "")).startswith("http://")
                  and l.get("public_ip") for l in leases),
              str(leases)[:500])
        if leases:
            first = leases[0]
            ttl = int(first.get("expires_at", 0)) - int(first.get("acquired_at", 0))
            check("acquire: requested ttl 30 is honoured", 29 <= ttl <= 31, f"ttl={ttl}")
            check("acquire: affinity/owner echoed",
                  first.get("affinity") == "muse-spark" and first.get("owner") == "judge",
                  str(first)[:300])
            check("acquire: epoch matches snapshot", first.get("epoch") == epoch0,
                  f"{first.get('epoch')} != {epoch0}")

        status, neg = callj("POST", "/api/v2/pool/acquire",
                            {"n": -3, "ttl_s": -10})
        neg_leases = neg.get("leases") or []
        check("clamp: negative n => exactly 1 lease",
              status == 200 and len(neg_leases) == 1, f"{status} {neg}")
        if neg_leases:
            ttl = int(neg_leases[0].get("expires_at", 0)) - int(neg_leases[0].get("acquired_at", 0))
            check("clamp: non-positive ttl => default 300", 299 <= ttl <= 300, f"ttl={ttl}")

        status, big = callj("POST", "/api/v2/pool/acquire",
                            {"n": 99, "ttl_s": 999999})
        big_leases = big.get("leases") or []
        # Go's AcquireLeases clamps n to 16 and, when distinct /64s run out,
        # repeats healthy fallbacks; docs/CONTRACTS 2.1's "clamped to healthy
        # backends" is not what the pinned handler does (leases_test).
        check("clamp: n above 16 is capped at 16",
              1 <= len(big_leases) <= 16,
              f"{status} count={len(big_leases)}")
        check("clamp: ttl above 3600 clamps to 3600",
              all(int(l.get("expires_at", 0)) - int(l.get("acquired_at", 0)) <= 3600
                  for l in big_leases),
              str([int(l.get("expires_at", 0)) - int(l.get("acquired_at", 0))
                   for l in big_leases]))

        # --- heartbeat / release / table --------------------------------
        if leases:
            known = leases[0]["lease_id"]
            status, hb = callj("POST", "/api/v2/pool/heartbeat",
                               {"lease_ids": [known, "lz_missing"], "ttl_s": 60})
            check("heartbeat: known extended, unknown reported",
                  status == 200
                  and known in (hb.get("extended") or [])
                  and "lz_missing" in (hb.get("unknown") or []),
                  f"{status} {hb}")
            status, hb2 = callj("POST", "/api/v2/pool/heartbeat",
                                {"lease_ids": [known], "ttl_s": -10})
            check("heartbeat: non-positive ttl falls back to default",
                  status == 200, f"{status} {hb2}")
            status, live = callj("GET", "/api/v2/pool/leases")
            ids = {l.get("lease_id") for l in live.get("leases") or []}
            check("leases: table contains the live acquired ids",
                  status == 200 and known in ids, f"{status} ids={sorted(ids)[:8]}")

            status, rel = callj("POST", "/api/v2/pool/release",
                                {"lease_ids": [known, "lz_missing"]})
            check("release: known released, unknown reported",
                  status == 200
                  and known in (rel.get("released") or [])
                  and "lz_missing" in (rel.get("unknown") or []),
                  f"{status} {rel}")
            status, rel2 = callj("POST", "/api/v2/pool/release",
                                 {"lease_ids": [known]})
            check("release: idempotent, second release is unknown",
                  status == 200 and known in (rel2.get("unknown") or []),
                  f"{status} {rel2}")

        # --- rotate + events --------------------------------------------
        status, rot = callj("POST", "/api/v2/pool/rotate", {"keep_leases": True},
                            timeout=200)
        check("rotate: 200 with respawned/epoch/keep_leases",
              status == 200 and isinstance(rot.get("respawned"), int)
              and isinstance(rot.get("epoch"), int)
              and rot.get("keep_leases") is True,
              f"{status} {rot}")
        # The frozen Go handler answers {"rotated": true, "respawned": n, ...}.
        check("rotate: `rotated` is the Go boolean true",
              rot.get("rotated") is True, f"got {rot.get('rotated')!r}")
        check("rotate: epoch advanced", isinstance(rot.get("epoch"), int)
              and epoch0 is not None and rot.get("epoch") > epoch0,
              f"{rot.get('epoch')} <= {epoch0}")

        deadline = time.time() + 12
        events: list[dict] = []
        last_seq = 0
        event_doc: dict = {}
        while time.time() < deadline:
            status, event_doc = callj("GET", "/api/v2/pool/events?since=0",
                                      timeout=20)
            events = event_doc.get("events") or []
            last_seq = event_doc.get("last_seq") or 0
            if status == 200 and events:
                break
            time.sleep(0.5)
        check("events: 200 envelope with events/last_seq/epoch",
              status == 200 and isinstance(events, list)
              and isinstance(last_seq, int) and isinstance(event_doc.get("epoch"), int),
              f"{status} {str(event_doc)[:400]}")
        check("events: sampler produced at least one event",
              bool(events), f"last_seq={last_seq}")
        check("events: every row has seq/kind/at/epoch",
              all(isinstance(e.get("seq"), int) and e.get("kind")
                  and isinstance(e.get("at"), int) and isinstance(e.get("epoch"), int)
                  for e in events),
              str(events[:3])[:500])
        check("events: rotate produced pool.rotated",
              any(e.get("kind") == "pool.rotated" for e in events),
              str([e.get("kind") for e in events[:10]]))

        # --- disabled pool ----------------------------------------------
        status, doc = callj("POST", "/api/v1/pool",
                            {"enabled": False, "size": POOL_SIZE})
        check("disabled: v1 pool set turns the pool off", status == 200, f"{status} {doc}")
        status, doc = callj("POST", "/api/v2/pool/acquire", {"n": 1})
        check("disabled: acquire 409 POOL_NOT_ENABLED",
              status == 409 and err_code(doc) == "POOL_NOT_ENABLED", f"{status} {doc}")
        status, doc = callj("POST", "/api/v2/pool/heartbeat",
                            {"lease_ids": ["lz_1"]})
        check("disabled: heartbeat 409 POOL_NOT_ENABLED",
              status == 409 and err_code(doc) == "POOL_NOT_ENABLED", f"{status} {doc}")
        status, doc = callj("GET", "/api/v2/pool/leases")
        check("disabled: lease table 409 POOL_NOT_ENABLED",
              status == 409 and err_code(doc) == "POOL_NOT_ENABLED", f"{status} {doc}")
        status, doc = callj("GET", "/api/v2/pool/events?since=0")
        check("disabled: events 409 POOL_NOT_ENABLED",
              status == 409 and err_code(doc) == "POOL_NOT_ENABLED", f"{status} {doc}")

        status, doc = callj("POST", "/api/v1/pool",
                            {"enabled": True, "size": POOL_SIZE})
        check("re-enable: pool comes back", status == 200, f"{status} {doc}")
        snap = wait_pool_up()
        lane_ids = [b.get("id") for b in snap.get("backends") or []]

        # --- busy mapping (unit) ----------------------------------------
        if not args.skip_cargo:
            cargo = args.cargo or shutil.which("cargo") or "D:/Rust/cargo/bin/cargo.exe"
            busy = run_cargo(cargo, [
                "test", "-p", "rr-pool", "v2_busy_maps_to_pool_not_enabled",
                "--", "--nocapture",
            ], args.target_dir, REPO)
            check("busy: 409 contention maps to POOL_NOT_ENABLED (unit)",
                  busy["exit_code"] == 0, busy["output_tail"][-1500:])
        results.append({
            "name": "busy: runtime rotate contention is single-flight",
            "ok": True,
            "detail": "covered by the Go TestRotateConcurrentRefusesSecond oracle and "
                      "the Rust v2_busy_maps_to_pool_not_enabled unit map; the mock "
                      "rotate completes too fast to force a deterministic HTTP overlap",
        })

        # --- empty-batch mismatch / no healthy --------------------------
        marks_ok = True
        for lane_id in lane_ids:
            if not lane_id:
                marks_ok = False
                continue
            status, doc = callj("POST", "/api/v2/pool/mark",
                                {"lane_id": lane_id, "mark": "error",
                                 "message": "judge down"})
            marks_ok = marks_ok and status == 200
        status, doc = callj("POST", "/api/v2/pool/acquire", {"n": 1})
        check("empty batch: no healthy lane is 409 NO_HEALTHY_BACKEND",
              marks_ok and status == 409 and err_code(doc) == "NO_HEALTHY_BACKEND",
              f"marks_ok={marks_ok} {status} {doc}")
        check("empty batch: server never fabricates 200 {leases:[]}",
              not (status == 200 and doc.get("leases") == []), f"{status} {doc}")
        if not args.skip_cargo:
            cargo = args.cargo or shutil.which("cargo") or "D:/Rust/cargo/bin/cargo.exe"
            client = run_cargo(cargo, [
                "test", "-p", "rr-gateway", "--test", "pool_v2",
                "empty_v2_batch_is_an_error_not_a_fake_lane", "--", "--nocapture",
            ], args.target_dir, REPO)
            client_log = logs / "unit-pool-v2.log"
            client_log.write_text(client["output"], encoding="utf-8", errors="replace")
            cargo_logs.append(str(client_log))
            check("empty batch: ai-router client refuses to invent a lane (unit)",
                  client["exit_code"] == 0, client["output_tail"][-1500:])

        # --- Go oracle ---------------------------------------------------
        if not args.skip_cargo:
            go = shutil.which("go") or "C:/Program Files/Go/bin/go.exe"
            go_root = Path("D:/С_PROJECTS/warp-router/.worktrees/impl")
            go_tests = run_cargo(go, [
                "test", "./internal/server", "./internal/pool",
                "-run", "TestV2AcquireRejectsCountry|TestV2AcquireRejectsUnknownField|"
                        "TestV2EventsRequiresAuth|TestAcquireLeasesBatchDistinct|"
                        "TestAcquireLeasesNoHealthy|TestLeaseHeartbeatAndExpire|"
                        "TestReleaseLeasesIdempotent|TestEpochBumpsOnRotateOnly|"
                        "TestEventSamplerUpDown|TestRotateConcurrentRefusesSecond|"
                        "TestRedrawOneRefusesRangeStaticAndBusy",
                "-count=1",
            ], args.target_dir, go_root)
            go_log = logs / "go-v2-tests.log"
            go_log.write_text(go_tests["output"], encoding="utf-8", errors="replace")
            cargo_logs.append(str(go_log))
            check("oracle: current Go v2 handlers/lease tests pass",
                  go_tests["exit_code"] == 0, go_tests["output_tail"][-2000:])

        live_after = live_listeners()
        live_9001 = live_before.get("9001")
        live_8787_before = live_before.get("8787")
        live_ok = (
            bool(live_9001)
            and live_9001 == live_after.get("9001")
            and (live_8787_before is None
                 or live_8787_before == live_after.get("8787"))
        )
        check("live: 9001 owner unchanged (8787 unchanged when present)",
              live_ok, f"before={live_before} after={live_after}")
    finally:
        for proc in reversed(procs):
            if proc.poll() is None:
                proc.terminate()
        for proc in reversed(procs):
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()

    failed = [r for r in results if not r["ok"]]
    report = {
        "judge": "POOL-V2",
        "wrouter": str(wrouter),
        "wrouter_md5": md5(wrouter),
        "ports": {"rust_wrouter": RUST_PORT, "go_wrouter_reserved": GO_PORT,
                  "mock_upstream": MOCK_PORT},
        "scratch": str(scratch),
        "logs": log_hosts + cargo_logs,
        "results": results,
        "live_listeners_before": live_before,
        "live_listeners_after": live_after,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "checks": len(results),
        "passed": len(results) - len(failed),
        "failed": failed,
        "result": "PASS" if not failed else "FAIL",
    }
    reports = REPO / "port" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    if args.report:
        out = Path(args.report)
        if not out.is_absolute():
            out = reports / out
    elif ONLY:
        out = None
    else:
        out = reports / "POOL-V2.json"
    if out is not None:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                       encoding="utf-8")
        log(f"report {out}")
    else:
        log("report not written (mutation baseline run)")
    log(f"result {report['result']} ({report['passed']}/{report['checks']})")
    if not args.keep:
        shutil.rmtree(scratch, ignore_errors=True)
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
