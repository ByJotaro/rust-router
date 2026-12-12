#!/usr/bin/env python3
"""Paired gate A/B: the official opencode CLI vs the Rust ``gate-probe``.

Retained acceptance harness for the Phase-1 gate (docs/PLAN.md). It only talks
to an already running disposable WARP stand: it never starts, stops or
reconfigures a daemon, and it refuses the live ports.

Sequence:

1. resolve the official CLI and ``gate-probe`` binaries and record the CLI
   version;
2. proxy-bogus negative control: point the CLI at a closed loopback proxy. A
   successful run means the binary ignores ``HTTP(S)_PROXY`` (measured for
   opencode 2.0.14), so it cannot be pinned to a lane and the pair is
   inconclusive. opencode 2.4.x honours the proxy and fails the control;
3. one real prompt through the selected lane using ``HTTP(S)_PROXY`` with a
   clean HOME/XDG, then immediately a Rust ``gate-probe`` on the same lane; the
   lane's public exit IP is recorded with a Cloudflare trace through the lane;
4. ``--streams`` concurrent gate probes distributed round-robin over the lanes,
   requiring ``--min-ok`` HTTP 200s (default: 87.5%, i.e. 14/16);
5. a JSON report under ``port/reports/``; exit 0 only when both the pair and
   the stream gate pass.

The stand must already be up, e.g.:

    powershell -File scripts/stand-warp.ps1 -NoBuild
    cargo build -p gate-probe

    python scripts/gate-paired.py \
        --lane 127.0.0.1:28072 --lane 127.0.0.1:28071 \
        --lane 127.0.0.1:28075 --lane 127.0.0.1:28077 --streams 16

No product code, live port or shared state is touched.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
REPORTS_DIR = REPO / "port" / "reports"
LIVE_PORTS = {9001, 9002, 8787, 17890, 1080, 8118}
PROMPT = "reply with the single word ok"
TRACE_URL = "https://www.cloudflare.com/cdn-cgi/trace"
CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def refuse_live(addr: str) -> None:
    port = urllib.parse.urlsplit(addr).port
    if port is None:
        return
    if port in LIVE_PORTS or 8750 <= port <= 8769 or 8250 <= port <= 8269:
        raise SystemExit(f"refusing live port {port}; use a disposable stand lane (docs/PORTS.md)")


def normalize_lane(value: str) -> str:
    lane = value.strip()
    if "://" not in lane:
        lane = "http://" + lane
    parts = urllib.parse.urlsplit(lane)
    if parts.scheme != "http" or not parts.hostname or not parts.port:
        raise SystemExit(f"bad lane address {value!r}; expected http://host:port")
    refuse_live(lane)
    return lane.rstrip("/")


def resolve_gateprobe(explicit: str | None) -> Path:
    candidates: list[Path] = []
    if explicit:
        candidates.append(Path(explicit))
    env = os.environ.get("GATE_PROBE")
    if env:
        candidates.append(Path(env))
    target = os.environ.get("CARGO_TARGET_DIR")
    if target:
        candidates.extend([Path(target) / "release" / "gate-probe.exe",
                           Path(target) / "debug" / "gate-probe.exe"])
    candidates.extend([REPO / "target" / "release" / "gate-probe.exe",
                       REPO / "target" / "debug" / "gate-probe.exe"])
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    raise SystemExit("gate-probe not found; pass --gateprobe or set GATE_PROBE / CARGO_TARGET_DIR")


def resolve_opencode(explicit: str | None) -> Path:
    candidates: list[Path] = []
    if explicit:
        candidates.append(Path(explicit))
    env = os.environ.get("OPENCODE_EXE")
    if env:
        candidates.append(Path(env))
    home = Path.home()
    # The npm distribution (@opencode/cli) is the current official CLI and the
    # one measured to honour HTTP(S)_PROXY; prefer it over the bun shim.
    candidates.append(home / "AppData" / "Roaming" / "npm" / "node_modules"
                      / "@opencode" / "cli" / "bin" / "opencode.exe")
    candidates.append(home / ".bun" / "bin" / "opencode.exe")
    which = shutil.which("opencode")
    if which:
        candidates.append(Path(which))
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    raise SystemExit("opencode CLI not found; pass --opencodeexe or set OPENCODE_EXE")


def runtime_dir(explicit: str | None) -> Path:
    if explicit:
        path = Path(explicit)
        path.mkdir(parents=True, exist_ok=True)
        return path
    scratch = os.environ.get("OMP_SCRATCH")
    if scratch:
        path = Path(scratch) / "gate-paired-runtime"
        path.mkdir(parents=True, exist_ok=True)
        return path
    jet = Path("D:/OMP_TMP")
    if jet.is_dir():
        path = Path(tempfile.mkdtemp(prefix="gate-paired-", dir=str(jet)))
        return path
    return Path(tempfile.mkdtemp(prefix="gate-paired-"))


def clean_cli_env(runtime: Path, proxy: str | None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}}
    home = runtime / "home"
    for sub in ("", "data", "config", "cache", "tmp", "cwd"):
        (home / sub).mkdir(parents=True, exist_ok=True)
    env["HOME"] = str(home)
    env["USERPROFILE"] = str(home)
    env["XDG_DATA_HOME"] = str(home / "data")
    env["XDG_CONFIG_HOME"] = str(home / "config")
    env["XDG_CACHE_HOME"] = str(home / "cache")
    env["TMP"] = env["TEMP"] = str(home / "tmp")
    if proxy:
        for key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
            env[key] = proxy
        env["NO_PROXY"] = env["no_proxy"] = "127.0.0.1,localhost"
    return env


def scrub(text: str, limit: int = 4000) -> str:
    text = re.sub(r"\x1b\[[0-9;]*m", "", text or "")
    text = re.sub(r"ses_[A-Za-z0-9]+", "ses_REDACTED", text)
    text = re.sub(r"sk-[A-Za-z0-9_-]{8,}", "sk-REDACTED", text)
    return text[:limit]


def run_cli(exe: Path, model: str, proxy: str, timeout: float, runtime: Path) -> dict:
    cmd = [str(exe), "run", "--standalone", "--model", model, PROMPT]
    started = time.time()
    try:
        proc = subprocess.run(
            cmd, cwd=str(runtime / "home" / "cwd"),
            env=clean_cli_env(runtime, proxy), capture_output=True, text=True,
            timeout=timeout, creationflags=CREATE_NO_WINDOW,
        )
        return {
            "cmd": cmd, "proxy": proxy, "rc": proc.returncode,
            "elapsed_s": round(time.time() - started, 3),
            "stdout": scrub(proc.stdout), "stderr": scrub(proc.stderr),
        }
    except subprocess.TimeoutExpired as exc:
        return {
            "cmd": cmd, "proxy": proxy, "rc": None, "timeout": True,
            "elapsed_s": round(time.time() - started, 3),
            "stdout": scrub((exc.stdout or "") if isinstance(exc.stdout, str) else ""),
            "stderr": scrub((exc.stderr or "") if isinstance(exc.stderr, str) else ""),
        }


def probe(gateprobe: Path, lane: str, model: str, timeout: int) -> dict:
    cmd = [str(gateprobe), "--lane", lane, "--model", model,
           "--timeout", str(timeout), "--json"]
    started = time.time()
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=timeout + 20, creationflags=CREATE_NO_WINDOW)
        data = None
        for line in reversed(proc.stdout.strip().splitlines()):
            try:
                data = json.loads(line)
                break
            except json.JSONDecodeError:
                continue
        return {"lane": lane, "rc": proc.returncode,
                "elapsed_s": round(time.time() - started, 3),
                "data": data, "stderr": scrub(proc.stderr, 1000)}
    except subprocess.TimeoutExpired:
        return {"lane": lane, "rc": None, "timeout": True,
                "elapsed_s": round(time.time() - started, 3),
                "data": None, "stderr": "probe timeout"}


def lane_trace(lane: str, timeout: float = 15.0) -> dict:
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": lane, "https": lane}))
    request = urllib.request.Request(TRACE_URL, headers={"User-Agent": "gate-paired/1.0"})
    try:
        with opener.open(request, timeout=timeout) as response:
            body = response.read(4096).decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001 - trace is evidence, not a gate
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    fields = {}
    for line in body.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            fields[key] = value
    return {"ok": True, "ip": fields.get("ip"), "colo": fields.get("colo"),
            "loc": fields.get("loc")}


def closed_loopback_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def cli_version(exe: Path) -> dict:
    try:
        proc = subprocess.run([str(exe), "--version"], capture_output=True,
                              text=True, timeout=120, creationflags=CREATE_NO_WINDOW)
        first = next((line.strip() for line in proc.stdout.splitlines() if line.strip()), "")
        return {"rc": proc.returncode, "version": first or scrub(proc.stderr, 300)}
    except Exception as exc:  # noqa: BLE001
        return {"rc": None, "version": None, "error": f"{type(exc).__name__}: {exc}"}


def write_report(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temp, path)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Paired A/B: official opencode CLI and Rust gate-probe on a disposable WARP lane, plus a concurrent stream gate.",
        epilog="The stand must already be running on test ports; this script never starts or stops it.",
    )
    parser.add_argument("--lane", action="append", required=True, metavar="HOST:PORT",
                        help="lane HTTP CONNECT address (repeatable; first pair lane, all lanes for the stream gate)")
    parser.add_argument("--model", default="deepseek-v4.1-flash-free",
                        help="bare model id for gate-probe (default: %(default)s)")
    parser.add_argument("--cli-model", default=None,
                        help="model id for the CLI; default opencode/<model>")
    parser.add_argument("--streams", type=int, default=16,
                        help="concurrent gate-probe requests (default: %(default)s)")
    parser.add_argument("--min-ok", type=int, default=None,
                        help="minimum HTTP 200s for the stream gate (default: ceil(streams*0.875))")
    parser.add_argument("--pair-lane", type=int, default=0,
                        help="index into --lane used for the CLI/gate-probe pair (default: 0)")
    parser.add_argument("--opencodeexe", default=None, help="official opencode CLI path")
    parser.add_argument("--gateprobe", default=None, help="gate-probe binary path")
    parser.add_argument("--report", default=None,
                        help="JSON report path (default: port/reports/gate-paired-<UTC>.json)")
    parser.add_argument("--cli-timeout", type=float, default=180.0,
                        help="seconds for the lane CLI run (default: %(default)s)")
    parser.add_argument("--bogus-timeout", type=float, default=45.0,
                        help="seconds for the proxy-bogus negative control (default: %(default)s)")
    parser.add_argument("--probe-timeout", type=int, default=60,
                        help="seconds per gate-probe request (default: %(default)s)")
    parser.add_argument("--runtime-dir", default=None,
                        help="clean HOME/XDG root (default: OMP_SCRATCH or D:/OMP_TMP or system temp)")
    parser.add_argument("--keep-runtime", action="store_true",
                        help="keep the clean HOME/XDG runtime directory")
    args = parser.parse_args()

    if args.streams < 1:
        parser.error("--streams must be >= 1")
    lanes = [normalize_lane(value) for value in args.lane]
    if not 0 <= args.pair_lane < len(lanes):
        parser.error("--pair-lane out of range")
    min_ok = args.min_ok if args.min_ok is not None else math.ceil(args.streams * 0.875)
    if not 0 <= min_ok <= args.streams:
        parser.error("--min-ok must be between 0 and --streams")

    gateprobe = resolve_gateprobe(args.gateprobe)
    opencode = resolve_opencode(args.opencodeexe)
    pair_lane = lanes[args.pair_lane]
    cli_model = args.cli_model or f"opencode/{args.model}"
    runtime = runtime_dir(args.runtime_dir)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    report_path = Path(args.report) if args.report else REPORTS_DIR / f"gate-paired-{stamp}.json"
    if not report_path.is_absolute():
        report_path = REPO / report_path

    started_at = datetime.now(timezone.utc).isoformat()
    report: dict = {
        "schema": 1,
        "tool": "scripts/gate-paired.py",
        "started_at": started_at,
        "argv": sys.argv,
        "host": platform.node(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "model": args.model,
        "cli_model": cli_model,
        "lanes": lanes,
        "pair_lane": pair_lane,
        "streams": args.streams,
        "min_ok": min_ok,
        "binaries": {"opencode": str(opencode), "gateprobe": str(gateprobe)},
    }
    try:
        report["cli_version"] = cli_version(opencode)

        # Negative control: a CLI that ignores HTTP(S)_PROXY returns a valid
        # answer through the direct egress and cannot be lane-pinned.
        bogus_proxy = f"http://127.0.0.1:{closed_loopback_port()}"
        bogus = run_cli(opencode, cli_model, bogus_proxy, args.bogus_timeout, runtime)
        bogus_succeeded = bogus.get("rc") == 0
        report["proxy_control"] = {
            "proxy": bogus_proxy,
            "rc": bogus.get("rc"),
            "timeout": bool(bogus.get("timeout")),
            "elapsed_s": bogus.get("elapsed_s"),
            "stdout": bogus.get("stdout"),
            "stderr": bogus.get("stderr"),
            "proxy_honored": not bogus_succeeded,
        }
        if bogus_succeeded:
            report["verdict"] = {
                "pair_ok": False,
                "stream_ok": False,
                "passed": False,
                "reason": "CLI ignored HTTP(S)_PROXY: the bogus proxy still produced a successful run, so no lane pair can be proven.",
            }
            report["finished_at"] = datetime.now(timezone.utc).isoformat()
            write_report(report_path, report)
            print(json.dumps({"passed": False, "report": str(report_path),
                              "reason": report["verdict"]["reason"]}, ensure_ascii=False))
            return 1

        cli = run_cli(opencode, cli_model, pair_lane, args.cli_timeout, runtime)
        cli_ok = cli.get("rc") == 0 and bool((cli.get("stdout") or "").strip())
        pair_probe = probe(gateprobe, pair_lane, args.model, args.probe_timeout)
        pair_status = (pair_probe.get("data") or {}).get("status")
        trace = lane_trace(pair_lane)
        pair_ok = cli_ok and pair_status == 200
        report["pair"] = {"lane": pair_lane, "cli": cli, "trace": trace,
                          "probe": pair_probe, "ok": pair_ok}

        jobs = [(index, lanes[index % len(lanes)]) for index in range(args.streams)]
        started = time.time()
        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            results = list(pool.map(
                lambda job: dict(probe(gateprobe, job[1], args.model, args.probe_timeout),
                                 index=job[0]), jobs))
        wall_s = round(time.time() - started, 3)
        tally: dict[str, int] = {}
        for result in results:
            status = (result.get("data") or {}).get("status")
            key = str(status)
            tally[key] = tally.get(key, 0) + 1
        stream_ok = tally.get("200", 0) >= min_ok
        report["stream"] = {"wall_s": wall_s, "tally": tally, "ok": stream_ok,
                            "results": results}

        passed = pair_ok and stream_ok
        reasons = []
        if not pair_ok:
            reasons.append(f"pair failed: cli_ok={cli_ok}, probe_status={pair_status}")
        if not stream_ok:
            reasons.append(f"stream gate failed: {tally.get('200', 0)}/{args.streams} 200, need {min_ok}")
        report["verdict"] = {"pair_ok": pair_ok, "stream_ok": stream_ok,
                             "passed": passed, "reason": "; ".join(reasons) or "ok"}
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        write_report(report_path, report)
        print(json.dumps({
            "passed": passed,
            "report": str(report_path),
            "cli_version": report["cli_version"].get("version"),
            "pair": {"lane": pair_lane, "cli_rc": cli.get("rc"),
                     "probe_status": pair_status, "exit_ip": trace.get("ip")},
            "stream": {"tally": tally, "min_ok": min_ok, "wall_s": wall_s},
        }, ensure_ascii=False))
        return 0 if passed else 1
    finally:
        if not args.keep_runtime:
            shutil.rmtree(runtime, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
