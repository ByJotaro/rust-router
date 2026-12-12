#!/usr/bin/env python3
"""Differential P0 judge for the Go -> Rust port.

Reads the executable probes under ``port/judge/cases`` and runs BOTH sides:
the Go oracle tests pinned by ``port/UPSTREAM.lock`` and the Rust tests that
carry the same contract. ``--mutations`` additionally patches the Rust code
back to the pre-fix behaviour, runs the targeted judge, and requires it to go
red. The source is restored in ``finally`` and verified by hash.

No live port or live config is touched. Reports land under ``port/reports``.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import tomllib
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DEFAULT_CARGO = Path("D:/Rust/cargo/bin/cargo.exe")
DEFAULT_GO = Path("C:/Program Files/Go/bin/go.exe")
DEFAULT_TARGET = REPO / "target"
TAIL_BYTES = 20000


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def resolve_bin(value: str, fallback: Path) -> str:
    if value:
        return value
    found = shutil.which(Path(fallback).name)
    if found:
        return found
    if fallback.is_file():
        return str(fallback)
    raise SystemExit(f"judge: cannot find {fallback}")


def expand(argv: list[str], cargo: str, target_dir: str) -> list[str]:
    return [
        str(token).replace("{cargo}", cargo).replace("{target_dir}", target_dir)
        for token in argv
    ]


def run(argv: list[str], cwd: Path, env: dict[str, str], timeout: int) -> dict:
    started = time.time()
    try:
        proc = subprocess.run(
            argv,
            cwd=str(cwd),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=timeout,
            text=True,
            errors="replace",
        )
        code = proc.returncode
        output = proc.stdout or ""
        timed_out = False
    except subprocess.TimeoutExpired as exc:
        code = 124
        output = (exc.stdout or "") if isinstance(exc.stdout, str) else ""
        timed_out = True
    return {
        "argv": argv,
        "cwd": str(cwd),
        "exit_code": code,
        "timed_out": timed_out,
        "duration_s": round(time.time() - started, 3),
        "output_tail": output[-TAIL_BYTES:],
    }


def base_env(cargo: str, target_dir: str) -> dict[str, str]:
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = target_dir
    env.setdefault("RUSTUP_TOOLCHAIN", "stable-x86_64-pc-windows-gnu")
    # The Go oracle tests are deterministic unit tests; keep their caches
    # local to the toolchain, never in a project directory of ours.
    env.setdefault("GOTOOLCHAIN", "local")
    return env


def run_case(case_path: Path, cargo: str, go: str, target_dir: str,
             timeout: int, with_mutations: bool) -> dict:
    with case_path.open("rb") as fh:
        probe = tomllib.load(fh)
    judge = probe["id"]
    env = base_env(cargo, target_dir)
    checks = []
    ok = True
    for check in probe.get("checks", []):
        argv = expand(check["argv"], cargo, target_dir)
        if argv and argv[0] == "go":
            argv[0] = go
        cwd = Path(check.get("cwd", "."))
        if not cwd.is_absolute():
            cwd = REPO / cwd
        result = run(argv, cwd, env, timeout)
        result["side"] = check.get("side", "")
        checks.append(result)
        if result["exit_code"] != 0:
            ok = False
        print(f"  {check.get('side', 'check')}: exit {result['exit_code']} "
              f"({result['duration_s']}s)")

    mutations = []
    if with_mutations:
        for mutation in probe.get("mutations", []):
            patches = mutation.get("patch", [])
            backups: list[tuple[Path, bytes, str]] = []
            try:
                for patch in patches:
                    path = REPO / patch["path"]
                    original = path.read_bytes()
                    before_hash = hashlib.sha256(original).hexdigest()
                    old = patch["old"].encode()
                    new = patch["new"].encode()
                    if original.count(old) != 1:
                        raise RuntimeError(
                            f"mutation anchor in {path} matches "
                            f"{original.count(old)} times, want 1"
                        )
                    path.write_bytes(original.replace(old, new, 1))
                    backups.append((path, original, before_hash))
                argv = expand(mutation["argv"], cargo, target_dir)
                if argv and argv[0] == "go":
                    argv[0] = go
                cwd = Path(mutation.get("cwd", "."))
                if not cwd.is_absolute():
                    cwd = REPO / cwd
                mut_env = env.copy()
                mut_env.update({str(k): str(v) for k, v in mutation.get("env", {}).items()})
                result = run(argv, cwd, mut_env, timeout)
                expect_failure = bool(mutation.get("expect_failure", True))
                caught = (result["exit_code"] != 0) == expect_failure
                mutations.append({
                    "name": mutation.get("name", "mutation"),
                    "expect_failure": expect_failure,
                    "caught": caught,
                    "exit_code": result["exit_code"],
                    "duration_s": result["duration_s"],
                    "output_tail": result["output_tail"],
                })
                if not caught:
                    ok = False
                print(f"  mutation {mutation.get('name', '')}: "
                      f"exit {result['exit_code']} caught={caught}")
            finally:
                for path, original, before_hash in reversed(backups):
                    path.write_bytes(original)
                    after_hash = sha256(path)
                    if after_hash != before_hash:
                        raise RuntimeError(
                            f"mutation restore failed for {path}: "
                            f"{before_hash} != {after_hash}"
                        )

    return {
        "judge": judge,
        "probe": str(case_path.relative_to(REPO)).replace("\\", "/"),
        "started": now_iso(),
        "result": "pass" if ok else "fail",
        "checks": checks,
        "mutations": mutations,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--case", choices=["gate", "pool", "all"], default="all")
    parser.add_argument("--cargo", default=os.environ.get("CARGO", ""))
    parser.add_argument("--go", default=os.environ.get("GO", ""))
    parser.add_argument("--target-dir", default=os.environ.get("RR_TARGET_DIR", str(DEFAULT_TARGET)))
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--mutations", action="store_true",
                        help="run the red-proof patches (source restored afterwards)")
    args = parser.parse_args()

    cargo = resolve_bin(args.cargo, DEFAULT_CARGO)
    go = resolve_bin(args.go, DEFAULT_GO)
    target_dir = str(Path(args.target_dir).resolve())
    target_dir_path = Path(target_dir)
    target_dir_path.mkdir(parents=True, exist_ok=True)

    cases = {
        "gate": REPO / "port/judge/cases/gate/429-redraw.toml",
        "pool": REPO / "port/judge/cases/pool/lease-redraw.toml",
    }
    selected = list(cases) if args.case == "all" else [args.case]
    reports_dir = REPO / "port/reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    failed = False
    for name in selected:
        print(f"judge {name}: {cases[name]}")
        report = run_case(cases[name], cargo, go, target_dir,
                          args.timeout, args.mutations)
        report["finished"] = now_iso()
        report["upstream"] = (REPO / "port/UPSTREAM.lock").read_text(encoding="utf-8")
        out = reports_dir / f"{report['judge']}.json"
        out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                       encoding="utf-8")
        print(f"judge {name}: {report['result']} -> {out}")
        if report["result"] != "pass":
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
