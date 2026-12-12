#!/usr/bin/env python3
"""Red-proof source mutations for the port contract judges.

Each case file under ``port/judge/cases`` names a baseline check and one or more
mutations. A mutation patches product source, rebuilds, runs the same judge and
must make it FAIL. The patch is restored in ``finally`` and verified by hash;
the target is rebuilt once more so it matches the restored source.

This is how a judge proves it asserts the contract instead of merely accepting
whatever the daemon does. Reports land in ``port/reports/MUT-<id>.json``.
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
DEFAULT_TARGET = "D:/OMP_TMP/rr-target-main"
TAIL_BYTES = 12000

CASES = {
    "gateway/chat-relay": REPO / "port/judge/cases/gateway/chat-relay.toml",
    "config/config-compat": REPO / "port/judge/cases/config/config-compat.toml",
    "pool/pool-v2": REPO / "port/judge/cases/pool/pool-v2.toml",
}


def log(msg: str) -> None:
    print(f"mutations: {msg}", flush=True)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_cargo(explicit: str) -> str:
    if explicit:
        return explicit
    found = shutil.which("cargo")
    if found:
        return found
    if DEFAULT_CARGO.is_file():
        return str(DEFAULT_CARGO)
    raise SystemExit("mutations: cargo not found")


def expand(argv: list[str], cargo: str, target_dir: str) -> list[str]:
    debug = str(Path(target_dir) / "debug")
    return [
        str(token)
        .replace("{cargo}", cargo)
        .replace("{python}", sys.executable)
        .replace("{target_dir}", target_dir)
        .replace("{debug}", debug)
        .replace("{repo}", str(REPO))
        for token in argv
    ]


def run(argv: list[str], cwd: Path, env: dict[str, str], timeout: int) -> dict:
    started = time.time()
    try:
        proc = subprocess.run(
            argv, cwd=str(cwd), env=env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=timeout, text=True,
            encoding="utf-8", errors="replace",
        )
        code = proc.returncode
        output = proc.stdout or ""
    except subprocess.TimeoutExpired as exc:
        code = 124
        output = exc.stdout if isinstance(exc.stdout, str) else ""
    return {
        "argv": argv,
        "cwd": str(cwd),
        "exit_code": code,
        "duration_s": round(time.time() - started, 3),
        "output": output,
        "output_tail": output[-TAIL_BYTES:],
    }


def run_build(argv: list[str], env: dict[str, str], timeout: int) -> dict:
    result = run(argv, REPO, env, timeout)
    for _ in range(2):
        if result["exit_code"] == 0:
            break
        if "Access is denied" not in result["output"] and "os error 5" not in result["output"]:
            break
        time.sleep(5)
        result = run(argv, REPO, env, timeout)
    return result


def apply_patch(patch: dict, backups: list[tuple[Path, bytes, str, bytes]]) -> None:
    path = REPO / patch["path"]
    original = path.read_bytes()
    before = hashlib.sha256(original).hexdigest()
    old = patch["old"].encode("utf-8")
    new = patch["new"].encode("utf-8")
    matches = original.count(old)
    if matches == 0:
        # Source files may be CRLF while the case file is authored with LF.
        old = old.replace(b"\n", b"\r\n")
        new = new.replace(b"\n", b"\r\n")
        matches = original.count(old)
    if matches != 1:
        raise RuntimeError(
            f"mutation anchor in {path} matches {matches} times, want 1"
        )
    patched = original.replace(old, new, 1)
    path.write_bytes(patched)
    backups.append((path, original, before, patched))


def restore(backups: list[tuple[Path, bytes, str, bytes]]) -> None:
    for path, original, before, patched in reversed(backups):
        current = path.read_bytes()
        if current == original:
            continue
        if current == patched:
            path.write_bytes(original)
        else:
            # A concurrent agent edited the file: reverse only our hunk so
            # their change survives; never overwrite the whole file.
            old = patched
            new = original
            if current.count(old) != 1:
                raise RuntimeError(
                    f"mutation restore refused for {path}: concurrent edit and "
                    f"our hunk no longer matches"
                )
            path.write_bytes(current.replace(old, new, 1))
        after = sha256(path)
        if after != before:
            raise RuntimeError(f"mutation restore failed for {path}: {before} != {after}")


def run_case(key: str, case_path: Path, cargo: str, target_dir: str,
             timeout: int, skip_build: bool, skip_baseline: bool,
             report_dir: Path) -> dict:
    with case_path.open("rb") as fh:
        case = tomllib.load(fh)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = target_dir
    env.setdefault("RUSTUP_TOOLCHAIN", "stable-x86_64-pc-windows-gnu")

    baseline = None
    if not skip_baseline:
        build = case.get("build")
        if build and not skip_build:
            log(f"{key}: baseline build")
            built = run_build(expand(build["argv"], cargo, target_dir), env, timeout)
            if built["exit_code"] != 0:
                return {
                    "case": key,
                    "file": str(case_path.relative_to(REPO)).replace("\\", "/"),
                    "result": "BUILD-FAILED",
                    "baseline_build": built,
                    "mutations": [],
                }
        log(f"{key}: baseline {case['check']['argv']}")
        baseline = run(expand(case["check"]["argv"], cargo, target_dir), REPO, env, timeout)
        baseline_log = report_dir / f"MUT-{Path(key).name.upper()}-baseline.log"
        baseline_log.parent.mkdir(parents=True, exist_ok=True)
        baseline_log.write_text(baseline["output"], encoding="utf-8", errors="replace")
        baseline["log"] = str(baseline_log)
        log(f"{key}: baseline exit {baseline['exit_code']} -> {baseline_log}")
        if baseline["exit_code"] != 0:
            return {
                "case": key,
                "file": str(case_path.relative_to(REPO)).replace("\\", "/"),
                "result": "BASELINE-FAILED",
                "baseline": baseline,
                "mutations": [],
            }

    mutations = []
    for mutation in case.get("mutations", []):
        name = mutation.get("name", "mutation")
        backups: list[tuple[Path, bytes, str, bytes]] = []
        entry: dict = {"name": name, "patches": []}
        try:
            for patch in mutation.get("patch", []):
                apply_patch(patch, backups)
                entry["patches"].append(patch["path"])
            build = mutation.get("build")
            if build and not skip_build:
                log(f"{key}/{name}: build")
                built = run_build(expand(build["argv"], cargo, target_dir), env, timeout)
                entry["build"] = built
                if built["exit_code"] != 0:
                    entry.update(caught=False, exit_code=built["exit_code"],
                                 reason="mutant did not build")
                    mutations.append(entry)
                    continue
            check = mutation.get("check") or case["check"]
            log(f"{key}/{name}: check (must go red)")
            checked = run(expand(check["argv"], cargo, target_dir), REPO, env, timeout)
            entry["exit_code"] = checked["exit_code"]
            entry["duration_s"] = checked["duration_s"]
            entry["output_tail"] = checked["output_tail"]
            check_log = report_dir / (
                f"MUT-{Path(key).name.upper()}-{name.replace(' ', '-')}.log")
            check_log.parent.mkdir(parents=True, exist_ok=True)
            check_log.write_text(checked["output"], encoding="utf-8", errors="replace")
            entry["log"] = str(check_log)
            entry["caught"] = checked["exit_code"] != 0
            log(f"{key}/{name}: exit {checked['exit_code']} caught={entry['caught']}")
        finally:
            restore(backups)
        mutations.append(entry)

    if not skip_build:
        build = case.get("build")
        if build:
            log(f"{key}: rebuild restored source")
            run_build(expand(build["argv"], cargo, target_dir), env, timeout)

    ok = all(m.get("caught") for m in mutations)
    return {
        "case": key,
        "file": str(case_path.relative_to(REPO)).replace("\\", "/"),
        "result": "PASS" if ok else "FAIL",
        "baseline": baseline,
        "mutations": mutations,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--case", action="append", default=[],
                        choices=sorted(CASES), help="case key (repeatable)")
    parser.add_argument("--cargo", default=os.environ.get("CARGO", ""))
    parser.add_argument("--target-dir", default=os.environ.get("RR_TARGET_DIR", DEFAULT_TARGET))
    parser.add_argument("--timeout", type=int, default=2400)
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--skip-baseline", action="store_true")
    parser.add_argument("--report-dir", default=str(REPO / "port" / "reports"))
    args = parser.parse_args()

    cargo = resolve_cargo(args.cargo)
    target_dir = str(Path(args.target_dir).resolve())
    selected = args.case or list(CASES)
    reports = []
    failed = False
    for key in selected:
        report = run_case(key, CASES[key], cargo, target_dir, args.timeout,
                          args.skip_build, args.skip_baseline, Path(args.report_dir))
        report["timestamp"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        reports.append(report)
        if report["result"] != "PASS":
            failed = True
        out = Path(args.report_dir) / f"MUT-{Path(key).name.upper()}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                       encoding="utf-8")
        log(f"{key}: {report['result']} -> {out}")
    summary = {
        "judge": "PORT-MUTATIONS",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cases": reports,
        "result": "PASS" if not failed else "FAIL",
    }
    out = Path(args.report_dir) / "MUTATIONS.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
                   encoding="utf-8")
    log(f"report {out}")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
