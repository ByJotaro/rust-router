#!/usr/bin/env python3
"""Differential config judge: Go ai-router YAML vs the Rust loaders.

The Go oracle is the binary pinned in ``port/UPSTREAM.lock``. The judge never
touches a live port: it runs ``go --config <file> config --json`` and the Rust
``--dump-config`` commands, then compares the effective fields that the
gateway actually consumes. Synthetic configs add negative controls for unknown
keys, malformed YAML and undecryptable ``enc:v1`` values.

Exit 0 only when every check passes. A report is written under port/reports/.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parent.parent
LOCK = REPO / "port" / "UPSTREAM.lock"
FIXTURE = (
    "enc:v1:3122e6aa24aca7c42f185e72fbf7b4d3:"
    "ec50be1f1259c53147c02dbc:fe2243313e2a2e95bcf2374fbf5c0b8c"
)

results: list[dict] = []


def log(msg: str) -> None:
    print(f"config-judge: {msg}", flush=True)


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append({"name": name, "ok": bool(ok), "detail": detail})
    print(("PASS " if ok else "FAIL ") + name + ((" :: " + detail) if detail and not ok else ""))


def run(cmd: list[str], env: dict[str, str] | None = None, timeout: int = 180):
    e = os.environ.copy()
    if env:
        e.update(env)
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=e,
        timeout=timeout,
    )
    return proc.returncode, proc.stdout, proc.stderr


def load_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def lock_value(key: str) -> str:
    for line in LOCK.read_text(encoding="utf-8").splitlines():
        if line.startswith(key + "="):
            return line.split("=", 1)[1].strip()
    raise SystemExit(f"config-judge: {key} missing from {LOCK}")


def find_oracle(explicit: str | None) -> Path:
    expected = lock_value("md5_ai_router")
    candidates: list[Path] = []
    if explicit:
        candidates.append(Path(explicit))
    locked = Path(lock_value("binary_ai_router"))
    candidates.append(locked)
    candidates.extend(sorted(locked.parent.glob("ai-router*.exe*")))
    for path in candidates:
        if path.is_file() and md5(path) == expected:
            return path
    raise SystemExit(
        f"config-judge: no ai-router oracle with md5 {expected}; "
        "pass --go-router or restore the locked binary"
    )


def go_providers(go: Path, path: Path):
    rc, out, err = run([str(go), "--config", str(path), "config", "--json"])
    if rc != 0:
        return None, err
    try:
        return json.loads(out).get("providers", {}), ""
    except json.JSONDecodeError as exc:
        return None, f"invalid json: {exc}: {out[:200]}"


def rust_ar_dump(arouter: Path, path: Path, env: dict[str, str] | None = None):
    rc, out, err = run([str(arouter), "--config", str(path), "--dump-config"], env=env)
    if rc != 0:
        return None, err
    try:
        return json.loads(out), err
    except json.JSONDecodeError as exc:
        return None, f"invalid json: {exc}: {out[:200]}"


def rust_wr_dump(wrouter: Path, path: Path):
    rc, out, err = run([str(wrouter), "--config", str(path), "--dump-config"])
    if rc != 0:
        return None, err
    try:
        return json.loads(out), err
    except json.JSONDecodeError as exc:
        return None, f"invalid json: {exc}: {out[:200]}"


def expected_transport(raw_provider: dict) -> tuple[str, str]:
    mode = ((raw_provider.get("transport") or {}).get("mode") or "direct")
    gate = mode.strip().lower() in {"gate", "pool", "warp", "iprotate", "cli", "self_rotating"}
    return mode, ("gate" if gate else "direct")


def compare_ar(path: Path, rust: dict | None, label: str, go: Path, check_keys: bool) -> None:
    raw = load_yaml(path)
    gp, gerr = go_providers(go, path)
    check(f"{label}: Go config parses", gp is not None, gerr[:300])
    if gp is None or rust is None:
        return
    rust_by = {p["name"]: p for p in rust["providers"]}
    check(
        f"{label}: provider names identical",
        set(gp) == set(rust_by),
        f"go-only={sorted(set(gp) - set(rust_by))} rust-only={sorted(set(rust_by) - set(gp))}",
    )
    for name, g in gp.items():
        r = rust_by.get(name)
        if not r:
            continue
        check(f"{label}: {name} base_url", g.get("base_url", "") == r.get("base_url", ""))
        gm = list(g.get("models") or [])
        rm = list(r.get("models") or [])
        disabled = list((raw.get("providers", {}).get(name, {}) or {}).get("disabled_models") or [])
        expected_models = [m for m in gm if m not in disabled] if gm else ["*"]
        check(f"{label}: {name} models", rm == expected_models, f"rust={rm[:5]} go={gm[:5]}")
        check(
            f"{label}: {name} disabled_models",
            list(r.get("disabled_models") or []) == disabled,
            f"rust={r.get('disabled_models')} raw={disabled}",
        )
        if check_keys:
            check(
                f"{label}: {name} key count",
                len(g.get("api_keys") or []) == r.get("keys"),
                f"rust={r.get('keys')} go={len(g.get('api_keys') or [])}",
            )
        mode, want = expected_transport(raw.get("providers", {}).get(name, {}) or {})
        check(f"{label}: {name} transport {mode}->{want}", r.get("transport") == want, f"got {r.get('transport')}")
    gate_apis = []
    for name, p in (raw.get("providers") or {}).items():
        mode = ((p or {}).get("transport") or {}).get("mode") or ""
        api = ((p or {}).get("transport") or {}).get("api_url") or ""
        if mode.strip().lower() in {"gate", "pool", "warp", "iprotate", "cli", "self_rotating"} and api:
            gate_apis.append(api)
    if gate_apis:
        check(
            f"{label}: pool_url = first gate api_url",
            rust.get("pool_url") == gate_apis[0],
            f"{rust.get('pool_url')!r} != {gate_apis[0]!r}",
        )
    check(
        f"{label}: admin token presence",
        bool(rust.get("admin_configured")) == bool(raw.get("admin_token")),
        f"rust={rust.get('admin_configured')} raw={bool(raw.get('admin_token'))}",
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--go-router", default="")
    parser.add_argument("--arouter", required=True)
    parser.add_argument("--wrouter", required=True)
    parser.add_argument(
        "--live-ar",
        default=str(Path(os.environ.get("LOCALAPPDATA", "")) / "ai-router" / "config.yaml"),
    )
    parser.add_argument(
        "--live-wr",
        default=str(Path(os.environ.get("LOCALAPPDATA", "")) / "warp-router" / "config.yaml"),
    )
    parser.add_argument("--report-dir", default=str(REPO / "port" / "reports"))
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    go = find_oracle(args.go_router or None)
    arouter = Path(args.arouter).resolve()
    wrouter = Path(args.wrouter).resolve()
    live_ar = Path(args.live_ar)
    live_wr = Path(args.live_wr)
    for path in (arouter, wrouter):
        if not path.is_file():
            raise SystemExit(f"config-judge: missing binary {path}")
    log(f"oracle {go} md5={md5(go)}")
    log(f"rust   {arouter} / {wrouter}")

    root = Path(os.environ.get("RR_JUDGE_ROOT", "D:/OMP_TMP"))
    root.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="config-judge-", dir=str(root)))
    log(f"scratch {scratch}")

    synthetic = scratch / "synth_ar.yaml"
    synthetic.write_text(
        f"""
server: {{host: 127.0.0.1, port: 19031, log_level: info}}
admin_token: test-admin-token
providers:
  mock:
    type: openai
    base_url: http://127.0.0.1:19100/v1
    models: [mock-model, hidden-model]
    disabled_models: [hidden-model]
    api_keys: [sk-mock]
    mystery_key: 1
  secure:
    type: openai
    base_url: http://127.0.0.1:19200/v1
    models: [secure-model]
    api_keys: [{FIXTURE}]
  opencode:
    type: openai
    base_url: https://opencode.ai/inference/v1
    models: [deepseek-v4.1-flash-free]
    transport:
      mode: cli
      api_url: http://127.0.0.1:18787
      token: pool-token
unknown_top: 1
egress: {{enabled: true, base_url: http://127.0.0.1:1, token: t}}
keys: []
""",
        encoding="utf-8",
    )
    rust, errtxt = rust_ar_dump(arouter, synthetic, {"STORAGE_ENCRYPTION_KEY": "test-key"})
    check("synthetic ai-router: Rust dump", rust is not None, errtxt[-500:])
    if rust:
        compare_ar(synthetic, rust, "synthetic ai-router", go, check_keys=True)
        warnings = "\n".join(rust.get("warnings") or [])
        check("synthetic ai-router: unknown top key warned", "unknown_top" in warnings)
        check("synthetic ai-router: unknown provider key warned", "providers.mock.mystery_key" in warnings)
        check("synthetic ai-router: go-only egress warned", "egress" in warnings)
        secure = next(p for p in rust["providers"] if p["name"] == "secure")
        check("synthetic ai-router: encrypted fixture decrypts", secure["keys"] == 1, str(secure))

    rust_no, _ = rust_ar_dump(arouter, synthetic, {"STORAGE_ENCRYPTION_KEY": ""})
    if rust_no:
        secure = next(p for p in rust_no["providers"] if p["name"] == "secure")
        check("synthetic ai-router: encrypted key without env dropped", secure["keys"] == 0)
        check(
            "synthetic ai-router: drop is warned",
            any("secure" in x and "api key dropped" in x for x in rust_no.get("warnings", [])),
            str(rust_no.get("warnings", [])[:8]),
        )

    bad = scratch / "bad_ar.yaml"
    bad.write_text("server:\n  host: [\nproviders: {\n", encoding="utf-8")
    rc, out, err = run([str(go), "--config", str(bad), "config", "--json"], timeout=120)
    check("malformed ai-router: Go fails", rc != 0, f"rc={rc}")
    rc, out, err = run([str(arouter), "--config", str(bad), "--dump-config"], timeout=120)
    check("malformed ai-router: Rust fails", rc != 0, f"rc={rc} out={out[:100]}")
    check(
        "malformed ai-router: Rust error names config/yaml",
        ("config" in err.lower() or "yaml" in err.lower()),
        err[-400:],
    )

    if live_ar.is_file():
        rust_live, err = rust_ar_dump(arouter, live_ar)
        check("live ai-router: Rust dump", rust_live is not None, err[-500:])
        if rust_live:
            compare_ar(live_ar, rust_live, "live ai-router", go, check_keys=False)
            raw = load_yaml(live_ar)
            encrypted = any(
                str(key).startswith("enc:v1:")
                for p in (raw.get("providers") or {}).values()
                for key in ((p or {}).get("api_keys") or [])
            )
            if encrypted and any(p.get("keys", 0) == 0 for p in rust_live["providers"]):
                check(
                    "live ai-router: undecryptable keys are warned, not silent",
                    any("api key dropped" in x for x in (rust_live.get("warnings") or [])),
                    str((rust_live.get("warnings") or [])[:8]),
                )

    sw = scratch / "synth_wr"
    sw.mkdir(exist_ok=True)
    (sw / "lanes.txt").write_text(
        "\n# comment\nm2|socks5://127.0.0.1:1081|http://127.0.0.1:8119\n"
        "m3|socks5://127.0.0.1:1082|http://127.0.0.1:8120\n",
        encoding="utf-8",
    )
    swc = sw / "config.yaml"
    swc.write_text(
        """
api: {host: 127.0.0.1, port: 18797, auth_token: test-token}
pool:
  enabled: true
  mode: static
  size: 3
  base_socks: 28900
  base_http: 28950
  static:
    - "m1|socks5://127.0.0.1:1080|http://127.0.0.1:8118"
  static_file: lanes.txt
  weird_key: 1
unknown_top: 2
""",
        encoding="utf-8",
    )
    wr, err = rust_wr_dump(wrouter, swc)
    check("synthetic warp-router: Rust dump", wr is not None, err[-300:])
    if wr:
        raw = load_yaml(swc)
        check(
            "synthetic warp-router: api",
            (wr["api"]["host"], wr["api"]["port"]) == (raw["api"]["host"], raw["api"]["port"]),
            str(wr["api"]),
        )
        check("synthetic warp-router: auth token presence", wr["api"]["auth_token_set"] is True)
        for key in ("enabled", "mode", "size", "base_socks", "base_http", "rotation"):
            check(
                f"synthetic warp-router: pool {key}",
                wr["pool"][key] == raw["pool"].get(key, wr["pool"][key]),
                f"{wr['pool'][key]!r} != {raw['pool'].get(key)!r}",
            )
        check("synthetic warp-router: static entries inline+file", wr["pool"]["static_count"] == 3, str(wr["pool"]["static_count"]))
        warnings = "\n".join(wr.get("warnings") or [])
        check("synthetic warp-router: unknown keys warned", "unknown_top" in warnings and "pool.weird_key" in warnings, warnings)

    bw = scratch / "bad_wr.yaml"
    bw.write_text("api: [\npool: {\n", encoding="utf-8")
    rc, out, err = run([str(wrouter), "--config", str(bw), "--dump-config"], timeout=120)
    check("malformed warp-router: Rust fails", rc != 0, f"rc={rc}")
    check(
        "malformed warp-router: error names config/yaml",
        ("config" in err.lower() or "yaml" in err.lower()),
        err[-300:],
    )

    if live_wr.is_file():
        wr, err = rust_wr_dump(wrouter, live_wr)
        check("live warp-router: Rust dump", wr is not None, err[-400:])
        if wr:
            raw = load_yaml(live_wr)
            check("live warp-router: api port", wr["api"]["port"] == raw["api"]["port"])
            for key in ("enabled", "mode", "size", "base_socks", "base_http", "rotation"):
                if key in raw.get("pool", {}):
                    check(
                        f"live warp-router: pool {key}",
                        wr["pool"][key] == raw["pool"][key],
                        f"{wr['pool'][key]!r} != {raw['pool'][key]!r}",
                    )
            check(
                "live warp-router: unimplemented keys warned",
                any("not implemented" in x for x in (wr.get("warnings") or [])),
                str((wr.get("warnings") or [])[:5]),
            )

    failed = [r for r in results if not r["ok"]]
    report = {
        "judge": "CONFIG-COMPAT",
        "oracle": str(go),
        "oracle_md5": md5(go),
        "arouter": str(arouter),
        "wrouter": str(wrouter),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "checks": len(results),
        "passed": len(results) - len(failed),
        "failed": failed,
        "result": "PASS" if not failed else "FAIL",
    }
    report_dir = Path(args.report_dir)
    report_dir.mkdir(parents=True, exist_ok=True)
    out = report_dir / "CONFIG-COMPAT.json"
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    log(f"report {out}")
    log(f"result {report['result']} ({report['passed']}/{report['checks']})")
    if not args.keep:
        shutil.rmtree(scratch, ignore_errors=True)
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
