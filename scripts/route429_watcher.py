"""Watcher for the live Rust router stack and active OMP sessions.

Every tick it:
  * ensures arouter.exe / wrouter.exe are alive;
  * reads arouter.db (last 60 requests) and watches for 429 / no-serving bursts;
  * wakes the pinned OMP session through the MLink hook when a 429 wave appears;
  * reports active OMP sessions and whether their recent tail contains errors.

Runs hidden under pythonw (no console window), single instance via pidfile.
"""
import datetime
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import psutil
import ctypes
import ctypes.wintypes as _wt

class _IO_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", ctypes.c_ulonglong),
        ("WriteOperationCount", ctypes.c_ulonglong),
        ("OtherOperationCount", ctypes.c_ulonglong),
        ("ReadTransferCount", ctypes.c_ulonglong),
        ("WriteTransferCount", ctypes.c_ulonglong),
        ("OtherTransferCount", ctypes.c_ulonglong),
    ]

class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong),
        ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", _wt.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", _wt.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", _wt.DWORD),
        ("SchedulingClass", _wt.DWORD),
    ]

class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", _IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]

def _kernel32():
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateJobObjectW.restype = _wt.HANDLE
    k.CreateJobObjectW.argtypes = [_wt.LPVOID, _wt.LPCWSTR]
    k.SetInformationJobObject.restype = _wt.BOOL
    k.SetInformationJobObject.argtypes = [_wt.HANDLE, ctypes.c_int, _wt.LPVOID, _wt.DWORD]
    k.AssignProcessToJobObject.restype = _wt.BOOL
    k.AssignProcessToJobObject.argtypes = [_wt.HANDLE, _wt.HANDLE]
    k.OpenProcess.restype = _wt.HANDLE
    k.OpenProcess.argtypes = [_wt.DWORD, _wt.BOOL, _wt.DWORD]
    k.CloseHandle.restype = _wt.BOOL
    k.CloseHandle.argtypes = [_wt.HANDLE]
    return k

def apply_job_memory_limit(pid: int, memory_mb: int, allow_breakaway: bool = False) -> int:
    """Cap committed memory for pid (and children) with a Windows Job Object.

    The job stays alive through the process reference after the handles are
    closed. Returns 0 on success, otherwise the Win32 error code.
    """
    k = _kernel32()
    job = k.CreateJobObjectW(None, None)
    if not job:
        return ctypes.get_last_error()
    try:
        info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        flags = 0x100 | 0x200  # PROCESS_MEMORY | JOB_MEMORY
        if allow_breakaway:
            # The watcher must be able to spawn the router outside its own
            # 256MB job; the children still get their own 1536MB cap.
            flags |= 0x800  # JOB_OBJECT_LIMIT_BREAKAWAY_OK
        info.BasicLimitInformation.LimitFlags = flags
        info.ProcessMemoryLimit = int(memory_mb) * 1024 * 1024
        info.JobMemoryLimit = int(memory_mb) * 1024 * 1024
        if not k.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
            return ctypes.get_last_error()
        h = k.OpenProcess(0x0001 | 0x0100 | 0x0400, False, int(pid))
        if not h:
            return ctypes.get_last_error()
        try:
            ok = k.AssignProcessToJobObject(job, h)
            return 0 if ok else ctypes.get_last_error()
        finally:
            k.CloseHandle(h)
    finally:
        k.CloseHandle(job)

ROUTER_MEMORY_MB = int(os.environ.get("RR_ROUTER_MEMORY_MB", "1536"))
WATCHER_MEMORY_MB = int(os.environ.get("RR_WATCHER_MEMORY_MB", "256"))

ROOT = Path(r"D:\С_PROJECTS\rust-router")
DIST = ROOT / "dist"
SCRIPTS = ROOT / "scripts"
STATE = Path(r"D:\rust-router\ai-router\state")
LOGS = Path(r"D:\rust-router\logs")
AR_CFG = Path(r"C:\Users\jotaro\AppData\Local\ai-router\config.yaml")
W_CFG = Path(r"D:\rust-router\warp-router\config.yaml")
W_DATA = Path(r"D:\rust-router\warp-router\state")
AR_DATA = STATE
DB = STATE / "arouter.db"
GATE_OK = STATE / "gate_ok.json"
BYPASS = STATE / "bypass_override.json"
PIDFILE = LOGS / "route429-watcher.pid"
STATEFILE = LOGS / "route429-watcher-state.json"
LOG = LOGS / "route429-watcher.log"
POOL_API = "http://127.0.0.1:8787"
BUN = r"C:\Users\jotaro\.bun\bin\bun.exe"
PROBE = SCRIPTS / "route64_probe.mjs"
SESSIONS = Path(r"C:\Users\jotaro\.omp\agent\sessions")
CREATE_NO_WINDOW = 0x08000000
CREATE_BREAKAWAY_FROM_JOB = 0x01000000
WATCHER_MUTEX_NAME = "Local\\RustRouterWatcher429"
_watcher_mutex = None

AR_ARGS = [
    "--config", str(AR_CFG),
    "--listen", "127.0.0.1:9001",
    "--ui-listen", "127.0.0.1:9002",
    "--data-root", str(AR_DATA),
    "--pool-url", POOL_API,
    "--pool-api", "v2",
    "--no-mock",
    "--allow-live-ports",
    "--stack-script", str(SCRIPTS / "start-rust-stack.ps1"),
    # A watcher repair must restore the operator-facing panel, not a headless
    # daemon: --gui is part of the live process contract.
    "--gui",
]
WR_ARGS = [
    "--config", str(W_CFG),
    "--data-root", str(W_DATA),
    "--allow-live-ports",
    "--gui",
]

# QA hooks (screenshot/offscreen/exit-after) live in the OMP shell environment.
# A repair spawned from the watcher inherits them, which would make the freshly
# restarted panel save one frame and exit. Scrub them for live children.
PANEL_TEST_ENV = (
    "RR_PANEL_SHOT",
    "RR_PANEL_SHOT_FRAME",
    "RR_PANEL_EXIT_AFTER_MS",
    "RR_PANEL_OFFSCREEN",
    "RR_PANEL_NO_TRAY",
)

last_repair = 0.0
last_state = ""
last_summary = 0.0
last_probe = 0.0
last_probe_result = None
pool_fail_ticks = 0
lane_down_ticks = 0
last_wrestart = 0.0
last_session_scan = 0.0
last_sessions = (0, [], [])
HOOK_QUEUE = Path(r"C:\Users\jotaro\AppData\Local\mlink\hook_queue.json")
last_nudged: dict[str, float] = {}

# Autonomous wake: a sustained 429 wave must wake this OMP session (through
# the tg-bridge extension polling MLink's local :18781 hook) so the agent can
# inspect logs and repair the pool. Pin the full session id; the watcher runs
# outside OMP and may be started by the Run key after a reboot.
MLINK_CFG = Path(r"C:\Users\jotaro\AppData\Local\mlink\config.yaml")
MLINK_START = Path(r"D:\omp_watch\start_mlink.ps1")
MLINK_URL = "http://127.0.0.1:18781"
OMP_WAKE_SESSION = os.environ.get(
    "OMP_WAKE_SESSION",
    "2026-12-07T19-57-25-914Z_01a25215-201a-7654-bab9-4cc5a3d19c02",
)
WAKE_STATE = LOGS / "route429-wake-state.json"
WAKE_MIN_CONSECUTIVE = int(os.environ.get("RR_WAKE_MIN_CONSECUTIVE", "5"))
WAKE_WINDOW_429 = int(os.environ.get("RR_WAKE_WINDOW_429", "10"))
WAKE_COOLDOWN_S = int(os.environ.get("RR_WAKE_COOLDOWN_S", "900"))
last_wake = 0.0
last_wake_attempt = 0.0
last_mlink_check = 0.0


def log(msg: str) -> None:
    try:
        LOG.parent.mkdir(parents=True, exist_ok=True)
        if LOG.exists() and LOG.stat().st_size > 5 * 1024 * 1024:
            bak = LOG.with_suffix(".log.1")
            try:
                if bak.exists():
                    bak.unlink()
                LOG.rename(bak)
            except OSError:
                pass
        stamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with LOG.open("a", encoding="utf-8") as f:
            f.write(f"{stamp} {msg}\n")
    except OSError:
        pass


def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def mlink_secret() -> str:
    try:
        txt = MLINK_CFG.read_text(encoding="utf-8")
        m = re.search(r"(?m)^\s*bind_secret:\s*(\S+)", txt)
        return m.group(1).strip() if m else ""
    except OSError:
        return ""


def ensure_mlink() -> bool:
    if port_open(18781):
        return True
    if not MLINK_START.exists():
        return False
    try:
        subprocess.Popen(
            [
                "powershell.exe",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(MLINK_START),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
            creationflags=CREATE_NO_WINDOW,
            close_fds=True,
        )
    except OSError as e:
        log(f"mlink start failed: {e}")
        return False
    for _ in range(20):
        time.sleep(0.5)
        if port_open(18781):
            return True
    return False


def load_wake_last() -> float:
    try:
        d = json.loads(WAKE_STATE.read_text(encoding="utf-8"))
        return float(d.get("last_wake", 0.0))
    except Exception:
        return 0.0


def wake_omp(reason: str, st: dict, up_count: int | None) -> bool:
    """Send a diagnostic wake directive into the pinned OMP session via MLink."""
    global last_wake, last_wake_attempt
    now = time.time()
    if now - last_wake < WAKE_COOLDOWN_S:
        return False
    if now - last_wake_attempt < 30:
        return False
    last_wake_attempt = now
    if not OMP_WAKE_SESSION:
        log("WAKE_OMP skipped: OMP_WAKE_SESSION is empty")
        return False
    if not ensure_mlink():
        log(f"WAKE_OMP skipped: mlink not listening ({reason})")
        return False
    secret = mlink_secret()
    if not secret:
        log("WAKE_OMP skipped: bind_secret missing")
        return False
    text = (
        "OMP WAKE — watcher обнаружил волну 429/ошибок AI Router.\n"
        f"Причина: {reason}\n"
        f"DB: last30={st.get('ok30', '?')}/{st.get('last30', '?')} ok, "
        f"err30={st.get('err30', '?')}, consecutive_429={st.get('consecutive_429', '?')}, "
        f"wave_429={st.get('wave_429', '?')}, no_serving15={st.get('no_serving15', '?')}, pool_up={up_count}\n"
        "Проверь D:/rust-router/logs/arouter.err.log, wrouter.err.log, route429-watcher.log и состояние пула; "
        "найди причину, почини/промоути и подтверди 200. Продолжай автономно, пока ошибки не уйдут."
    )
    data = json.dumps({"id": OMP_WAKE_SESSION, "text": text}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        MLINK_URL + "/api/send?bind=" + urllib.parse.quote(secret),
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            resp = json.loads(r.read().decode() or "{}")
        if resp.get("hooked") is True:
            last_wake = now
            try:
                WAKE_STATE.write_text(
                    json.dumps(
                        {
                            "last_wake": last_wake,
                            "at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                            "reason": reason,
                            "session": OMP_WAKE_SESSION,
                        },
                        ensure_ascii=False,
                        indent=2,
                    ),
                    encoding="utf-8",
                )
            except OSError:
                pass
            log(f"WAKE_OMP ok reason={reason} resp={resp}")
            return True
        log(f"WAKE_OMP unexpected response reason={reason}: {resp}")
    except Exception as e:
        log(f"WAKE_OMP failed reason={reason}: {e}")
    return False


def pool_token() -> str:
    try:
        m = re.search(r"(?m)^\s*auth_token:\s*(\S+)", W_CFG.read_text(encoding="utf-8"))
        return m.group(1).strip() if m else ""
    except OSError:
        return ""


def admin_token() -> str:
    try:
        m = re.search(r"(?m)^\s*admin_token:\s*(\S+)", AR_CFG.read_text(encoding="utf-8"))
        return m.group(1).strip() if m else ""
    except OSError:
        return ""


def http_json(url: str, method: str = "GET", body: dict | None = None, token: str = ""):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=4) as r:
        return json.loads(r.read().decode() or "{}")


def go_stack_alive() -> bool:
    """A rollback Go stack owns the live ports; never fight it with Rust."""
    local = Path(os.environ.get("LOCALAPPDATA", r"C:\Users\jotaro\AppData\Local"))
    live = {
        os.path.normcase(os.path.abspath(str(local / "warp-router" / "warp-router.exe"))),
        os.path.normcase(os.path.abspath(str(local / "ai-router" / "ai-router.exe"))),
    }
    for p in psutil.process_iter(["exe"]):
        try:
            exe = p.info.get("exe")
            if exe and os.path.normcase(os.path.abspath(exe)) in live:
                return True
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    return False


def procs_named(name: str):
    out = []
    low = name.lower()
    for p in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            if (p.info.get("name") or "").lower() == low:
                out.append(p)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    return out


def live_router_procs(name: str):
    """Only the production Rust routers, never a test stand from OMP_TMP."""
    low = name.lower()
    if low not in ("wrouter.exe", "arouter.exe"):
        return []
    prod_data = (str(W_DATA).lower(), str(AR_DATA).lower())
    markers = prod_data + (
        "127.0.0.1:8787",
        "127.0.0.1:9001",
        "127.0.0.1:9002",
    )
    out = []
    for p in procs_named(name):
        try:
            cmd = " ".join(p.info.get("cmdline") or [])
            lowcmd = cmd.replace("/", "\\").lower()
            if "omp_tmp" in lowcmd or ".run\\test" in lowcmd:
                continue
            if "--data-root" in lowcmd and not any(root in lowcmd for root in prod_data):
                continue
            if any(marker in lowcmd for marker in markers):
                out.append(p)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    return out


def kill_named(name: str):
    for p in live_router_procs(name):
        try:
            p.kill()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    deadline = time.time() + 5
    while time.time() < deadline and live_router_procs(name):
        time.sleep(0.2)


def spawn(exe: Path, args: list[str], err_path: Path, env_extra: dict[str, str], memory_mb: int = ROUTER_MEMORY_MB):
    env = os.environ.copy()
    for name in PANEL_TEST_ENV:
        env.pop(name, None)
    env.update(env_extra)
    LOGS.mkdir(parents=True, exist_ok=True)
    out = open(LOGS / (exe.stem + "-live.out.log"), "ab")
    err = open(err_path, "ab")
    flags = CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB
    try:
        proc = subprocess.Popen(
            [str(exe)] + args,
            cwd=str(ROOT),
            env=env,
            stdout=out,
            stderr=err,
            stdin=subprocess.DEVNULL,
            creationflags=flags,
            close_fds=True,
        )
    except OSError as e:
        # Older watcher jobs did not set BREAKAWAY_OK. Fall back to spawning
        # inside the watcher's job instead of losing the router entirely; the
        # next launcher run installs the breakaway-capable job.
        log(f"breakaway spawn denied for {exe.name} ({e}); spawning inside watcher job")
        proc = subprocess.Popen(
            [str(exe)] + args,
            cwd=str(ROOT),
            env=env,
            stdout=out,
            stderr=err,
            stdin=subprocess.DEVNULL,
            creationflags=CREATE_NO_WINDOW,
            close_fds=True,
        )
    finally:
        out.close()
        err.close()
    limit_err = apply_job_memory_limit(proc.pid, memory_mb)
    if limit_err:
        log(f"memory limit failed for {exe.name} pid={proc.pid}: win32={limit_err}")


def start_arouter():
    token = pool_token()
    admin = admin_token()
    spawn(
        DIST / "arouter.exe",
        AR_ARGS,
        LOGS / "arouter-live.err.log",
        {
            "AROUTER_ALLOW_LIVE_PORTS": "1",
            "AROUTER_POOL_TOKEN": token,
            "AROUTER_UI_TOKEN": admin,
            "AROUTER_ADMIN_TOKEN": admin,
        },
    )
    log("START arouter.exe")


last_wspawn = 0.0


def start_wrouter(force: bool = False):
    global last_wspawn
    now = time.time()
    if not force and now - last_wspawn < 15:
        return
    last_wspawn = now
    spawn(DIST / "wrouter.exe", WR_ARGS, LOGS / "wrouter-live.err.log", {"WROUTER_ALLOW_LIVE_PORTS": "1"})
    log("START wrouter.exe")


def restart_arouter(reason: str):
    global last_repair
    now = time.time()
    if now - last_repair < 60:
        return
    last_repair = now
    log(f"REPAIR arouter ({reason})")
    kill_named("arouter.exe")
    time.sleep(0.5)
    # Do not force static-r64 into the fresh serving book on every restart:
    # its /56 has only 256 /64s and burns out after ~700 requests, so
    # re-seeding it made every restart prefer the exhausted source lane.
    # The persisted gate_ok.json already carries the real serving state.
    start_arouter()


def restart_wrouter(reason: str):
    global last_wrestart
    now = time.time()
    if now - last_wrestart < 30:
        return
    last_wrestart = now
    log(f"REPAIR wrouter ({reason})")
    kill_named("wrouter.exe")
    time.sleep(0.6)
    # Explicit restart must respawn even if start_wrouter ran <15 s ago.
    start_wrouter(force=True)


def seed_gate_state():
    try:
        STATE.mkdir(parents=True, exist_ok=True)
        bypass = {"ua": "", "kit": "camel"}
        try:
            existing = json.loads(BYPASS.read_text(encoding="utf-8"))
            if isinstance(existing, dict):
                bypass.update(existing)
        except (OSError, ValueError):
            pass
        BYPASS.write_text(json.dumps(bypass), encoding="utf-8")
    except OSError as e:
        log(f"seed state failed: {e}")


def mark_pool_ok(lane_id: str):
    tok = pool_token()
    if not tok:
        return False
    try:
        http_json(
            POOL_API + "/api/v2/pool/mark",
            method="POST",
            body={"lane_id": lane_id, "mark": "gate_ok", "public_ip": ""},
            token=tok,
        )
        return True
    except Exception:
        return False


def db_stats():
    if not DB.exists():
        return None
    try:
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=1)
        rows = list(
            con.execute(
                "select id, ts, http_status, lane_id, error from requests order by id desc limit 60"
            )
        )
        con.close()
    except Exception as e:
        return {"error": str(e)}
    now = datetime.datetime.now(datetime.timezone.utc)
    rows_new = []
    for r in rows:
        try:
            ts = datetime.datetime.fromisoformat(r[1].replace("Z", "+00:00"))
        except Exception:
            ts = now
        rows_new.append((r[0], ts, r[2], r[3] or "", r[4] or ""))
    last30 = rows_new[:30]
    last15 = rows_new[:15]
    ok_all = sum(1 for r in rows_new if r[2] == 200)
    ok30 = sum(1 for r in last30 if r[2] == 200)
    err30 = len(last30) - ok30
    consecutive_429 = 0
    for r in rows_new:
        if r[2] == 429:
            consecutive_429 += 1
        else:
            break
    wave_429 = sum(1 for r in last30 if r[2] == 429)
    no_serving15 = sum(
        1
        for r in last15
        if any(
            s in r[4]
            for s in ("no serving lane", "NO_HEALTHY_BACKEND", "outside the proven set")
        )
    )
    provider_429 = sum(
        1 for r in last30 if r[2] == 429 and "Free usage limit" in r[4]
    )
    last_ok_age = None
    for r in rows_new:
        if r[2] == 200:
            last_ok_age = (now - r[1]).total_seconds()
            break
    return {
        "count": len(rows_new),
        "ok": ok_all,
        "ok30": ok30,
        "err30": err30,
        "ratio": (err30 / len(last30)) if last30 else 0.0,
        "last30": len(last30),
        "no_serving15": no_serving15,
        "provider_429": provider_429,
        "consecutive_429": consecutive_429,
        "wave_429": wave_429,
        "last_ok_age": last_ok_age,
        "last_status": rows_new[0][2] if rows_new else None,
    }


def direct_probe(force: bool = False):
    global last_probe, last_probe_result
    now = time.time()
    if not force and now - last_probe < 8:
        return last_probe_result
    last_probe = now
    if not PROBE.exists():
        last_probe_result = {"status": 0, "error": "probe script missing"}
        return last_probe_result
    try:
        cp = subprocess.run(
            [BUN, str(PROBE), "http://127.0.0.1:12854"],
            capture_output=True,
            text=True,
            timeout=20,
            creationflags=CREATE_NO_WINDOW,
        )
        line = (cp.stdout or "").strip().splitlines()[-1] if (cp.stdout or "").strip() else ""
        last_probe_result = json.loads(line) if line else {"status": 0, "error": cp.stderr[:200]}
    except Exception as e:
        last_probe_result = {"status": 0, "error": str(e)}
    return last_probe_result


def nudge_stalled_sessions(healthy: bool, recent_errs: list[str]) -> None:
    """Queue a single 'продолжай' into a session that stopped on a 429 error.

    Uses the existing MLink hook queue (tg-bridge turns it into a real user
    message/triggerTurn). Never touches OMP processes; skips sessions with a
    pending queue entry or nudged in the last 5 minutes; only acts while the
    router is healthy so the resumed turn can actually succeed.
    """
    if not healthy or not recent_errs or not HOOK_QUEUE.exists():
        return
    try:
        data = json.loads(HOOK_QUEUE.read_text(encoding="utf-8"))
    except Exception:
        return
    changed = False
    for name in recent_errs[:8]:
        m = re.search(r"_([0-9a-f]{8}-[0-9a-f]{4})", name)
        if not m:
            continue
        short = m.group(1)
        now = time.time()
        if now - last_nudged.get(short, 0) < 300:
            continue
        queues = data.setdefault("queues", {})
        cursors = data.setdefault("cursors", {})
        q = queues.setdefault(short, [])
        cursor = int(cursors.get(short) or 0)
        if any(int(x.get("id") or 0) > cursor for x in q):
            continue
        nid = max([int(x.get("id") or 0) for x in q] + [cursor]) + 1
        at = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
        q.append({"id": nid, "text": "продолжай", "from_web": True, "at": at})
        last_nudged[short] = now
        changed = True
        log(f"NUDGE session {short} id={nid} (stopped on 429, router healthy)")
    if changed:
        tmp = str(HOOK_QUEUE) + ".tmp"
        try:
            Path(tmp).write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
            os.replace(tmp, HOOK_QUEUE)
        except OSError as e:
            log(f"nudge queue write failed: {e}")


def scan_sessions():
    """Count live omp sessions and inspect recently touched transcript tails."""
    active = []
    for p in procs_named("omp.exe"):
        try:
            cmd = " ".join(p.info.get("cmdline") or [])
            if "__omp_worker" in cmd or "__omp_supervised" in cmd:
                continue
            active.append({"pid": p.info["pid"], "resume": "--resume" in cmd})
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    recent = []
    errs = []
    now = time.time()
    if SESSIONS.exists():
        try:
            files = []
            for root, _, names in os.walk(SESSIONS):
                for n in names:
                    if n.endswith(".jsonl"):
                        fp = Path(root) / n
                        try:
                            mt = fp.stat().st_mtime
                        except OSError:
                            continue
                        if now - mt < 300:
                            files.append((mt, fp))
            files.sort(reverse=True)
            for mt, fp in files[:40]:
                recent.append((fp.name, int(now - mt)))
                try:
                    with fp.open("rb") as f:
                        f.seek(0, os.SEEK_END)
                        size = f.tell()
                        f.seek(max(0, size - 8192))
                        tail = f.read().decode("utf-8", "ignore")
                    if any(s in tail for s in ("Too Many Requests", "Free usage limit", "429")):
                        # Only count as error if tail has a recent error/retry marker.
                        if any(s in tail for s in ('"error"', "Retry failed", "Error:")):
                            errs.append(fp.name)
                except OSError:
                    pass
        except OSError:
            pass
    return len(active), recent, errs


def acquire_watcher_mutex():
    k = _kernel32()
    h = k.CreateMutexW(None, False, WATCHER_MUTEX_NAME)
    if not h:
        return None, ctypes.get_last_error()
    err = ctypes.get_last_error()
    if err == 183:  # ERROR_ALREADY_EXISTS
        k.CloseHandle(h)
        return None, err
    return h, 0


def main():
    global last_wake, last_mlink_check, _watcher_mutex
    LOGS.mkdir(parents=True, exist_ok=True)
    _watcher_mutex, mutex_err = acquire_watcher_mutex()
    if not _watcher_mutex:
        log(f"watcher mutex busy (win32={mutex_err}); exiting")
        return 0 if mutex_err == 183 else 1
    for p in procs_named("pythonw.exe") + procs_named("python.exe"):
        try:
            cmd = " ".join(p.info.get("cmdline") or [])
            if p.pid != os.getpid() and "route429_watcher.py" in cmd:
                log(f"another watcher already running pid={p.pid}; exiting")
                return 0
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    if PIDFILE.exists():
        try:
            old = int(PIDFILE.read_text().strip())
            if old != os.getpid() and psutil.pid_exists(old):
                cmd = " ".join(psutil.Process(old).cmdline())
                if "route429_watcher.py" in cmd:
                    log(f"another watcher already running pid={old}; exiting")
                    return 0
        except Exception:
            pass
    PIDFILE.write_text(str(os.getpid()))
    log(f"watcher started pid={os.getpid()}")
    try:
        limit_err = apply_job_memory_limit(
            os.getpid(), WATCHER_MEMORY_MB, allow_breakaway=True
        )
        log(f"memory limit watcher pid={os.getpid()} {WATCHER_MEMORY_MB}MB err={limit_err}")
    except Exception as e:
        log(f"memory limit watcher failed: {e}")
    last_repair = 0.0
    last_state = ""
    last_summary = 0.0
    last_session_scan = 0.0
    pool_fail_ticks = 0
    lane_down_ticks = 0
    up_count = None
    while True:
        try:
            now = time.time()
            if go_stack_alive():
                if last_state != "go-stack":
                    log("Go stack owns the live ports; watcher is idle")
                last_state = "go-stack"
                time.sleep(5)
                continue
            # 1. Process liveness.
            if not live_router_procs("wrouter.exe"):
                start_wrouter()
            if not live_router_procs("arouter.exe"):
                start_arouter()

            # 2. Pool snapshot health: only a dead process or an empty pool
            # needs a wrouter restart. Gate 429s are handled by the gateway's
            # continuous recovery pool and must not restart the daemon.
            tok = pool_token()
            up_count = None
            try:
                snap = http_json(POOL_API + "/api/v2/pool/snapshot", token=tok)
                lanes = snap.get("lanes", [])
                up_count = sum(1 for l in lanes if l.get("state") == "up")
                pool_fail_ticks = 0
            except Exception:
                pool_fail_ticks += 1
                if pool_fail_ticks >= 4:
                    restart_wrouter("pool API unreachable")
                    pool_fail_ticks = 0
            if up_count == 0:
                lane_down_ticks += 1
                if lane_down_ticks >= 8:
                    restart_wrouter("pool has no up lanes")
                    lane_down_ticks = 0
            elif up_count is not None:
                lane_down_ticks = 0

            # 3. Request statistics and repair decisions.
            st = db_stats() or {}
            if "error" not in st and st.get("count"):
                ratio = st.get("ratio", 0.0)
                no_serv = st.get("no_serving15", 0)
                if no_serv > 0:
                    if last_state != "no-serving":
                        log(f"state no-serving: n={no_serv}")
                        last_state = "no-serving"
                elif ratio >= 0.6 and st.get("last30", 0) >= 8 and (st.get("ok30", 0) == 0 or (st.get("last_ok_age") or 999) > 20):
                    if last_state != "walled":
                        log(
                            f"state walled: last30={st.get('ok30')}/{st.get('last30')} ok, "
                            f"provider_429={st.get('provider_429')}"
                        )
                    last_state = "walled"
                else:
                    if last_state != "healthy" and st.get("ok30", 0) > 0:
                        log(
                            f"state healthy: last30={st.get('ok30')}/{st.get('last30')} ok, "
                            f"last_ok_age={st.get('last_ok_age')}"
                        )
                    last_state = "healthy"
            elif "error" in st:
                log(f"db stats error: {st['error']}")

            # 3b. Sustained 429 waves are reported in the state file; the
            # separate OMP background wake job reads the state/DB and exits
            # with diagnostics so OMP wakes the agent without MLink.

            # 4. Active OMP sessions: report + queue continuation if stopped on 429.
            if now - last_session_scan >= 15:
                last_session_scan = now
                try:
                    active_n, recent, errs = scan_sessions()
                    # Only nudge sessions idle >= 75 s (a running turn may be
                    # streaming reasoning without touching the transcript).
                    idle_by_name = {n: idle for n, idle in recent}
                    stalled = [n for n in errs if idle_by_name.get(n, 0) >= 75]
                    last_sessions = (active_n, recent, errs)
                    if errs:
                        log(f"sessions: active_omp={active_n} recent={len(recent)} with_recent_429_tail={errs[:8]}")
                except Exception as e:
                    log(f"session scan error: {e}")

            # 5. Periodic summary / state file.
            active_n, recent, errs = last_sessions
            summary = {
                "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "state": last_state or "unknown",
                "db": st,
                "pool_up": up_count,
                "active_omp": active_n,
                "recent_sessions": len(recent),
                "error_sessions": errs[:8],
                "consecutive_429": st.get("consecutive_429", 0),
                "wave_429": st.get("wave_429", 0),
                "last_wake": last_wake,
                "arouter_pids": [p.pid for p in live_router_procs("arouter.exe")],
                "wrouter_pids": [p.pid for p in live_router_procs("wrouter.exe")],
            }
            try:
                STATEFILE.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
            except OSError:
                pass
            if now - last_summary >= 60:
                last_summary = now
                log(
                    "summary "
                    f"state={last_state or 'unknown'} "
                    f"last30={st.get('ok30', '?')}/{st.get('last30', '?')} "
                    f"no_serv={st.get('no_serving15', '?')} "
                    f"pool_up={up_count} "
                    f"omp={active_n} err_sessions={len(errs)}"
                )
        except Exception as e:
            log(f"watch loop error: {e}")
        time.sleep(5)


if __name__ == "__main__":
    sys.exit(main())
