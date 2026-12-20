"""OMP background wake job for AI Router 429 bursts.

Run as an OMP background bash job:
    python -u D:/С_PROJECTS/rust-router/scripts/route429_wake_job.py

It polls the watcher state / arouter.db every 5 s and prints one diagnostic
line (then exits) when a sustained 429 wave is detected. OMP delivers the
output of a finished background job into the conversation, which wakes the
agent to inspect logs and repair the pool. No MLink / external bridge needed.
"""
from __future__ import annotations

import datetime
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

STATE = Path(r"D:\rust-router\logs\route429-watcher-state.json")
DB = Path(r"D:\rust-router\ai-router\state\arouter.db")
LOG = Path(r"D:\rust-router\logs\route429-wake-job.log")

MIN_STREAK = int(os.environ.get("RR_WAKE_MIN_CONSECUTIVE", "5"))
WINDOW_429 = int(os.environ.get("RR_WAKE_WINDOW_429", "10"))
POLL_S = 5


def log(msg: str) -> None:
    try:
        LOG.parent.mkdir(parents=True, exist_ok=True)
        stamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with LOG.open("a", encoding="utf-8") as f:
            f.write(f"{stamp} {msg}\n")
    except OSError:
        pass


def db_stats() -> dict | None:
    if not DB.exists():
        return None
    try:
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=1)
        rows = list(
            con.execute(
                "select ts, http_status, error from requests order by id desc limit 60"
            )
        )
        con.close()
    except Exception:
        return None
    now = datetime.datetime.now(datetime.timezone.utc)
    items = []
    for ts, status, error in rows:
        try:
            t = datetime.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        except Exception:
            t = now
        items.append((t, status, error or ""))
    last30 = items[:30]
    ok30 = sum(1 for _, s, _ in last30 if s == 200)
    last30_n = len(last30)
    consecutive_429 = 0
    for _, s, _ in items:
        if s == 429:
            consecutive_429 += 1
        else:
            break
    wave_429 = sum(1 for _, s, _ in last30 if s == 429)
    last_ok_age = None
    for t, s, _ in items:
        if s == 200:
            last_ok_age = (now - t).total_seconds()
            break
    return {
        "count": len(items),
        "ok30": ok30,
        "last30": last30_n,
        "err30": last30_n - ok30,
        "consecutive_429": consecutive_429,
        "wave_429": wave_429,
        "last_ok_age": last_ok_age,
    }


def state_stats() -> dict | None:
    try:
        d = json.loads(STATE.read_text(encoding="utf-8"))
    except Exception:
        return None
    ts = d.get("ts")
    if not ts:
        return None
    try:
        t = datetime.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        age = (datetime.datetime.now(datetime.timezone.utc) - t).total_seconds()
    except Exception:
        age = 999
    if age > 60:
        return None
    db = d.get("db") or {}
    return {
        "count": db.get("count", 0),
        "ok30": db.get("ok30", 0),
        "last30": db.get("last30", 0),
        "err30": db.get("err30", 0),
        "consecutive_429": db.get("consecutive_429", d.get("consecutive_429", 0)),
        "wave_429": db.get("wave_429", d.get("wave_429", 0)),
        "last_ok_age": db.get("last_ok_age"),
        "watcher_state": d.get("state"),
        "pool_up": d.get("pool_up"),
        "active_omp": d.get("active_omp"),
        "error_sessions": d.get("error_sessions", []),
    }


def main() -> int:
    log(f"wake job started pid={os.getpid()} session={os.environ.get('PI_SESSION_ID', '')}")
    last_beat = 0.0
    while True:
        st = state_stats() or db_stats()
        if st:
            streak = int(st.get("consecutive_429") or 0)
            wave = int(st.get("wave_429") or 0)
            ok30 = int(st.get("ok30") or 0)
            last30 = int(st.get("last30") or 0)
            state = st.get("watcher_state", "")
            last_ok_age = st.get("last_ok_age")
            burst = (
                streak >= MIN_STREAK
                or (wave >= WINDOW_429 and ok30 <= 5 and last30 >= 8)
                or (state == "walled" and (last_ok_age is None or last_ok_age > 60))
            )
            if burst:
                line = (
                    "OMP WAKE — вотчер 429 сработал: "
                    f"watcher_state={state or '?'}, last30={ok30}/{last30} ok, "
                    f"err30={st.get('err30', '?')}, consecutive_429={streak}, "
                    f"wave_429={wave}, last_ok_age={last_ok_age}, "
                    f"pool_up={st.get('pool_up', '?')}, "
                    f"error_sessions={st.get('error_sessions', [])[:3]}\n"
                    "Проверь D:/rust-router/logs/arouter.err.log, wrouter.err.log, "
                    "route429-watcher.log и состояние пула; найди причину, "
                    "почини/промоути и подтверди 200, затем снова запусти wake job."
                )
                log("WAKE " + line.replace("\n", " | "))
                print(line, flush=True)
                return 0
        now = time.time()
        if now - last_beat >= 300:
            last_beat = now
            log(f"heartbeat {st}")
        time.sleep(POLL_S)


if __name__ == "__main__":
    sys.exit(main())
