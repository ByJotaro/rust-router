"""Rotate the route64 WireGuard /64 behind a stable local TCP front.

The free opencode gate limits each IPv6 /64 and rejects bodies >= 200 KB with
429. One WireGuard peer supports one active /64 at a time. This supervisor:
  * owns stable SOCKS(12853)/HTTP(12854) front listeners;
  * switches the sing-box backend (internal ports 12855/12856) to the next
    /64 in the routed /56 (2a11:6c7:1105:da00::/56) every ROUTE64_ROTATE_S;
  * queues front connections during the ~1 s switch instead of failing them.

Hidden Windows process, no console window.
"""
import json
import os
import select
import socket
import socketserver
import subprocess
import sys
import threading
import time

BASE = os.path.dirname(os.path.abspath(__file__))
SING = os.path.join(BASE, "sing-box.exe")
CONF = os.path.join(BASE, "live.json")
LOG = r"D:\rust-router\logs\route64-rotator.log"
CURL = r"C:\Windows\System32\curl.exe"
INTERVAL = float(os.environ.get("ROUTE64_ROTATE_S", "30"))
FRONT_SOCKS = 12853
FRONT_HTTP = 12854
BACK_SOCKS = 12855
BACK_HTTP = 12856
PREFIX_HEX = "2a11:6c7:1105:da{:02x}::2"
# routed /56 2a11:6c7:1105:da00::/56 contains da00..daff (256 /64s)
ORDER = [(i + 0xA2) % 256 for i in range(256)]
READY = threading.Event()
ACTIVE_LOCK = threading.Lock()
ACTIVE = 0


def log(message):
    try:
        os.makedirs(os.path.dirname(LOG), exist_ok=True)
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(time.strftime("%Y-%m-%dT%H:%M:%S ") + message + "\n")
    except Exception:
        pass


def read_template():
    with open(CONF, encoding="utf-8") as f:
        doc = json.load(f)
    doc["inbounds"][0]["listen_port"] = BACK_SOCKS
    doc["inbounds"][1]["listen_port"] = BACK_HTTP
    return doc


def write_address(doc, addr):
    doc = json.loads(json.dumps(doc))
    doc["inbounds"][0]["listen_port"] = BACK_SOCKS
    doc["inbounds"][1]["listen_port"] = BACK_HTTP
    doc["endpoints"][0]["address"] = [addr + "/64"]
    tmp = CONF + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(doc, f, separators=(",", ":"))
    os.replace(tmp, CONF)


def trace_ip(proxy_port):
    try:
        out = subprocess.run(
            [CURL, "-s", "-m", "3", "-x", f"http://127.0.0.1:{proxy_port}", "https://api64.ipify.org"],
            capture_output=True,
            text=True,
            timeout=5,
            creationflags=0x08000000,
        ).stdout.strip()
        return out
    except Exception:
        return ""


def kill(proc):
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=4)
    except Exception:
        try:
            proc.kill()
            proc.wait(timeout=2)
        except Exception:
            pass


def pump(a, b):
    sockets = [a, b]
    while True:
        try:
            r, _, _ = select.select(sockets, [], [], 60)
        except Exception:
            return
        if not r:
            return
        for s in r:
            try:
                data = s.recv(65536)
            except Exception:
                return
            if not data:
                try:
                    other = b if s is a else a
                    other.shutdown(socket.SHUT_WR)
                except Exception:
                    pass
                sockets.remove(s)
                if not sockets:
                    return
                continue
            try:
                (b if s is a else a).sendall(data)
            except Exception:
                return


def handler_for(backend_port):
    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            global ACTIVE
            if not READY.wait(timeout=10.0):
                return
            with ACTIVE_LOCK:
                ACTIVE += 1
            try:
                try:
                    up = socket.create_connection(("127.0.0.1", backend_port), timeout=5.0)
                except Exception:
                    return
                try:
                    up.settimeout(None)
                    self.request.settimeout(None)
                    pump(self.request, up)
                finally:
                    try:
                        up.close()
                    except Exception:
                        pass
            finally:
                with ACTIVE_LOCK:
                    ACTIVE -= 1
    return Handler


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def start_fronts():
    socks = Server(("127.0.0.1", FRONT_SOCKS), handler_for(BACK_SOCKS))
    http = Server(("127.0.0.1", FRONT_HTTP), handler_for(BACK_HTTP))
    threading.Thread(target=socks.serve_forever, daemon=True).start()
    threading.Thread(target=http.serve_forever, daemon=True).start()


def main():
    if not os.path.exists(SING):
        log("sing-box.exe missing in deploy/route64")
        return 1
    template = read_template()
    try:
        start_fronts()
    except Exception as exc:
        log(f"front bind failed: {exc}")
        return 1
    proc = None
    idx = 0
    while True:
        addr = PREFIX_HEX.format(ORDER[idx % len(ORDER)])
        READY.clear()
        kill(proc)
        proc = None
        ok = False
        for _ in range(3):
            try:
                write_address(template, addr)
                proc = subprocess.Popen(
                    [SING, "run", "-c", CONF],
                    cwd=BASE,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    creationflags=0x08000000,
                )
            except Exception as exc:
                log(f"start {addr} failed: {exc}")
                proc = None
                break
            deadline = time.time() + 8.0
            while time.time() < deadline:
                time.sleep(0.3)
                if proc.poll() is not None:
                    break
                if trace_ip(BACK_HTTP) == addr:
                    ok = True
                    break
            if ok:
                break
            log(f"no handshake for {addr}")
            kill(proc)
            proc = None
            idx += 1
            addr = PREFIX_HEX.format(ORDER[idx % len(ORDER)])
        if not ok:
            idx += 1
            time.sleep(1.0)
            continue
        READY.set()
        log(f"active {addr}")
        idx += 1
        end = time.time() + INTERVAL
        while time.time() < end:
            if proc.poll() is not None:
                log("sing-box exited; rotating")
                break
            time.sleep(0.4)
        # Wait for an idle moment BEFORE closing the front. Clearing READY
        # while long streams are in flight made every new CONNECT wait >8 s,
        # tripped the gateway timeout and parked static-r64 for 60 s (outage
        # every ~7 min under load). Serve normally until ACTIVE drops to 0,
        # then close READY only for the ~1 s tunnel swap.
        while proc is not None and proc.poll() is None:
            with ACTIVE_LOCK:
                active = ACTIVE
            if active == 0:
                break
            time.sleep(0.1)
        READY.clear()


if __name__ == "__main__":
    sys.exit(main())
