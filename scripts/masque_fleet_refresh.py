#!/usr/bin/env python3
"""Active refresh builder for the MASQUE upstream fleet.

Fetches curated subscription sources, normalizes supported upstream proxy
entries (ss / trojan / vless) into mihomo proxy dicts matching the subset of
keys consumed by crates/warp/src/fleet.rs and crates/warp/src/upstream.rs,
probes TCP reachability with latency ranking and diversity caps, and emits
candidate upstream + MASQUE profile pairs as YAML.

Only the Python standard library and PyYAML are required.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import copy
import ipaddress
import os
import re
import socket
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

try:
    import yaml
except ImportError as exc:  # pragma: no cover - environment guard
    raise SystemExit(f"PyYAML is required: {exc}")


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SOURCES = REPO_ROOT / "scripts" / "masque_sources.txt"
DEFAULT_OUT = REPO_ROOT / "deploy" / "mihomo-masque-fleet.candidates.yaml"
DEFAULT_TEMPLATE = REPO_ROOT / "deploy" / "mihomo-masque-fleet.yaml"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
FETCH_TIMEOUT = 12.0
FETCH_MAX_BYTES = 12 * 1024 * 1024
TCP_TIMEOUT = 2.2

SUPPORTED_SS_CIPHERS = frozenset(
    {
        "aes-128-gcm",
        "aes-256-gcm",
        "chacha20-ietf-poly1305",
        "aes-128-cfb",
        "aes-256-cfb",
    }
)

REQUIRED_TEMPLATE_KEYS = (
    "private-key",
    "public-key",
    "ip",
    "ipv6",
    "server",
    "port",
    "network",
    "sni",
    "mtu",
    "udp",
    "handshake-timeout",
)

DIVERSITY_TIERS = (
    (2, 2),  # max per exact host, max per IPv4 /24 (IPv6 /48)
    (4, 8),
    (8, 16),
    (None, None),
)


class Unsupported(ValueError):
    """Raised when a protocol entry uses an unsupported feature or is invalid."""


# ---------------------------------------------------------------------------
# Small value helpers
# ---------------------------------------------------------------------------


def _as_str(value):
    """Return a stripped string for scalar YAML values, else None."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (int, float)):
        return str(value)
    return None


def _as_scalar_str(value):
    """Like _as_str but does not strip (passwords may contain spaces)."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    return None


def normalize_host(host):
    text = str(host).strip()
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    return text.lower()


def _b64decode_text(value):
    if not isinstance(value, str) or not value:
        return None
    compact = re.sub(r"\s+", "", value).replace("-", "+").replace("_", "/")
    compact += "=" * (-len(compact) % 4)
    try:
        raw = base64.b64decode(compact, validate=True)
    except (binascii.Error, ValueError):
        try:
            raw = base64.b64decode(compact)
        except Exception:
            return None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("utf-8", "replace")


def is_valid_uuid(value):
    """Mirror crates/warp/src/upstream.rs parse_uuid: 32 hex chars, dashes ignored."""
    if not isinstance(value, str):
        return False
    compact = value.replace("-", "").strip()
    if len(compact) != 32:
        return False
    return all(ch in "0123456789abcdefABCDEF" for ch in compact)


def parse_hostport(value):
    """Parse `host:port` or `[ipv6]:port` into (lowercase_host, port)."""
    text = (value or "").strip()
    if not text:
        return None
    text = text.split("/", 1)[0]
    if text.startswith("["):
        end = text.find("]")
        if end < 0:
            return None
        host = text[1:end]
        rest = text[end + 1 :]
        if not rest.startswith(":"):
            return None
        port_s = rest[1:]
    else:
        if text.count(":") != 1:
            return None
        host, port_s = text.rsplit(":", 1)
    host = host.strip()
    port_s = port_s.strip()
    if not host or not port_s.isdigit():
        return None
    if any(ch.isspace() for ch in host) or any(ch in host for ch in "/?#@"):
        return None
    port = int(port_s)
    if not (1 <= port <= 65535):
        return None
    if ":" in host:
        try:
            ipaddress.IPv6Address(host)
        except ValueError:
            return None
    return host.lower(), port


def _parse_query(query):
    result = {}
    for key, values in urllib.parse.parse_qs(
        query, keep_blank_values=True
    ).items():
        result[key.lower()] = values[0] if values else ""
    return result


# ---------------------------------------------------------------------------
# Protocol URI parsers
# ---------------------------------------------------------------------------


def parse_ss_uri(line):
    """Parse an ss:// URI into a normalized node dict."""
    body = line[len("ss://") :]
    body = body.split("#", 1)[0]
    body, _, query = body.partition("?")
    if query:
        q = _parse_query(query)
        if q.get("plugin"):
            raise Unsupported("ss plugin unsupported")

    if "@" in body:
        body = body.strip()
        if body.endswith("/"):
            body = body[:-1]
        userinfo, hostport = body.rsplit("@", 1)
        userinfo = urllib.parse.unquote(userinfo)
        if ":" in userinfo:
            method, password = userinfo.split(":", 1)
        else:
            decoded = _b64decode_text(userinfo)
            if decoded is None or ":" not in decoded:
                raise Unsupported("ss userinfo undecodable")
            method, password = decoded.split(":", 1)
    else:
        decoded = _b64decode_text(body.strip())
        if not decoded or "@" not in decoded:
            raise Unsupported("ss legacy body undecodable")
        userinfo, hostport = decoded.rsplit("@", 1)
        if ":" not in userinfo:
            raise Unsupported("ss legacy credentials invalid")
        method, password = userinfo.split(":", 1)

    method = method.strip().lower()
    if method not in SUPPORTED_SS_CIPHERS:
        raise Unsupported(f"ss cipher {method or 'missing'} unsupported")
    if not password:
        raise Unsupported("ss missing password")
    hostport_parsed = parse_hostport(hostport)
    if hostport_parsed is None:
        raise Unsupported("ss invalid host/port")
    server, port = hostport_parsed
    return {
        "type": "ss",
        "server": server,
        "port": port,
        "cipher": method,
        "password": password,
    }


def parse_trojan_uri(line):
    """Parse a trojan:// URI into a normalized node dict."""
    body = line[len("trojan://") :]
    body = body.split("#", 1)[0]
    body, _, query = body.partition("?")
    if "@" not in body:
        raise Unsupported("trojan missing credentials")
    password_raw, hostport = body.rsplit("@", 1)
    if hostport.endswith("/"):
        hostport = hostport[:-1]
    password = urllib.parse.unquote(password_raw)
    if not password:
        raise Unsupported("trojan missing password")
    hostport_parsed = parse_hostport(hostport)
    if hostport_parsed is None:
        raise Unsupported("trojan invalid host/port")
    server, port = hostport_parsed

    q = _parse_query(query)
    security = (q.get("security") or "").lower()
    if security == "reality" or q.get("pbk"):
        raise Unsupported("trojan reality unsupported")
    network = (q.get("type") or q.get("network") or "tcp").lower()
    if network not in ("tcp", ""):
        raise Unsupported(f"trojan network {network} unsupported")
    sni = (q.get("sni") or q.get("peer") or server).strip()
    return {
        "type": "trojan",
        "server": server,
        "port": port,
        "password": password,
        "sni": sni or server,
    }


def parse_vless_uri(line):
    """Parse a vless:// URI into a normalized node dict."""
    body = line[len("vless://") :]
    body = body.split("#", 1)[0]
    body, _, query = body.partition("?")
    if "@" not in body:
        raise Unsupported("vless missing credentials")
    uuid_raw, hostport = body.rsplit("@", 1)
    if hostport.endswith("/"):
        hostport = hostport[:-1]
    uuid = urllib.parse.unquote(uuid_raw).strip()
    if not is_valid_uuid(uuid):
        raise Unsupported("vless invalid uuid")
    hostport_parsed = parse_hostport(hostport)
    if hostport_parsed is None:
        raise Unsupported("vless invalid host/port")
    server, port = hostport_parsed

    q = _parse_query(query)
    security = (q.get("security") or "").lower()
    if security == "reality" or q.get("pbk"):
        raise Unsupported("vless reality unsupported")
    if security not in ("", "none", "tls", "xtls"):
        raise Unsupported(f"vless security {security} unsupported")
    flow = (q.get("flow") or "").strip()
    if flow:
        raise Unsupported("vless flow unsupported")
    encryption = (q.get("encryption") or "").strip().lower()
    if encryption not in ("", "none"):
        raise Unsupported("vless encryption unsupported")
    network = (q.get("type") or q.get("network") or "tcp").strip().lower()
    if network not in ("tcp", "ws"):
        raise Unsupported(f"vless network {network} unsupported")

    tls_flag = security in ("tls", "xtls") or (q.get("tls") or "").lower() in (
        "1",
        "true",
        "yes",
    )
    servername = (
        q.get("sni") or q.get("servername") or q.get("peer") or ""
    ).strip()

    node = {
        "type": "vless",
        "server": server,
        "port": port,
        "uuid": uuid,
        "network": network,
        "tls": tls_flag,
    }
    if servername:
        node["servername"] = servername
    if network == "ws":
        path = (q.get("path") or "").strip()
        host = (q.get("host") or "").strip()
        ws_opts = {}
        if path:
            ws_opts["path"] = path
        if host:
            ws_opts["headers"] = {"Host": host}
        if ws_opts:
            node["ws_opts"] = ws_opts
    return node


def parse_uri_line(line):
    """Dispatch an ss://, trojan:// or vless:// line; ignore other lines."""
    text = (line or "").strip()
    if not text or text.startswith("#"):
        return None
    low = text.lower()
    if low.startswith("ss://"):
        return parse_ss_uri(text)
    if low.startswith("trojan://"):
        return parse_trojan_uri(text)
    if low.startswith("vless://"):
        return parse_vless_uri(text)
    return None


# ---------------------------------------------------------------------------
# YAML proxy dict normalization
# ---------------------------------------------------------------------------


def normalize_proxy_dict(raw):
    """Normalize one YAML/Clash proxy mapping into our internal node dict."""
    if not isinstance(raw, dict):
        raise Unsupported("proxy entry not a mapping")
    typ = (_as_str(raw.get("type")) or "").lower()
    if not typ:
        raise Unsupported("proxy missing type")
    if typ not in ("ss", "trojan", "vless"):
        raise Unsupported(f"proxy type {typ} unsupported")
    server = _as_str(raw.get("server"))
    if not server:
        raise Unsupported(f"{typ} missing server")
    server = normalize_host(server)
    if any(ch.isspace() for ch in server) or any(ch in server for ch in "/?#@"):
        raise Unsupported(f"{typ} invalid server")
    port_raw = raw.get("port")
    try:
        port = int(port_raw)
    except (TypeError, ValueError):
        raise Unsupported(f"{typ} invalid/missing port")
    if not (1 <= port <= 65535):
        raise Unsupported(f"{typ} invalid port")

    if typ == "ss":
        if raw.get("plugin") not in (None, "") or raw.get("plugin-opts"):
            raise Unsupported("ss plugin unsupported")
        cipher = (_as_str(raw.get("cipher")) or "").lower()
        if cipher not in SUPPORTED_SS_CIPHERS:
            raise Unsupported(f"ss cipher {cipher or 'missing'} unsupported")
        password = _as_scalar_str(raw.get("password"))
        if not password:
            raise Unsupported("ss missing password")
        return {
            "type": "ss",
            "server": server,
            "port": port,
            "cipher": cipher,
            "password": password,
        }

    if typ == "trojan":
        password = _as_scalar_str(raw.get("password"))
        if not password:
            raise Unsupported("trojan missing password")
        security = (_as_str(raw.get("security")) or "").lower()
        if raw.get("reality-opts") or security == "reality":
            raise Unsupported("trojan reality unsupported")
        network = (_as_str(raw.get("network")) or "tcp").lower()
        if network not in ("tcp", ""):
            raise Unsupported(f"trojan network {network} unsupported")
        sni = _as_str(raw.get("sni")) or _as_str(raw.get("servername"))
        node = {
            "type": "trojan",
            "server": server,
            "port": port,
            "password": password,
        }
        if sni:
            node["sni"] = sni
        return node

    # vless
    uuid = _as_str(raw.get("uuid"))
    if not is_valid_uuid(uuid or ""):
        raise Unsupported("vless invalid uuid")
    flow = _as_str(raw.get("flow"))
    if flow:
        raise Unsupported("vless flow unsupported")
    if raw.get("reality-opts"):
        raise Unsupported("vless reality unsupported")
    network = (_as_str(raw.get("network")) or "tcp").lower()
    if network not in ("tcp", "ws"):
        raise Unsupported(f"vless network {network} unsupported")
    tls_raw = raw.get("tls")
    tls_flag = tls_raw is True or (
        isinstance(tls_raw, str) and tls_raw.strip().lower() in ("true", "1", "yes")
    )
    servername = _as_str(raw.get("servername")) or _as_str(raw.get("sni"))
    ws_opts = None
    if network == "ws":
        opts = raw.get("ws-opts")
        if isinstance(opts, dict):
            ws_opts = {}
            path = opts.get("path")
            if isinstance(path, str) and path.strip():
                ws_opts["path"] = path.strip()
            headers = opts.get("headers")
            if isinstance(headers, dict):
                for hk, hv in headers.items():
                    if str(hk).lower() == "host":
                        hv_s = _as_str(hv)
                        if hv_s:
                            ws_opts["headers"] = {"Host": hv_s}
                        break
            if not ws_opts:
                ws_opts = None
        if ws_opts is None:
            ws_opts = {}
            path = _as_str(raw.get("ws-path"))
            if path:
                ws_opts["path"] = path
            headers = raw.get("ws-headers")
            if isinstance(headers, dict):
                for hk, hv in headers.items():
                    if str(hk).lower() == "host":
                        hv_s = _as_str(hv)
                        if hv_s:
                            ws_opts["headers"] = {"Host": hv_s}
                        break
            if not ws_opts:
                ws_opts = None
    node = {
        "type": "vless",
        "server": server,
        "port": port,
        "uuid": uuid,
        "network": network,
        "tls": tls_flag,
    }
    if servername:
        node["servername"] = servername
    if ws_opts:
        node["ws_opts"] = ws_opts
    return node


def build_upstream_entry(node, name):
    """Build a mihomo upstream proxy dict using only fleet-supported keys."""
    typ = node["type"]
    out = {
        "type": typ,
        "name": name,
        "server": node["server"],
        "port": int(node["port"]),
    }
    if typ == "ss":
        out["cipher"] = node["cipher"]
        out["password"] = node["password"]
        out["udp"] = True
    elif typ == "trojan":
        out["password"] = node["password"]
        out["sni"] = node.get("sni") or node["server"]
        out["skip-cert-verify"] = True
        out["udp"] = True
    elif typ == "vless":
        out["uuid"] = node["uuid"]
        out["network"] = node["network"]
        out["tls"] = bool(node.get("tls"))
        out["udp"] = True
        out["skip-cert-verify"] = True
        if node.get("servername"):
            out["servername"] = node["servername"]
        if node.get("ws_opts"):
            out["ws-opts"] = copy.deepcopy(node["ws_opts"])
    else:
        raise ValueError(f"unsupported node type {typ!r}")
    return out


# ---------------------------------------------------------------------------
# Source body parsing
# ---------------------------------------------------------------------------

_PROTOCOL_PREFIXES = ("ss://", "trojan://", "vless://")


def _looks_like_yaml(text):
    return re.search(r"(?m)^\s*proxies\s*:", text) is not None


def _decode_subscription_base64(text):
    compact = re.sub(r"\s+", "", text)
    if len(compact) < 8:
        return None
    if not re.fullmatch(r"[A-Za-z0-9+/=_-]+", compact):
        return None
    decoded = _b64decode_text(compact)
    if not decoded:
        return None
    sample = decoded[:500]
    if not sample:
        return None
    printable = sum(ch.isprintable() or ch in "\r\n\t" for ch in sample)
    if printable < len(sample) * 0.9:
        return None
    return decoded


def parse_source_body(text, _depth=0):
    """Parse one source body.

    Returns (nodes, parsed_count, rejected_counter). `parsed_count` counts
    ss/trojan/vless entries encountered; `nodes` are normalized internal dicts.
    """
    nodes = []
    parsed = 0
    rejected = Counter()
    if not isinstance(text, str):
        return nodes, parsed, rejected
    body = text.strip()
    if not body:
        return nodes, parsed, rejected

    if _looks_like_yaml(body):
        try:
            doc = yaml.safe_load(body)
        except Exception:
            doc = None
        proxies = doc.get("proxies") if isinstance(doc, dict) else None
        if isinstance(proxies, list):
            for raw in proxies:
                if not isinstance(raw, dict):
                    continue
                typ = (_as_str(raw.get("type")) or "").lower()
                if typ not in ("ss", "trojan", "vless"):
                    continue
                parsed += 1
                try:
                    node = normalize_proxy_dict(raw)
                except Unsupported as exc:
                    rejected[str(exc)] += 1
                    continue
                nodes.append(node)
            return nodes, parsed, rejected

    lowered = body.lower()
    if not any(prefix in lowered for prefix in _PROTOCOL_PREFIXES) and _depth < 2:
        decoded = _decode_subscription_base64(body)
        if decoded is not None:
            return parse_source_body(decoded, _depth + 1)

    for line in body.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        low = stripped.lower()
        if not low.startswith(_PROTOCOL_PREFIXES):
            continue
        parsed += 1
        try:
            node = parse_uri_line(stripped)
        except Unsupported as exc:
            rejected[str(exc)] += 1
            continue
        if node is not None:
            nodes.append(node)
    return nodes, parsed, rejected


def dedupe_nodes(nodes):
    """Dedupe normalized nodes by (server, port), keeping first occurrence."""
    seen = set()
    out = []
    for node in nodes:
        key = (normalize_host(node["server"]), int(node["port"]))
        if key in seen:
            continue
        seen.add(key)
        out.append(node)
    return out


# ---------------------------------------------------------------------------
# Sources, fetch, template, exclusions
# ---------------------------------------------------------------------------


def load_sources(path):
    urls = []
    seen = set()
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if " #" in line:
                line = line.split(" #", 1)[0].strip()
            if not line:
                continue
            if not re.match(r"https?://", line, re.I):
                continue
            if line in seen:
                continue
            seen.add(line)
            urls.append(line)
    return urls


def fetch_source(url, timeout=FETCH_TIMEOUT, retries=1):
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Cache-Control": "no-cache",
    }
    last_error = "unknown error"
    for _attempt in range(retries + 1):
        try:
            request = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(request, timeout=timeout) as response:
                raw = response.read(FETCH_MAX_BYTES + 1)
                if len(raw) > FETCH_MAX_BYTES:
                    raw = raw[:FETCH_MAX_BYTES]
                return True, raw.decode("utf-8", "replace")
        except Exception as exc:
            last_error = f"{type(exc).__name__}"
    return False, last_error


def fetch_all(urls, timeout=FETCH_TIMEOUT):
    if not urls:
        return []
    workers = max(1, min(len(urls), 32))
    with ThreadPoolExecutor(max_workers=workers) as executor:
        return list(executor.map(lambda url: fetch_source(url, timeout), urls))


def load_template(template_path):
    """Load the template YAML and extract the first type: masque proxy."""
    with open(template_path, encoding="utf-8") as fh:
        doc = yaml.safe_load(fh)
    if not isinstance(doc, dict):
        raise ValueError("template is not a YAML mapping")
    proxies = doc.get("proxies")
    if not isinstance(proxies, list):
        raise ValueError("template has no proxies list")
    template = None
    names = set()
    for proxy in proxies:
        if not isinstance(proxy, dict):
            continue
        name = proxy.get("name")
        if isinstance(name, str):
            names.add(name)
        if template is None and str(proxy.get("type", "")).lower() == "masque":
            template = proxy
    if template is None:
        raise ValueError("template has no type: masque proxy")
    missing = [key for key in REQUIRED_TEMPLATE_KEYS if key not in template]
    if missing:
        raise ValueError(
            "masque template missing required keys: " + ", ".join(missing)
        )
    network = str(template.get("network", "")).strip().lower()
    if network != "h2":
        raise ValueError(f"masque template network {network!r} is unsupported (need h2)")
    return doc, template, names


def template_hostports(template_doc):
    out = set()
    for proxy in template_doc.get("proxies") or []:
        if not isinstance(proxy, dict):
            continue
        server = _as_str(proxy.get("server"))
        try:
            port = int(proxy.get("port"))
        except (TypeError, ValueError):
            continue
        if server and 1 <= port <= 65535:
            out.add((normalize_host(server), port))
    return out


def load_paths_ss_live(path):
    """Read ss:// / host:port lines from deploy/paths_ss_live.txt."""
    out = set()
    path = Path(path)
    if not path.exists():
        return out
    with open(path, encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            try:
                low = line.lower()
                if low.startswith(_PROTOCOL_PREFIXES):
                    node = parse_uri_line(line)
                    if node is not None:
                        out.add((normalize_host(node["server"]), int(node["port"])))
                else:
                    hp = parse_hostport(line)
                    if hp is not None:
                        out.add(hp)
            except Exception:
                continue
    return out


def load_candidate_hostports(path):
    """Read non-masque proxy host:port pairs from an existing candidates YAML."""
    out = set()
    path = Path(path)
    if not path.exists():
        return out
    try:
        with open(path, encoding="utf-8") as fh:
            doc = yaml.safe_load(fh)
    except Exception:
        return out
    if not isinstance(doc, dict):
        return out
    proxies = doc.get("proxies")
    if not isinstance(proxies, list):
        return out
    for proxy in proxies:
        if not isinstance(proxy, dict):
            continue
        if str(proxy.get("type", "")).lower() == "masque":
            continue
        server = _as_str(proxy.get("server"))
        try:
            port = int(proxy.get("port"))
        except (TypeError, ValueError):
            continue
        if server and 1 <= port <= 65535:
            out.add((normalize_host(server), port))
    return out


# ---------------------------------------------------------------------------
# TCP preflight and diverse selection
# ---------------------------------------------------------------------------


def tcp_probe(host, port, timeout=TCP_TIMEOUT):
    """Measure TCP connect time in milliseconds, or None when unreachable."""
    started = time.perf_counter()
    try:
        sock = socket.create_connection((str(host), int(port)), timeout=timeout)
    except OSError:
        return None
    try:
        sock.close()
    except OSError:
        pass
    latency_ms = (time.perf_counter() - started) * 1000.0
    return round(latency_ms, 1)


def subnet_key(host):
    """IPv4 /24 or IPv6 /48 network key; exact host key for domains."""
    text = normalize_host(host)
    try:
        addr = ipaddress.ip_address(text)
    except ValueError:
        return "host:" + text
    if addr.version == 4:
        return str(ipaddress.ip_network(f"{addr}/24", strict=False))
    return str(ipaddress.ip_network(f"{addr}/48", strict=False))


def _latency_sort_key(node):
    return (
        float(node.get("_latency_ms", 0.0)),
        normalize_host(node["server"]),
        int(node["port"]),
    )


def select_diverse(alive, limit):
    """Pick up to `limit` nodes sorted by latency with diversity caps.

    Initial pass enforces max 2 per exact host and max 2 per IPv4 /24 (IPv6
    /48); later passes relax caps only if the limit is not yet filled.
    """
    if limit <= 0 or not alive:
        return []
    ordered = sorted(alive, key=_latency_sort_key)
    picked = []
    picked_ids = set()
    per_host = Counter()
    per_subnet = Counter()

    for max_host, max_subnet in DIVERSITY_TIERS:
        if len(picked) >= limit:
            break
        for node in ordered:
            if len(picked) >= limit:
                break
            key = (normalize_host(node["server"]), int(node["port"]))
            if key in picked_ids:
                continue
            host = normalize_host(node["server"])
            sub = subnet_key(host)
            if max_host is not None and per_host[host] >= max_host:
                continue
            if max_subnet is not None and per_subnet[sub] >= max_subnet:
                continue
            per_host[host] += 1
            per_subnet[sub] += 1
            picked.append(node)
            picked_ids.add(key)

    picked.sort(key=_latency_sort_key)
    return picked


# ---------------------------------------------------------------------------
# MASQUE pair construction and output
# ---------------------------------------------------------------------------


def build_pairs(picked, template_masque, template_names):
    """Build interleaved [qfN, qwN] proxy dicts preserving template fields."""
    used_names = set(template_names or set())
    proxies = []
    idx = 0
    for node in picked:
        while True:
            upstream_name = f"qf{idx}"
            masque_name = f"qw{idx}"
            if upstream_name not in used_names and masque_name not in used_names:
                break
            idx += 1
        upstream = build_upstream_entry(node, upstream_name)
        masque = copy.deepcopy(template_masque)
        masque["name"] = masque_name
        masque["dialer-proxy"] = upstream_name
        used_names.add(upstream_name)
        used_names.add(masque_name)
        proxies.append(upstream)
        proxies.append(masque)
        idx += 1
    return proxies


def dump_candidates_yaml(proxies):
    return yaml.safe_dump(
        {"proxies": proxies},
        allow_unicode=True,
        sort_keys=False,
        default_flow_style=False,
        width=4096,
    )


def atomic_write_text(path, text):
    """Write text via temp file in same directory + os.replace."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        prefix="." + path.name + ".", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


# ---------------------------------------------------------------------------
# Self-test (no network, no file writes)
# ---------------------------------------------------------------------------


def run_self_test():
    checks = 0

    def check(condition, message):
        nonlocal checks
        if not condition:
            raise AssertionError(message)
        checks += 1

    uuid = "11111111-2222-3333-4444-555555555555"
    ss_user = base64.b64encode(b"chacha20-ietf-poly1305:secret").decode()

    node = parse_uri_line(f"ss://{ss_user}@1.2.3.4:8388#tag")
    check(
        node
        == {
            "type": "ss",
            "server": "1.2.3.4",
            "port": 8388,
            "cipher": "chacha20-ietf-poly1305",
            "password": "secret",
        },
        "ss SIP002 base64 userinfo",
    )

    node = parse_uri_line("ss://aes-256-gcm:p%40ss@[2001:db8::1]:443#v6")
    check(
        node
        == {
            "type": "ss",
            "server": "2001:db8::1",
            "port": 443,
            "cipher": "aes-256-gcm",
            "password": "p@ss",
        },
        "ss plain userinfo + bracketed IPv6",
    )

    legacy = base64.b64encode(b"aes-128-cfb:legacy@5.6.7.8:9000").decode()
    node = parse_uri_line(f"ss://{legacy}#legacy")
    check(
        node
        == {
            "type": "ss",
            "server": "5.6.7.8",
            "port": 9000,
            "cipher": "aes-128-cfb",
            "password": "legacy",
        },
        "ss legacy base64",
    )

    node = parse_uri_line("trojan://p%40ss@example.com:443?sni=cdn.example.com&type=tcp#t")
    check(
        node
        == {
            "type": "trojan",
            "server": "example.com",
            "port": 443,
            "password": "p@ss",
            "sni": "cdn.example.com",
        },
        "trojan parsing",
    )

    node = parse_uri_line(
        f"vless://{uuid}@example.org:8443?encryption=none&security=tls&type=tcp&sni=example.org#v"
    )
    check(
        node
        == {
            "type": "vless",
            "server": "example.org",
            "port": 8443,
            "uuid": uuid,
            "network": "tcp",
            "tls": True,
            "servername": "example.org",
        },
        "vless tcp tls parsing",
    )
    entry = build_upstream_entry(node, "qf0")
    check(
        entry
        == {
            "type": "vless",
            "name": "qf0",
            "server": "example.org",
            "port": 8443,
            "uuid": uuid,
            "network": "tcp",
            "tls": True,
            "udp": True,
            "skip-cert-verify": True,
            "servername": "example.org",
        },
        "vless upstream entry keys",
    )

    node = parse_uri_line(
        f"vless://{uuid}@ws.example.org:80?type=ws&security=none&path=%2Fws&host=cdn.example.org#w"
    )
    check(
        node
        == {
            "type": "vless",
            "server": "ws.example.org",
            "port": 80,
            "uuid": uuid,
            "network": "ws",
            "tls": False,
            "ws_opts": {"path": "/ws", "headers": {"Host": "cdn.example.org"}},
        },
        "vless ws parsing",
    )
    entry = build_upstream_entry(node, "qf1")
    check(
        entry.get("ws-opts") == {"path": "/ws", "headers": {"Host": "cdn.example.org"}}
        and entry.get("tls") is False
        and set(entry)
        == {
            "type",
            "name",
            "server",
            "port",
            "uuid",
            "network",
            "tls",
            "udp",
            "skip-cert-verify",
            "ws-opts",
        },
        "vless ws upstream entry keys",
    )

    ss_entry = build_upstream_entry(
        {
            "type": "ss",
            "server": "1.2.3.4",
            "port": 8388,
            "cipher": "aes-128-gcm",
            "password": "pw",
        },
        "qf2",
    )
    check(
        set(ss_entry)
        == {"type", "name", "server", "port", "cipher", "password", "udp"},
        "ss upstream entry keys",
    )
    trojan_entry = build_upstream_entry(
        {"type": "trojan", "server": "t.example.com", "port": 443, "password": "tp"},
        "qf3",
    )
    check(
        trojan_entry
        == {
            "type": "trojan",
            "name": "qf3",
            "server": "t.example.com",
            "port": 443,
            "password": "tp",
            "sni": "t.example.com",
            "skip-cert-verify": True,
            "udp": True,
        },
        "trojan upstream entry keys",
    )

    def b64(text):
        return base64.b64encode(text.encode()).decode()

    rejected_lines = [
        "ss://" + b64("2022-blake3-aes-128-gcm:key") + "@1.2.3.4:1080",
        "ss://" + b64("rc4-md5:pw") + "@1.2.3.4:1080",
        "ss://" + b64("none:pw") + "@1.2.3.4:1080",
        "ss://" + b64("aes-128-gcm:") + "@1.2.3.4:1080",
        "ss://"
        + b64("aes-128-gcm:pw")
        + "@1.2.3.4:1080/?plugin=obfs-local%3Bobfs%3Dhttp",
        f"vless://{uuid}@1.2.3.4:443?type=grpc&security=tls",
        f"vless://{uuid}@1.2.3.4:443?security=reality&pbk=abc",
        f"vless://{uuid}@1.2.3.4:443?flow=xtls-rprx-vision&security=tls",
        "vless://not-a-uuid@1.2.3.4:443?type=tcp",
        "vless://@1.2.3.4:443?type=tcp",
        f"vless://{uuid}@1.2.3.4:443?type=httpupgrade",
        "trojan://pw@example.com:443?type=ws",
        "trojan://@example.com:443",
        "trojan://pw@example.com",
        "ss://" + b64("aes-128-gcm:pw") + "@1.2.3.4:99999",
    ]
    for line in rejected_lines:
        try:
            parsed = parse_uri_line(line)
        except Unsupported:
            parsed = None
        check(parsed is None, f"expected rejection: {line[:48]}")

    # Mixed plain body: unsupported schemes/comments ignored, valid ones counted.
    plain_body = (
        "# comment\n"
        "vmess://eyJhZGQiOiIxLjIuMy40In0=\n"
        "hy2://pw@1.2.3.4:443\n"
        "ss://"
        + base64.b64encode(b"aes-128-gcm:pw").decode()
        + "@1.2.3.4:8388#a\n"
        "trojan://pw@t.example.com:443?sni=t.example.com#t\n"
        f"vless://{uuid}@v.example.com:443?security=tls&type=tcp&sni=v.example.com#v\n"
    )
    nodes, parsed_count, rejected = parse_source_body(plain_body)
    check(
        len(nodes) == 3 and parsed_count == 3 and sum(rejected.values()) == 0,
        "plain body parsing",
    )

    # Base64 subscription body (wrapped across lines).
    wrapped_b64 = "\n".join(
        base64.b64encode(plain_body.encode()).decode()[i : i + 64]
        for i in range(0, len(base64.b64encode(plain_body.encode()).decode()), 64)
    )
    nodes, parsed_count, rejected = parse_source_body(wrapped_b64)
    check(
        len(nodes) == 3 and parsed_count == 3,
        "base64 wrapped subscription parsing",
    )

    # YAML / Clash proxies list.
    yaml_body = yaml.safe_dump(
        {
            "proxies": [
                {
                    "name": "a",
                    "type": "ss",
                    "server": "1.1.1.1",
                    "port": 1111,
                    "cipher": "aes-128-gcm",
                    "password": "pw1",
                },
                {
                    "name": "b",
                    "type": "ss",
                    "server": "1.1.1.2",
                    "port": 1112,
                    "cipher": "rc4-md5",
                    "password": "pw",
                },
                {
                    "name": "c",
                    "type": "trojan",
                    "server": "t.example.com",
                    "port": 443,
                    "password": "tp",
                    "sni": "t.example.com",
                },
                {
                    "name": "d",
                    "type": "vless",
                    "server": "v.example.com",
                    "port": 443,
                    "uuid": uuid,
                    "network": "ws",
                    "tls": True,
                    "servername": "v.example.com",
                    "ws-opts": {
                        "path": "/ws",
                        "headers": {"Host": "cdn.example.com"},
                    },
                },
                {
                    "name": "e",
                    "type": "vless",
                    "server": "r.example.com",
                    "port": 443,
                    "uuid": uuid,
                    "network": "grpc",
                    "tls": True,
                },
                {"name": "f", "type": "vmess", "server": "x", "port": 1},
            ]
        },
        sort_keys=False,
    )
    nodes, parsed_count, rejected = parse_source_body(yaml_body)
    check(
        parsed_count == 5 and len(nodes) == 3 and sum(rejected.values()) == 2,
        "YAML proxies parsing/filtering",
    )
    by_type = {n["type"]: n for n in nodes}
    check(by_type["ss"]["port"] == 1111, "YAML ss kept")
    check(by_type["trojan"]["password"] == "tp", "YAML trojan kept")
    check(
        by_type["vless"]["ws_opts"]
        == {"path": "/ws", "headers": {"Host": "cdn.example.com"}},
        "YAML vless ws-opts kept",
    )
    check(
        build_upstream_entry(by_type["vless"], "qf9").get("ws-opts")
        == {"path": "/ws", "headers": {"Host": "cdn.example.com"}},
        "YAML vless ws-opts emitted",
    )

    # Dedupe by (server, port), first wins.
    dup_nodes = dedupe_nodes(
        [
            {"type": "ss", "server": "1.2.3.4", "port": 8388, "password": "first"},
            {"type": "ss", "server": "1.2.3.4", "port": 8388, "password": "second"},
            {"type": "trojan", "server": "5.6.7.8", "port": 443, "password": "x"},
        ]
    )
    check(
        len(dup_nodes) == 2 and dup_nodes[0]["password"] == "first",
        "dedupe by server/port keeps first",
    )

    # Diversity caps and relaxation.
    check(
        subnet_key("10.0.0.1") == "10.0.0.0/24"
        and subnet_key("10.0.0.200") == "10.0.0.0/24",
        "IPv4 /24 subnet key",
    )
    check(
        subnet_key("2001:db8:1::1") == subnet_key("2001:db8:1:ffff::9")
        and subnet_key("2001:db8:1::1") != subnet_key("2001:db8:2::1"),
        "IPv6 /48 subnet key",
    )
    alive = [
        {"server": "10.0.0.1", "port": 443, "type": "ss", "_latency_ms": 10},
        {"server": "10.0.0.2", "port": 443, "type": "ss", "_latency_ms": 20},
        {"server": "10.0.0.3", "port": 443, "type": "ss", "_latency_ms": 30},
        {"server": "20.0.0.1", "port": 443, "type": "ss", "_latency_ms": 40},
        {"server": "30.0.0.1", "port": 443, "type": "ss", "_latency_ms": 50},
        {"server": "30.0.0.1", "port": 8443, "type": "trojan", "_latency_ms": 60},
        {"server": "30.0.0.1", "port": 9443, "type": "trojan", "_latency_ms": 70},
    ]
    picked = select_diverse(alive, 4)
    picked_keys = [(n["server"], n["port"]) for n in picked]
    check(
        picked_keys
        == [("10.0.0.1", 443), ("10.0.0.2", 443), ("20.0.0.1", 443), ("30.0.0.1", 443)]
        and ("10.0.0.3", 443) not in picked_keys,
        "diversity: /24 cap 2 and host cap 2",
    )
    picked = select_diverse(alive, 6)
    check(len(picked) == 6, "diversity relaxation fills limit")
    latencies = [n["_latency_ms"] for n in picked]
    check(latencies == sorted(latencies), "diverse selection sorted by latency")
    v6_alive = [
        {"server": "2001:db8:1::1", "port": 443, "type": "ss", "_latency_ms": 1},
        {"server": "2001:db8:1::2", "port": 443, "type": "ss", "_latency_ms": 2},
        {"server": "2001:db8:1::3", "port": 443, "type": "ss", "_latency_ms": 3},
        {"server": "2001:db8:2::1", "port": 443, "type": "ss", "_latency_ms": 4},
    ]
    v6_picked = select_diverse(v6_alive, 3)
    check(
        [n["server"] for n in v6_picked] == ["2001:db8:1::1", "2001:db8:1::2", "2001:db8:2::1"],
        "diversity: IPv6 /48 cap 2",
    )

    # Template pair building: names, dialer-proxy, key preservation, collisions.
    template = {
        "name": "w0",
        "type": "masque",
        "server": "162.159.198.2",
        "port": 443,
        "network": "h2",
        "sni": "consumer-masque.cloudflareclient.com",
        "private-key": "priv",
        "public-key": "pub",
        "ip": "172.16.0.2/32",
        "ipv6": "2606:4700:110::1/128",
        "mtu": 1280,
        "udp": True,
        "handshake-timeout": 10,
        "dialer-proxy": "f0",
    }
    picked_nodes = [
        {
            "type": "ss",
            "server": "1.2.3.4",
            "port": 8388,
            "cipher": "aes-256-gcm",
            "password": "pw",
        },
        {"type": "trojan", "server": "t.example.com", "port": 443, "password": "tp"},
    ]
    pairs = build_pairs(picked_nodes, template, {"w0", "f0"})
    check(len(pairs) == 4, "pairs count")
    f0, w0, f1, w1 = pairs
    check(
        f0["name"] == "qf0"
        and w0["name"] == "qw0"
        and w0["dialer-proxy"] == "qf0"
        and f1["name"] == "qf1"
        and w1["name"] == "qw1"
        and w1["dialer-proxy"] == "qf1",
        "pair names and dialer-proxy",
    )
    check(
        w0["type"] == "masque"
        and w0["server"] == "162.159.198.2"
        and w0["port"] == 443
        and w0["network"] == "h2"
        and w0["private-key"] == "priv"
        and w0["public-key"] == "pub"
        and w0["ip"] == "172.16.0.2/32"
        and w0["ipv6"] == "2606:4700:110::1/128"
        and w0["mtu"] == 1280
        and w0["udp"] is True
        and w0["handshake-timeout"] == 10,
        "masque template fields preserved",
    )
    check(
        set(w0.keys()) == set(template.keys()),
        "masque template key set preserved",
    )
    collided = build_pairs(picked_nodes[:1], template, {"qf0", "qf1", "w0"})
    check(
        collided[0]["name"] == "qf2" and collided[1]["name"] == "qw2",
        "pair names avoid template collisions",
    )

    doc_text = dump_candidates_yaml(pairs)
    loaded = yaml.safe_load(doc_text)
    check(
        isinstance(loaded, dict)
        and list(loaded.keys()) == ["proxies"]
        and [p["name"] for p in loaded["proxies"]]
        == ["qf0", "qw0", "qf1", "qw1"],
        "candidate YAML round-trip names",
    )
    check(
        len({p["name"] for p in loaded["proxies"]}) == len(loaded["proxies"]),
        "candidate YAML unique names",
    )

    print(f"self-test: {checks} checks passed")
    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser():
    parser = argparse.ArgumentParser(
        description=(
            "Refresh MASQUE upstream fleet candidates from curated subscription "
            "sources (ss/trojan/vless -> mihomo proxies + MASQUE pairs)."
        )
    )
    parser.add_argument(
        "--sources",
        type=Path,
        default=DEFAULT_SOURCES,
        help=f"source URL list (default: {DEFAULT_SOURCES})",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_OUT,
        help=f"candidate YAML output path (default: {DEFAULT_OUT})",
    )
    parser.add_argument(
        "--template",
        type=Path,
        default=DEFAULT_TEMPLATE,
        help=f"live fleet YAML template (default: {DEFAULT_TEMPLATE})",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=250,
        help="maximum upstream+MASQUE pairs to emit (default: 250)",
    )
    parser.add_argument(
        "--max-latency-ms",
        type=float,
        default=2500.0,
        help="discard TCP probes slower than this many ms (default: 2500)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=160,
        help="concurrent TCP probe workers (default: 160)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="parse and probe but do not write the output file",
    )
    parser.add_argument(
        "--include-existing",
        action="store_true",
        help="do not exclude host:port present in template/paths_ss_live/candidates",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="run offline synthetic parser/selection tests and exit",
    )
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.self_test:
        try:
            return run_self_test()
        except AssertionError as exc:
            print(f"self-test FAILED: {exc}", file=sys.stderr)
            return 1

    if args.limit < 0:
        parser.error("--limit must be >= 0")
    if args.workers < 1:
        parser.error("--workers must be >= 1")
    if args.max_latency_ms < 0:
        parser.error("--max-latency-ms must be >= 0")

    template_path = Path(args.template)
    try:
        template_doc, template_masque, template_names = load_template(template_path)
    except Exception as exc:
        print(f"error: template {template_path}: {exc}", file=sys.stderr)
        return 1

    try:
        urls = load_sources(Path(args.sources))
    except Exception as exc:
        print(f"error: sources {args.sources}: {exc}", file=sys.stderr)
        return 1
    if not urls:
        print(f"error: no source URLs in {args.sources}", file=sys.stderr)
        return 1

    fetch_results = fetch_all(urls)
    sources_ok = sum(1 for ok, _ in fetch_results if ok)
    sources_fail = len(fetch_results) - sources_ok

    all_nodes = []
    parsed_total = 0
    rejected = Counter()
    for ok, text in fetch_results:
        if not ok:
            continue
        nodes, parsed_count, rejected_count = parse_source_body(text)
        all_nodes.extend(nodes)
        parsed_total += parsed_count
        rejected.update(rejected_count)

    unique_nodes = dedupe_nodes(all_nodes)

    exclusion = set()
    if not args.include_existing:
        exclusion |= template_hostports(template_doc)
        exclusion |= load_paths_ss_live(template_path.parent / "paths_ss_live.txt")
        exclusion |= load_candidate_hostports(Path(args.out))
    candidates = [
        node
        for node in unique_nodes
        if (normalize_host(node["server"]), int(node["port"])) not in exclusion
    ]
    excluded_count = len(unique_nodes) - len(candidates)

    if candidates:
        workers = max(1, min(args.workers, len(candidates)))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            latencies = list(
                executor.map(
                    lambda node: tcp_probe(
                        node["server"], int(node["port"]), TCP_TIMEOUT
                    ),
                    candidates,
                )
            )
    else:
        latencies = []

    alive = []
    for node, latency_ms in zip(candidates, latencies):
        if latency_ms is None or latency_ms > args.max_latency_ms:
            continue
        item = dict(node)
        item["_latency_ms"] = latency_ms
        alive.append(item)
    alive.sort(key=_latency_sort_key)

    picked = select_diverse(alive, args.limit) if alive else []
    picked_by_type = Counter(node["type"] for node in picked)

    latency_display = (
        int(args.max_latency_ms)
        if float(args.max_latency_ms).is_integer()
        else args.max_latency_ms
    )
    print(f"sources: ok={sources_ok} fail={sources_fail} total={len(urls)}")
    print(
        f"parsed: {parsed_total} rejected={sum(rejected.values())} "
        f"supported_unique={len(unique_nodes)}"
    )
    if rejected:
        top = ", ".join(
            f"{reason}={count}" for reason, count in rejected.most_common(3)
        )
        print(f"rejected_reasons: {top}")
    if args.include_existing:
        print("excluded_existing: 0 (--include-existing)")
    else:
        print(f"excluded_existing: {excluded_count}")
    print(
        f"probed: {len(candidates)} alive={len(alive)} "
        f"(tcp_timeout={TCP_TIMEOUT}s, max_latency_ms={latency_display})"
    )
    print(
        "picked: "
        f"{len(picked)} "
        + " ".join(
            f"{typ}={picked_by_type.get(typ, 0)}" for typ in ("ss", "trojan", "vless")
        )
    )

    if not alive or not picked:
        print(
            "refusing to write empty candidates; existing output preserved"
            if not args.dry_run
            else "refusing: no alive candidates",
            file=sys.stderr,
        )
        return 2

    try:
        proxies = build_pairs(picked, template_masque, template_names)
        text = dump_candidates_yaml(proxies)
    except Exception as exc:
        print(f"error: build candidates: {exc}", file=sys.stderr)
        return 1

    output_path = Path(args.out)
    if args.dry_run:
        print(
            f"output: {output_path} (dry-run: not written, "
            f"pairs={len(proxies) // 2}, proxies={len(proxies)})"
        )
        return 0

    try:
        atomic_write_text(output_path, text)
    except Exception as exc:
        print(f"error: write {output_path}: {exc}", file=sys.stderr)
        return 1
    print(
        f"output: {output_path} "
        f"(pairs={len(proxies) // 2}, proxies={len(proxies)})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
