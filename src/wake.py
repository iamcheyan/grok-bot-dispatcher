"""Self-contained on-demand webhook wake trigger with SSRF guards and cooldown."""
from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import json
import os
import re
import secrets
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

_CGNAT = ipaddress.ip_network("100.64.0.0/10")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f\u2028\u2029]+")
_PONG_LATENCY_RE = re.compile(r"in\s+([0-9]+(?:\.[0-9]+)?)\s*(ms|s)\b", re.IGNORECASE)
_MESSAGE_MAX = 200
_WAKE_COOLDOWN = 15.0
_PROBE_TIMEOUT_SEC = 3

_LOCK = threading.Lock()
_LAST_WAKE_MONO = 0.0
_LAST_WAKE_WALL = 0


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _is_public_ip(raw_ip: str) -> bool:
    try:
        ip = ipaddress.ip_address(raw_ip)
    except ValueError:
        return False
    if ip.version == 4 and ip in _CGNAT:
        return False
    return bool(
        ip.is_global
        and not ip.is_private
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_multicast
        and not ip.is_reserved
    )


def validate_webhook_url(url, *, resolve_dns: bool = False):
    if not isinstance(url, str):
        return None, "invalid_url"
    url = url.strip()
    if not url or len(url) > 2048:
        return None, "invalid_url"
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        return None, "https_required"
    host = parsed.hostname.lower().rstrip(".")
    if host in ("localhost", "ip6-localhost") or host.endswith((".local", ".internal", ".localhost", ".ts.net")):
        return None, "private_host_blocked"
    try:
        ipaddress.ip_address(host)
        if not _is_public_ip(host):
            return None, "private_host_blocked"
    except ValueError:
        if "." not in host:
            return None, "invalid_url"
    if resolve_dns:
        try:
            infos = socket.getaddrinfo(host, parsed.port or 443, type=socket.SOCK_STREAM)
        except OSError:
            return None, "dns_failed"
        addrs = {info[4][0] for info in infos if info and info[4]}
        if not addrs or not all(_is_public_ip(addr) for addr in addrs):
            return None, "private_host_blocked"
    return url, None


def _normalize_secret(raw) -> str:
    if not isinstance(raw, str):
        return ""
    s = raw.strip()
    if s.lower().startswith("authorization:"):
        s = s.split(":", 1)[1].strip()
    if s.lower().startswith("bearer "):
        s = s[7:].strip()
    return s


def load_config():
    env_url = (os.environ.get("SVC_GROK_WAKE_URL") or "").strip()
    env_secret = (os.environ.get("SVC_GROK_WAKE_SECRET") or "").strip()
    if env_url:
        valid, err = validate_webhook_url(env_url)
        if not err:
            return {"url": valid, "secret": _normalize_secret(env_secret)}
    cfg_path = (os.environ.get("SVC_DASHBOARD_GROK_WAKE_CONFIG") or "").strip()
    if not cfg_path:
        return None
    try:
        with open(cfg_path, encoding="utf-8") as handle:
            data = json.loads(handle.read(16384))
        if not isinstance(data, dict):
            return None
        valid, err = validate_webhook_url(data.get("url"))
        if err:
            return None
        return {"url": valid, "secret": _normalize_secret(data.get("secret") or "")}
    except (OSError, ValueError, TypeError):
        return None


def is_configured() -> bool:
    return load_config() is not None


def clean_message(message) -> str | None:
    """Short one-line plain-text intro for the wake payload."""
    if not isinstance(message, str):
        return None
    text = _CONTROL_RE.sub(" ", message)
    text = " ".join(text.split())[:_MESSAGE_MAX].strip()
    return text or None


def format_task_message(task_id: str, task_type: str, title: str) -> str:
    return clean_message(f"task {task_id} | {task_type} | {title}") or f"task {task_id}"


def sign_standard_webhook(secret: str, webhook_id: str, timestamp: str, payload_text: str) -> str:
    """Sign payload per Standard Webhooks spec (v1,base64(HMAC-SHA256))."""
    raw_key = secret[6:] if secret.startswith("whsec_") else secret
    try:
        key = base64.b64decode(raw_key)
    except Exception:
        key = raw_key.encode("utf-8")
    signed = f"{webhook_id}.{timestamp}.{payload_text}".encode("utf-8")
    sig = base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode("ascii")
    return f"v1,{sig}"


def probe_peer(peer: str | None = None) -> dict:
    """Check whether the worker peer answers a Tailscale ping."""
    target = peer or os.environ.get("TASK_DISPATCHER_WAKE_PEER") or os.environ.get("TASK_DISPATCHER_WORKER_PEER") or "grok-bot"
    checked = int(time.time())
    try:
        proc = subprocess.run(
            ["tailscale", "ping", "-c", "1", f"--timeout={_PROBE_TIMEOUT_SEC}s", target],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_PROBE_TIMEOUT_SEC + 3,
        )
    except FileNotFoundError:
        return {"awake": None, "latency_ms": None, "checked_at": checked}
    except (subprocess.TimeoutExpired, OSError):
        return {"awake": False, "latency_ms": None, "checked_at": checked}
    combined = (proc.stdout or "") + "\n" + (proc.stderr or "")
    if proc.returncode == 0 and "pong from" in combined.lower():
        latency = None
        match = _PONG_LATENCY_RE.search(combined)
        if match:
            val = float(match.group(1))
            latency = round(val * 1000.0 if match.group(2).lower() == "s" else val, 1)
        return {"awake": True, "latency_ms": latency, "checked_at": checked}
    return {"awake": False, "latency_ms": None, "checked_at": checked}


def cooldown_remaining() -> int:
    with _LOCK:
        if not _LAST_WAKE_MONO:
            return 0
        rem = _WAKE_COOLDOWN - (time.monotonic() - _LAST_WAKE_MONO)
        return max(0, int(round(rem))) if rem > 0 else 0


def trigger(*, reason: str = "task", message: str | None = None, force: bool = False, peer: str | None = None):
    """Send an on-demand wake webhook if the peer is asleep (unless force=True)."""
    global _LAST_WAKE_MONO, _LAST_WAKE_WALL
    cfg = load_config()
    if not cfg:
        return 400, {"ok": False, "code": "not_configured"}
    if not force:
        probe = probe_peer(peer)
        if probe.get("awake") is True:
            return 200, {
                "ok": True,
                "already_online": True,
                "woke": False,
                "latency_ms": probe.get("latency_ms"),
            }
        if probe.get("awake") is None:
            return 503, {"ok": False, "code": "probe_unavailable"}
    url, err = validate_webhook_url(cfg["url"], resolve_dns=True)
    if err:
        return 400, {"ok": False, "code": err}
    now_mono = time.monotonic()
    with _LOCK:
        if _LAST_WAKE_MONO and (now_mono - _LAST_WAKE_MONO) < _WAKE_COOLDOWN:
            rem = max(1, int(round(_WAKE_COOLDOWN - (now_mono - _LAST_WAKE_MONO))))
            return 429, {"ok": False, "code": "cooldown", "retry_after": rem}
        _LAST_WAKE_MONO = now_mono
    webhook_id = "msg_" + secrets.token_hex(12)
    ts = str(int(time.time()))
    intro = clean_message(message) or clean_message(f"wake | {reason}") or "wake"
    payload_text = json.dumps(
        {
            "event": "svc_dashboard.wake",
            "source": "pve",
            "reason": str(reason)[:32],
            "timestamp": int(ts),
            "message": intro,
        },
        separators=(",", ":"),
        ensure_ascii=False,
    )
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "task-dispatcher-wake/1.0",
    }
    cred = cfg.get("secret") or ""
    if cred.startswith("whsec_"):
        headers["webhook-id"] = webhook_id
        headers["webhook-timestamp"] = ts
        headers["webhook-signature"] = sign_standard_webhook(cred, webhook_id, ts, payload_text)
    elif cred:
        headers["Authorization"] = f"Bearer {cred}"
    req = urllib.request.Request(url, data=payload_text.encode("utf-8"), headers=headers, method="POST")
    opener = urllib.request.build_opener(_NoRedirect())
    try:
        with opener.open(req, timeout=10) as resp:
            http_status = resp.status
            resp.read(4096)
    except urllib.error.HTTPError as exc:
        return 502, {"ok": False, "code": "webhook_http_error", "http_status": exc.code}
    except (OSError, ValueError):
        return 502, {"ok": False, "code": "webhook_unreachable"}
    if not (200 <= http_status < 300):
        return 502, {"ok": False, "code": "webhook_http_error", "http_status": http_status}
    with _LOCK:
        _LAST_WAKE_WALL = int(time.time())
    return 200, {"ok": True, "already_online": False, "woke": True, "http_status": http_status, "woke_at": _LAST_WAKE_WALL}


def maybe_wake_for_task(
    worker_online: bool,
    task_id: str,
    task_type: str,
    title: str,
    *,
    peer: str | None = None,
    async_send: bool = True,
) -> str:
    """Trigger an on-demand wake when a task is queued and no worker is online."""
    if worker_online:
        return "worker_online"
    if not is_configured():
        return "not_configured"
    if cooldown_remaining() > 0:
        return "cooldown"
    msg = format_task_message(task_id, task_type, title)
    if async_send:
        threading.Thread(
            target=trigger,
            kwargs={"reason": "task", "message": msg, "peer": peer},
            daemon=True,
        ).start()
        return "triggered"
    code, res = trigger(reason="task", message=msg, peer=peer)
    if code == 200 and res.get("already_online"):
        return "already_online"
    if code == 200 and res.get("woke"):
        return "woke"
    if code == 429:
        return "cooldown"
    return res.get("code") or "failed"
