#!/usr/bin/env python3
"""Persistent, allow-listed task broker and Pi worker."""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import http.server
import ipaddress
import json
import os
import pathlib
import re
import secrets
import shlex
import signal
import sqlite3
import stat
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
STATE_DIR = pathlib.Path(os.environ.get("TASK_DISPATCHER_STATE_DIR", pathlib.Path.home() / ".local/state/task-dispatcher"))
MANIFEST_PATH = pathlib.Path(os.environ.get("TASK_DISPATCHER_MANIFEST", "/etc/task-dispatcher/tasks.json"))
DEFAULT_DB = pathlib.Path(os.environ.get("TASK_DISPATCHER_DB", STATE_DIR / "state.sqlite3"))
DEFAULT_OUTBOX = pathlib.Path(os.environ.get("TASK_DISPATCHER_OUTBOX", STATE_DIR / "outbox"))
DOTNET = os.environ.get("TASK_DISPATCHER_DOTNET", "dotnet")
PI = pathlib.Path(os.environ.get("TASK_DISPATCHER_PI_BIN", pathlib.Path.home() / ".local/bin/pi"))
PI_PROVIDER = os.environ.get("TASK_DISPATCHER_PI_PROVIDER", "tuzi")
PI_MODEL = os.environ.get("TASK_DISPATCHER_PI_MODEL", "gpt-6.1-terra")
PI_THINKING = os.environ.get("TASK_DISPATCHER_PI_THINKING", "off")
WORKTREE = pathlib.Path(os.environ.get("TASK_DISPATCHER_WORKTREE", "."))
CALLBACK_GRACE_SECONDS = int(os.environ.get("TASK_DISPATCHER_CALLBACK_GRACE_SECONDS", "300"))

COMMANDS = {}
BATCHES = {}
SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs(
 id TEXT PRIMARY KEY,
 kind TEXT NOT NULL,
 project TEXT NOT NULL,
 source_sha TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('pending','running','done','failed','stalled')),
 attempts INTEGER NOT NULL DEFAULT 0,
 attempt_id TEXT,
 started_at TEXT,
 updated_at TEXT NOT NULL,
 exit_code INTEGER,
 pi_exit_code INTEGER,
 summary TEXT NOT NULL DEFAULT '',
 lease_seconds INTEGER NOT NULL,
 max_attempts INTEGER NOT NULL,
 result_hash TEXT,
 claim_after TEXT
);
"""


class StaleAttempt(ValueError):
    """A callback no longer belongs to the current attempt."""


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _private_dir(path: pathlib.Path) -> pathlib.Path:
    path = pathlib.Path(path)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path, 0o700)
    if stat.S_IMODE(path.stat().st_mode) & 0o077:
        raise ValueError("state directory must be private (0700)")
    return path


def read_token(path):
    p = pathlib.Path(path)
    st = p.stat()
    if not p.is_file() or st.st_mode & 0o077:
        raise ValueError("token file must be private (0600)")
    token = p.read_text().strip()
    if len(token) < 40:
        raise ValueError("token too short")
    return token


def db_open(path):
    p = pathlib.Path(path)
    _private_dir(p.parent)
    db = sqlite3.connect(p, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.executescript(SCHEMA)
    # Migrate databases created by the initial pilot without dropping durable state.
    columns = {r[1] for r in db.execute("PRAGMA table_info(jobs)")}
    if "claim_after" not in columns:
        db.execute("ALTER TABLE jobs ADD COLUMN claim_after TEXT")
    db.execute("CREATE INDEX IF NOT EXISTS jobs_order ON jobs(status,claim_after,id)")
    os.chmod(p, 0o600)
    return db


def load_manifest(path=MANIFEST_PATH):
    global COMMANDS, BATCHES
    data = json.loads(pathlib.Path(path).read_text())
    if not isinstance(data, dict) or data.get("version") != 1:
        raise ValueError("bad task manifest")
    source_sha = str(data.get("source_sha", ""))
    if not re.fullmatch(r"[0-9a-f]{12,40}", source_sha):
        raise ValueError("bad source SHA")
    commands = data.get("commands")
    tasks = data.get("tasks")
    if not isinstance(commands, dict) or not isinstance(tasks, list) or not tasks:
        raise ValueError("manifest needs commands and tasks")
    checked = {}
    for name, argv in commands.items():
        if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", name) or not isinstance(argv, list) or not argv:
            raise ValueError("invalid command definition")
        if any(not isinstance(arg, str) or "\\x00" in arg for arg in argv) or len(argv) > 128 or any(len(arg) > 4096 for arg in argv):
            raise ValueError("command arguments must be bounded strings without NUL")
        checked[name] = argv
    out = []
    task_map = {}
    for task in tasks:
        if not isinstance(task, dict):
            raise ValueError("invalid task")
        task_id, command_id = task.get("id"), task.get("command")
        if not isinstance(task_id, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,96}", task_id):
            raise ValueError("invalid task id")
        if command_id not in checked or task_id in task_map:
            raise ValueError("unknown command or duplicate task id")
        kind = task.get("kind", "command")
        lease, attempts = int(task.get("lease_seconds", 900)), int(task.get("max_attempts", 2))
        if not 30 <= lease <= 86400 or not 1 <= attempts <= 10:
            raise ValueError("lease/attempt limit out of range")
        task_map[task_id] = (kind, command_id)
        out.append((task_id, kind, command_id, source_sha, lease, attempts))
    COMMANDS, BATCHES = checked, task_map
    return out


def enqueue(db, manifest_path=MANIFEST_PATH):
    rows = load_manifest(manifest_path)
    existing = db.execute("SELECT DISTINCT source_sha FROM jobs").fetchall()
    if existing and any(r["source_sha"] != rows[0][3] for r in existing):
        raise ValueError("database belongs to another source SHA; use a new run database")
    stamp = now()
    n = 0
    for r in rows:
        n += db.execute(
            "INSERT OR IGNORE INTO jobs(id,kind,project,source_sha,status,updated_at,lease_seconds,max_attempts) VALUES(?,?,?,?,'pending',?,?,?)",
            (*r[:4], stamp, *r[4:]),
        ).rowcount
    return n


def _recover_expired_in_transaction(db, grace_seconds=CALLBACK_GRACE_SECONDS):
    stamp = now()
    recovery_until = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=grace_seconds)).isoformat(timespec="seconds")
    for r in db.execute("SELECT * FROM jobs WHERE status='running'").fetchall():
        if not r["started_at"]:
            continue
        if time.time() - dt.datetime.fromisoformat(r["started_at"]).timestamp() <= r["lease_seconds"]:
            continue
        state = "pending" if r["attempts"] < r["max_attempts"] else "stalled"
        claim_after = recovery_until if state == "pending" else None
        summary = "worker lease expired; awaiting late callback" if state == "pending" else "worker lease expired"
        db.execute(
            "UPDATE jobs SET status=?,claim_after=?,updated_at=?,summary=? WHERE id=? AND status='running' AND attempt_id=?",
            (state, claim_after, stamp, summary, r["id"], r["attempt_id"]),
        )


def expire(db, grace_seconds=CALLBACK_GRACE_SECONDS):
    """Recover expired leases while retaining the attempt for a late outbox callback."""
    db.execute("BEGIN IMMEDIATE")
    try:
        _recover_expired_in_transaction(db, grace_seconds)
        db.execute("COMMIT")
    except Exception:
        db.execute("ROLLBACK")
        raise


def claim(db, worker, grace_seconds=CALLBACK_GRACE_SECONDS):
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", worker):
        raise ValueError("bad worker")
    db.execute("BEGIN IMMEDIATE")
    try:
        _recover_expired_in_transaction(db, grace_seconds)
        stamp = now()
        r = db.execute(
            "SELECT * FROM jobs WHERE status='pending' AND (claim_after IS NULL OR claim_after<=?) ORDER BY id LIMIT 1",
            (stamp,),
        ).fetchone()
        if r is None:
            db.execute("COMMIT")
            return None
        aid = secrets.token_hex(16)
        db.execute(
            "UPDATE jobs SET status='running',attempts=attempts+1,attempt_id=?,started_at=?,updated_at=?,summary=?,claim_after=NULL WHERE id=?",
            (aid, stamp, stamp, "claimed by " + worker, r["id"]),
        )
        db.execute("COMMIT")
        return {"id": r["id"], "attempt_id": aid, "kind": r["kind"], "project": r["project"], "source_sha": r["source_sha"]}
    except Exception:
        db.execute("ROLLBACK")
        raise


def _result_hash(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def finish(db, data):
    if not isinstance(data, dict) or set(data) != {"id", "attempt_id", "exit_code", "pi_exit_code", "summary"}:
        raise ValueError("bad schema")
    if (
        data["id"] not in BATCHES
        or not re.fullmatch(r"[a-f0-9]{32}", str(data["attempt_id"]))
        or type(data["exit_code"]) is not int
        or type(data["pi_exit_code"]) is not int
        or not isinstance(data["summary"], str)
        or len(data["summary"]) > 2000
    ):
        raise ValueError("bad result")
    db.execute("BEGIN IMMEDIATE")
    try:
        r = db.execute("SELECT * FROM jobs WHERE id=?", (data["id"],)).fetchone()
        if r is None:
            raise ValueError("unknown batch")
        h = _result_hash(data)
        if r["status"] in ("done", "failed") and r["attempt_id"] == data["attempt_id"]:
            same = r["result_hash"] == h
            db.execute("COMMIT")
            return same
        if r["status"] not in ("running", "pending", "stalled") or r["attempt_id"] != data["attempt_id"]:
            raise StaleAttempt("stale attempt")
        ok = data["exit_code"] == 0 and data["pi_exit_code"] == 0
        if ok:
            state, claim_after = "done", None
        elif r["attempts"] < r["max_attempts"]:
            state, claim_after = "pending", now()
        else:
            state, claim_after = "failed", None
        updated = db.execute(
            "UPDATE jobs SET status=?,claim_after=?,updated_at=?,exit_code=?,pi_exit_code=?,summary=?,result_hash=? WHERE id=? AND attempt_id=? AND status IN ('running','pending','stalled')",
            (state, claim_after, now(), data["exit_code"], data["pi_exit_code"], data["summary"], h, data["id"], data["attempt_id"]),
        )
        if updated.rowcount != 1:
            raise StaleAttempt("stale attempt")
        db.execute("COMMIT")
        return True
    except Exception:
        db.execute("ROLLBACK")
        raise


def retry_failed(db, batch_id):
    if batch_id not in BATCHES:
        raise ValueError("unknown batch")
    db.execute("BEGIN IMMEDIATE")
    try:
        r = db.execute("SELECT status,attempts FROM jobs WHERE id=?", (batch_id,)).fetchone()
        if r is None or r["status"] != "failed":
            raise ValueError("only failed jobs can be explicitly retried")
        db.execute(
            "UPDATE jobs SET status='pending',attempt_id=NULL,claim_after=NULL,max_attempts=attempts+1,updated_at=?,result_hash=NULL WHERE id=?",
            (now(), batch_id),
        )
        db.execute("COMMIT")
        return r["attempts"] + 1
    except Exception:
        db.execute("ROLLBACK")
        raise


def command_for(job):
    if job["id"] not in BATCHES or BATCHES[job["id"]] != (job["kind"], job["project"]):
        raise ValueError("task is not in the trusted manifest")
    template = COMMANDS[job["project"]]
    command = [os.path.expandvars(part) for part in template]
    if any(re.search(r"\$\{[A-Za-z_][A-Za-z0-9_]*\}", part) for part in command):
        raise ValueError("command references an unset environment variable")
    return command


def _sanitize_summary(text):
    text = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~-]+", r"\1[redacted]", text)
    text = re.sub(r"(?i)(token(?:=|:|\s+))[A-Za-z0-9._~-]{20,}", r"\1[redacted]", text)
    return text[-1800:]


def _write_execution_script(command, script, result_path, output_path):
    result_tmp = str(result_path) + ".tmp.$$"
    content = "#!/bin/sh\nset +e\n"
    content += f"{shlex.join(command)} > {shlex.quote(str(output_path))} 2>&1\n"
    content += "rc=$?\n"
    content += f"printf '{{\"exit_code\":%s}}\\n' \"$rc\" > {shlex.quote(result_tmp)}\n"
    content += f"mv -f {shlex.quote(result_tmp)} {shlex.quote(str(result_path))}\n"
    content += "exit \"$rc\"\n"
    script.write_text(content)
    script.chmod(0o700)


def _kill_process_group(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def run_pi(job, timeout, worktree):
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=worktree, capture_output=True, text=True, check=True).stdout.strip()
    expected = job["source_sha"]
    if not (head == expected or head.startswith(expected)):
        raise ValueError("worktree source SHA mismatch")
    dirty = subprocess.run(["git", "status", "--porcelain=v1"], cwd=worktree, capture_output=True, text=True, check=True).stdout
    if dirty:
        raise ValueError("worktree not clean at claimed SHA")
    command = command_for(job)
    with tempfile.TemporaryDirectory(prefix="task-dispatcher-") as tmp:
        temp = pathlib.Path(tmp)
        script = temp / "run-reviewed-command.sh"
        result_path = temp / "result.json"
        output_path = temp / "command.out"
        _write_execution_script(command, script, result_path, output_path)
        prompt = (
            f"Task {job['id']}. Using Bash, run exactly once: {script}. "
            "Do not edit, stage, commit, push, access live services/databases, or run any other command. "
            "The wrapper records the real command exit code in result.json; do not infer success from prose."
        )
        process = subprocess.Popen(
            [
                str(PI),
                "--provider",
                PI_PROVIDER,
                "--model",
                PI_MODEL,
                "--thinking",
                PI_THINKING,
                "--print",
                "--no-session",
                "--no-mcp",
                "--no-extensions",
                "--tools",
                "bash",
                prompt,
            ],
            cwd=worktree,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        try:
            pi_output, _ = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_process_group(process)
            process.communicate()
            raise
        if not result_path.is_file():
            raise ValueError("Pi did not produce machine-readable command evidence")
        evidence = json.loads(result_path.read_text())
        if type(evidence.get("exit_code")) is not int:
            raise ValueError("invalid command evidence")
        command_output = output_path.read_text(errors="replace") if output_path.exists() else ""
        summary = _sanitize_summary(command_output or pi_output or "Pi returned no command output")
        return {"exit_code": evidence["exit_code"], "pi_exit_code": process.returncode, "summary": summary}


def _outbox_file(outbox, payload):
    return pathlib.Path(outbox) / f"{payload['attempt_id']}.json"


def persist_outbox(outbox, payload):
    outbox = _private_dir(pathlib.Path(outbox))
    target = _outbox_file(outbox, payload)
    fd, temp_name = tempfile.mkstemp(prefix=".result-", dir=outbox)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
            f.write("\n")
        os.chmod(temp_name, 0o600)
        os.replace(temp_name, target)
    finally:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
    return target


def post_result(url, token, payload):
    req = urllib.request.Request(
        url.rstrip("/") + "/v1/result",
        data=json.dumps(payload, separators=(",", ":")).encode(),
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            body = json.load(response)
            return "accepted" if response.status in (200, 202) and body.get("accepted") is True else "rejected"
    except urllib.error.HTTPError as error:
        if error.code in (400, 409):
            return "rejected"
        return "retry"
    except (urllib.error.URLError, TimeoutError, OSError):
        return "retry"


def drain_outbox(outbox, url, token):
    outbox = _private_dir(pathlib.Path(outbox))
    rejected = outbox / "rejected"
    rejected.mkdir(mode=0o700, exist_ok=True)
    for path in sorted(outbox.glob("*.json")):
        try:
            payload = json.loads(path.read_text())
            result = post_result(url, token, payload)
        except (OSError, ValueError, json.JSONDecodeError):
            result = "rejected"
        if result == "accepted":
            path.unlink(missing_ok=True)
        elif result == "rejected":
            os.replace(path, rejected / path.name)
        else:
            return False
    return not any(outbox.glob("*.json"))


def _claim(url, token, worker):
    req = urllib.request.Request(url.rstrip("/") + "/v1/claim", headers={"Authorization": "Bearer " + token, "X-Worker": worker})
    with urllib.request.urlopen(req, timeout=20) as response:
        return json.load(response)["job"]


def worker(a):
    load_manifest(a.manifest)
    token = read_token(a.token_file)
    outbox = _private_dir(pathlib.Path(a.outbox_dir))
    base = a.url.rstrip("/")
    while True:
        if not drain_outbox(outbox, base, token):
            if a.once:
                return 75
            time.sleep(a.poll)
            continue
        try:
            job = _claim(base, token, a.worker)
        except Exception as error:
            print("claim failed:", type(error).__name__, flush=True)
            if a.once:
                return 75
            time.sleep(a.poll)
            continue
        if not job:
            if a.once:
                return 0
            time.sleep(a.poll)
            continue
        try:
            if job["source_sha"] != a.source_sha:
                raise ValueError("manifest source SHA mismatch")
            result = run_pi(job, a.pi_timeout, pathlib.Path(a.worktree))
        except subprocess.TimeoutExpired:
            result = {"exit_code": 124, "pi_exit_code": 124, "summary": "Pi timeout"}
        except Exception as error:
            result = {"exit_code": 125, "pi_exit_code": 0, "summary": "worker validation error: " + type(error).__name__}
        payload = {"id": job["id"], "attempt_id": job["attempt_id"], **result}
        persist_outbox(outbox, payload)
        if a.once:
            return 0 if drain_outbox(outbox, base, token) else 75


class H(http.server.BaseHTTPRequestHandler):
    dbpath = token = peer = None
    callback_grace = CALLBACK_GRACE_SECONDS

    def log_message(self, *args):
        pass

    def version_string(self):
        return "TaskDispatcher"

    def auth(self):
        return secrets.compare_digest(self.headers.get("Authorization", ""), "Bearer " + self.token) and (
            self.peer is None or self.client_address[0] == self.peer
        )

    def reply(self, status, data):
        body = json.dumps(data, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != "/v1/claim":
            self.send_error(404)
            return
        if not self.auth():
            self.send_error(401)
            return
        try:
            db = db_open(self.dbpath)
            try:
                job = claim(db, self.headers.get("X-Worker", "grok-bot"), self.callback_grace)
            finally:
                db.close()
            self.reply(200, {"job": job})
        except Exception:
            self.send_error(400)

    def do_POST(self):
        if self.path != "/v1/result":
            self.send_error(404)
            return
        if not self.auth():
            self.send_error(401)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 1 <= length <= 8192:
                raise ValueError()
            db = db_open(self.dbpath)
            try:
                accepted = finish(db, json.loads(self.rfile.read(length)))
            finally:
                db.close()
            self.reply(202 if accepted else 409, {"accepted": accepted})
        except StaleAttempt:
            self.reply(409, {"accepted": False, "stale": True})
        except Exception:
            self.send_error(400)


def serve(a):
    ip = ipaddress.ip_address(a.listen)
    if ip not in ipaddress.ip_network("100.64.0.0/10"):
        raise SystemExit("broker must bind a Tailscale IPv4 address")
    if ipaddress.ip_address(a.peer) not in ipaddress.ip_network("100.64.0.0/10"):
        raise SystemExit("peer must be on Tailscale IPv4")
    H.dbpath = a.db
    H.token = read_token(a.token_file)
    H.peer = a.peer
    H.callback_grace = a.callback_grace
    db = db_open(a.db)
    try:
        expire(db, a.callback_grace)
        enqueue(db, a.manifest)
    finally:
        db.close()
    http.server.ThreadingHTTPServer((a.listen, a.port), H).serve_forever()


def main():
    p = argparse.ArgumentParser(description="Persistent allow-listed task dispatcher")
    p.add_argument("--db", default=str(DEFAULT_DB))
    p.add_argument("--manifest", default=str(MANIFEST_PATH))
    q = p.add_subparsers(dest="action", required=True)
    q.add_parser("enqueue")
    q.add_parser("status")
    token = q.add_parser("init-token")
    token.add_argument("--token-file", required=True)
    retry = q.add_parser("retry")
    retry.add_argument("batch_id")
    serve_parser = q.add_parser("serve")
    serve_parser.add_argument("--listen", default=os.environ.get("TASK_DISPATCHER_LISTEN"), required=not bool(os.environ.get("TASK_DISPATCHER_LISTEN")))
    serve_parser.add_argument("--port", type=int, default=int(os.environ.get("TASK_DISPATCHER_PORT", "18948")))
    serve_parser.add_argument("--token-file", default=os.environ.get("TASK_DISPATCHER_TOKEN_FILE"), required=not bool(os.environ.get("TASK_DISPATCHER_TOKEN_FILE")))
    serve_parser.add_argument("--peer", default=os.environ.get("TASK_DISPATCHER_WORKER_PEER"), required=not bool(os.environ.get("TASK_DISPATCHER_WORKER_PEER")))
    serve_parser.add_argument("--callback-grace", type=int, default=CALLBACK_GRACE_SECONDS)
    worker_parser = q.add_parser("worker")
    worker_parser.add_argument("--url", default=os.environ.get("TASK_DISPATCHER_BROKER_URL"), required=not bool(os.environ.get("TASK_DISPATCHER_BROKER_URL")))
    worker_parser.add_argument("--token-file", default=os.environ.get("TASK_DISPATCHER_TOKEN_FILE"), required=not bool(os.environ.get("TASK_DISPATCHER_TOKEN_FILE")))
    worker_parser.add_argument("--outbox-dir", default=str(DEFAULT_OUTBOX))
    worker_parser.add_argument("--worker", default=os.environ.get("TASK_DISPATCHER_WORKER_ID", "worker"))
    worker_parser.add_argument("--poll", type=int, default=int(os.environ.get("TASK_DISPATCHER_POLL_SECONDS", "15")))
    worker_parser.add_argument("--pi-timeout", type=int, default=int(os.environ.get("TASK_DISPATCHER_TASK_TIMEOUT_SECONDS", "900")))
    worker_parser.add_argument("--source-sha", default=os.environ.get("TASK_DISPATCHER_SOURCE_SHA"), required=not bool(os.environ.get("TASK_DISPATCHER_SOURCE_SHA")))
    worker_parser.add_argument("--worktree", default=os.environ.get("TASK_DISPATCHER_WORKTREE", str(WORKTREE)))
    worker_parser.add_argument("--once", action="store_true")
    a = p.parse_args()
    if a.action == "init-token":
        f = pathlib.Path(a.token_file)
        _private_dir(f.parent)
        fd = os.open(f, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as handle:
            handle.write(secrets.token_urlsafe(48) + "\n")
        print("token created; value not displayed")
        return 0
    load_manifest(a.manifest)
    if a.action == "worker":
        return worker(a)
    db = db_open(a.db)
    try:
        if a.action == "enqueue":
            print("enqueued", enqueue(db, a.manifest))
        elif a.action == "retry":
            print("retry attempt", retry_failed(db, a.batch_id))
        elif a.action == "status":
            for row in db.execute("SELECT id,status,attempts,exit_code,summary FROM jobs ORDER BY id"):
                print(json.dumps(dict(row), ensure_ascii=False))
    finally:
        db.close()
    if a.action == "serve":
        serve(a)
    return 0


if __name__ == "__main__":
    raise SystemExit(main() or 0)
