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
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

_SRC_DIR = str(pathlib.Path(__file__).resolve().parent)
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
import wake  # noqa: E402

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

PROMPT_MAX_CHARS = 8000
PROMPT_TOOLS_KNOWN = {"read", "bash", "edit", "write"}
PROMPT_TOOLS_ALLOWED = {t for t in os.environ.get("TASK_DISPATCHER_PROMPT_TOOLS", "read").split(",") if t in PROMPT_TOOLS_KNOWN}
PROGRESS_ROOT = pathlib.Path(os.environ.get("TASK_DISPATCHER_PROGRESS_ROOT", pathlib.Path.home() / "development")).resolve()
WORKER_ONLINE_SECONDS = 90

COMMANDS = {}
BATCHES = {}
SOURCE_SHA = None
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
CREATE TABLE IF NOT EXISTS workers(
 id TEXT PRIMARY KEY,
 last_seen TEXT NOT NULL
);
"""
MIGRATIONS = (
    ("origin", "TEXT NOT NULL DEFAULT 'manifest'"),
    ("task_type", "TEXT NOT NULL DEFAULT 'command'"),
    ("title", "TEXT NOT NULL DEFAULT ''"),
    ("prompt", "TEXT"),
    ("tools", "TEXT"),
    ("workdir", "TEXT"),
    ("depends_on", "TEXT"),
    ("require_verdict", "INTEGER NOT NULL DEFAULT 0"),
    ("verdict", "TEXT"),
    ("artifacts", "TEXT"),
    ("progress_file", "TEXT"),
    ("progress_item", "TEXT"),
    ("created_at", "TEXT"),
)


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
    for name, ddl in MIGRATIONS:
        if name not in columns:
            db.execute(f"ALTER TABLE jobs ADD COLUMN {name} {ddl}")
    db.execute("CREATE INDEX IF NOT EXISTS jobs_order ON jobs(status,claim_after,id)")
    os.chmod(p, 0o600)
    return db


def load_manifest(path=MANIFEST_PATH):
    global COMMANDS, BATCHES, SOURCE_SHA
    data = json.loads(pathlib.Path(path).read_text())
    if not isinstance(data, dict) or data.get("version") != 1:
        raise ValueError("bad task manifest")
    source_sha = str(data.get("source_sha", ""))
    if not re.fullmatch(r"[0-9a-f]{12,40}", source_sha):
        raise ValueError("bad source SHA")
    commands = data.get("commands")
    tasks = data.get("tasks")
    if not isinstance(commands, dict) or not isinstance(tasks, list):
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
    COMMANDS, BATCHES, SOURCE_SHA = checked, task_map, source_sha
    return out


def enqueue(db, manifest_path=MANIFEST_PATH):
    rows = load_manifest(manifest_path)
    if not rows:
        return 0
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


def _deps_satisfied(db, raw_deps) -> bool:
    if not raw_deps:
        return True
    try:
        deps = json.loads(raw_deps)
    except (ValueError, TypeError):
        return False
    if not deps:
        return True
    placeholders = ",".join("?" for _ in deps)
    rows = db.execute(f"SELECT id,status FROM jobs WHERE id IN ({placeholders})", deps).fetchall()
    done_ids = {r["id"] for r in rows if r["status"] == "done"}
    return all(dep in done_ids for dep in deps)


def _select_ready_pending(db, stamp):
    rows = db.execute(
        "SELECT * FROM jobs WHERE status='pending' AND (claim_after IS NULL OR claim_after<=?) ORDER BY id",
        (stamp,),
    ).fetchall()
    for r in rows:
        if _deps_satisfied(db, r["depends_on"]):
            return r
    return None


def claim(db, worker, grace_seconds=CALLBACK_GRACE_SECONDS):
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", worker):
        raise ValueError("bad worker")
    db.execute("BEGIN IMMEDIATE")
    try:
        _recover_expired_in_transaction(db, grace_seconds)
        stamp = now()
        db.execute("INSERT OR REPLACE INTO workers(id,last_seen) VALUES(?,?)", (worker, stamp))
        r = _select_ready_pending(db, stamp)
        if r is None:
            db.execute("COMMIT")
            return None
        aid = secrets.token_hex(16)
        db.execute(
            "UPDATE jobs SET status='running',attempts=attempts+1,attempt_id=?,started_at=?,updated_at=?,summary=?,claim_after=NULL WHERE id=?",
            (aid, stamp, stamp, "claimed by " + worker, r["id"]),
        )
        db.execute("COMMIT")
        if r["progress_file"] and r["progress_item"]:
            _safe_sync_progress(db, r["progress_file"], r["progress_item"])
        return {
            "id": r["id"], "attempt_id": aid, "kind": r["kind"], "project": r["project"], "source_sha": r["source_sha"],
            "origin": r["origin"], "task_type": r["task_type"], "prompt": r["prompt"], "tools": r["tools"],
            "workdir": r["workdir"], "require_verdict": bool(r["require_verdict"]), "title": r["title"],
        }
    except Exception:
        db.execute("ROLLBACK")
        raise


def _result_hash(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


_RESULT_REQUIRED = {"id", "attempt_id", "exit_code", "pi_exit_code", "summary"}
_RESULT_ALLOWED = _RESULT_REQUIRED | {"verdict", "artifacts"}


def finish(db, data):
    if not isinstance(data, dict) or not _RESULT_REQUIRED.issubset(data) or not set(data).issubset(_RESULT_ALLOWED):
        raise ValueError("bad schema")
    verdict = data.get("verdict")
    if verdict is not None and verdict not in ("passed", "blocked", "failed"):
        raise ValueError("bad verdict")
    artifacts = data.get("artifacts")
    if artifacts is not None:
        if not isinstance(artifacts, list) or len(artifacts) > 32 or any(not isinstance(x, str) or len(x) > 512 for x in artifacts):
            raise ValueError("bad artifacts")
    if (
        not isinstance(data["id"], str)
        or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,96}", data["id"])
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
        ok = data["exit_code"] == 0 and data["pi_exit_code"] == 0 and (verdict in (None, "passed"))
        if ok and r["require_verdict"] and verdict != "passed":
            ok = False
            verdict = verdict or "failed"
        if ok:
            state, claim_after = "done", None
        elif verdict == "blocked":
            state, claim_after = "failed", None
        elif r["attempts"] < r["max_attempts"]:
            state, claim_after = "pending", now()
        else:
            state, claim_after = "failed", None
        artifacts_json = json.dumps(artifacts, ensure_ascii=False) if artifacts is not None else None
        updated = db.execute(
            "UPDATE jobs SET status=?,claim_after=?,updated_at=?,exit_code=?,pi_exit_code=?,summary=?,verdict=?,artifacts=?,result_hash=? WHERE id=? AND attempt_id=? AND status IN ('running','pending','stalled')",
            (state, claim_after, now(), data["exit_code"], data["pi_exit_code"], data["summary"], verdict, artifacts_json, h, data["id"], data["attempt_id"]),
        )
        if updated.rowcount != 1:
            raise StaleAttempt("stale attempt")
        db.execute("COMMIT")
        if r["progress_file"] and r["progress_item"]:
            _safe_sync_progress(db, r["progress_file"], r["progress_item"])
        return True
    except Exception:
        db.execute("ROLLBACK")
        raise


def retry_failed(db, batch_id):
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


def _clean_line(text, limit):
    return " ".join(re.sub(r"[\x00-\x1f\x7f]+", " ", str(text)).split())[:limit]


def _validate_progress_file(raw) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip() or "\x00" in raw:
        raise ValueError("invalid progress_file")
    p = pathlib.Path(raw).expanduser().resolve()
    if p.suffix != ".json" or not p.is_relative_to(PROGRESS_ROOT):
        raise ValueError("progress_file must be a .json file under PROGRESS_ROOT")
    return str(p)


def sync_progress_file(db, progress_file: str, progress_item: str) -> bool:
    """Deterministically recompute and atomically update one item in a project-progress.json file."""
    path = pathlib.Path(progress_file)
    if not path.is_file():
        return False
    rows = db.execute(
        "SELECT status,verdict FROM jobs WHERE progress_file=? AND progress_item=?",
        (progress_file, progress_item),
    ).fetchall()
    if not rows:
        return False
    total = len(rows)
    done_cnt = sum(1 for r in rows if r["status"] == "done")
    has_blocked = any(r["status"] == "failed" and r["verdict"] == "blocked" for r in rows)
    has_failed = any(r["status"] in ("failed", "stalled") and r["verdict"] != "blocked" for r in rows)
    has_running = any(r["status"] == "running" for r in rows)
    progress = int(round(100 * done_cnt / total))
    if done_cnt == total:
        new_status, progress = "done", 100
    elif has_blocked:
        new_status = "blocked"
    elif has_failed:
        new_status = "blocked"
    elif has_running or done_cnt > 0:
        new_status = "in_progress"
    else:
        new_status = "planned"
    data = json.loads(path.read_text(encoding="utf-8"))
    changed = False
    for proj in data.get("projects", []):
        for phase in proj.get("phases", []):
            for item in phase.get("items", []):
                if item.get("id") == progress_item:
                    item["progress"] = progress
                    item["status"] = new_status
                    changed = True
    if not changed:
        return False
    data["updatedAt"] = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    fd, tmp_name = tempfile.mkstemp(prefix=".progress-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
        os.replace(tmp_name, path)
    finally:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
    return True


def _safe_sync_progress(db, progress_file: str, progress_item: str):
    try:
        sync_progress_file(db, progress_file, progress_item)
    except Exception:
        pass


def submit(db, spec):
    """Create an API task. Command tasks reference a manifest command by name only."""
    if SOURCE_SHA is None:
        raise ValueError("manifest not loaded")
    if not isinstance(spec, dict):
        raise ValueError("task spec must be an object")
    task_type = spec.get("type", "command")
    if task_type not in ("command", "prompt"):
        raise ValueError("type must be command or prompt")
    lease = spec.get("lease_seconds", 900)
    attempts = spec.get("max_attempts", 1)
    if type(lease) is not int or type(attempts) is not int or not 30 <= lease <= 86400 or not 1 <= attempts <= 10:
        raise ValueError("lease/attempt limit out of range")
    custom_id = spec.get("id")
    if custom_id is not None:
        if not isinstance(custom_id, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,96}", custom_id):
            raise ValueError("invalid task id")
    raw_deps = spec.get("depends_on")
    depends_on = None
    if raw_deps is not None:
        if (
            not isinstance(raw_deps, list)
            or len(raw_deps) > 16
            or any(not isinstance(d, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,96}", d) for d in raw_deps)
        ):
            raise ValueError("invalid depends_on")
        if custom_id and custom_id in raw_deps:
            raise ValueError("task cannot depend on itself")
        if raw_deps:
            depends_on = json.dumps(list(dict.fromkeys(raw_deps)))
    require_verdict = bool(spec.get("require_verdict", False))
    progress_file = _validate_progress_file(spec.get("progress_file"))
    progress_item = spec.get("progress_item")
    if progress_item is not None:
        if not isinstance(progress_item, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,96}", progress_item):
            raise ValueError("invalid progress_item")
    prompt = tools = workdir = None
    if task_type == "command":
        project = spec.get("command")
        if not isinstance(project, str) or project not in COMMANDS:
            raise ValueError("unknown command")
        default_title = project
    else:
        prompt = spec.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > PROMPT_MAX_CHARS or "\x00" in prompt:
            raise ValueError("prompt must be 1-%d characters" % PROMPT_MAX_CHARS)
        requested = spec.get("tools", ["read"])
        if not isinstance(requested, list) or not requested or any(t not in PROMPT_TOOLS_KNOWN for t in requested):
            raise ValueError("tools must be a non-empty list of: " + ", ".join(sorted(PROMPT_TOOLS_KNOWN)))
        tools = ",".join(sorted(set(requested)))
        raw_wd = spec.get("workdir")
        if raw_wd is not None:
            if not isinstance(raw_wd, str) or not re.fullmatch(r"[a-zA-Z0-9_./-]{1,128}", raw_wd) or raw_wd.startswith("/") or ".." in pathlib.PurePosixPath(raw_wd).parts:
                raise ValueError("workdir must be a safe relative path")
            workdir = raw_wd
        project = "prompt"
        default_title = prompt
    title = _clean_line(spec.get("title") or default_title, 120)
    if not title:
        raise ValueError("empty title")
    stamp = now()
    candidates = [custom_id] if custom_id else [
        "t" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(3) for _ in range(5)
    ]
    for task_id in candidates:
        try:
            db.execute(
                "INSERT INTO jobs(id,kind,project,source_sha,status,updated_at,lease_seconds,max_attempts,origin,task_type,title,prompt,tools,workdir,depends_on,require_verdict,progress_file,progress_item,created_at)"
                " VALUES(?,?,?,?,'pending',?,?,?,'api',?,?,?,?,?,?,?,?,?,?)",
                (task_id, task_type, project, SOURCE_SHA, stamp, lease, attempts, task_type, title, prompt, tools, workdir, depends_on, int(require_verdict), progress_file, progress_item, stamp),
            )
            return task_id
        except sqlite3.IntegrityError:
            if custom_id:
                raise ValueError("duplicate task id: " + custom_id)
            continue
    raise ValueError("could not allocate task id")


def submit_plan(db, plan):
    """Submit a sequential or DAG plan of tasks. Existing done/pending/running IDs are skipped."""
    if not isinstance(plan, dict) or plan.get("version") != 1 or not isinstance(plan.get("tasks"), list) or not plan["tasks"]:
        raise ValueError("plan must have version=1 and a non-empty tasks list")
    sequential = bool(plan.get("sequential", True))
    defaults = {
        k: plan[k]
        for k in ("type", "workdir", "tools", "lease_seconds", "max_attempts", "require_verdict", "progress_file")
        if k in plan
    }
    defaults.setdefault("type", "prompt")
    submitted, skipped = [], []
    prev_id = None
    for raw in plan["tasks"]:
        if not isinstance(raw, dict):
            raise ValueError("plan task must be an object")
        spec = {**defaults, **raw}
        if sequential and "depends_on" not in raw and prev_id:
            spec["depends_on"] = [prev_id]
        tid = spec.get("id")
        if tid:
            existing = db.execute("SELECT status FROM jobs WHERE id=?", (tid,)).fetchone()
            if existing is not None:
                skipped.append({"id": tid, "status": existing["status"]})
                prev_id = tid
                continue
        new_id = submit(db, spec)
        submitted.append(new_id)
        prev_id = new_id
    return {"submitted": submitted, "skipped": skipped}


def cancel(db, task_id):
    """Cancel a task that has not been claimed. Running work is not interrupted."""
    db.execute("BEGIN IMMEDIATE")
    try:
        r = db.execute("SELECT status FROM jobs WHERE id=?", (task_id,)).fetchone()
        if r is None:
            raise ValueError("unknown task")
        if r["status"] != "pending":
            raise ValueError("only pending tasks can be cancelled")
        db.execute(
            "UPDATE jobs SET status='failed',max_attempts=attempts,claim_after=NULL,updated_at=?,summary='cancelled' WHERE id=?",
            (now(), task_id),
        )
        db.execute("COMMIT")
    except Exception:
        db.execute("ROLLBACK")
        raise


_PUBLIC = ("id", "kind", "task_type", "origin", "title", "status", "verdict", "attempts", "exit_code", "pi_exit_code", "summary",
           "created_at", "started_at", "updated_at", "lease_seconds", "max_attempts")


def task_view(row, detail=False):
    out = {k: row[k] for k in _PUBLIC}
    if row["depends_on"]:
        out["depends_on"] = json.loads(row["depends_on"])
    if row["require_verdict"]:
        out["require_verdict"] = True
    if row["artifacts"]:
        out["artifacts"] = json.loads(row["artifacts"])
    if row["progress_item"]:
        out["progress_item"] = row["progress_item"]
    if row["task_type"] == "command":
        out["command"] = row["project"]
    else:
        out["tools"] = row["tools"]
        if row["workdir"]:
            out["workdir"] = row["workdir"]
        if detail:
            out["prompt"] = row["prompt"]
    return out


def list_tasks(db, status=None, limit=50):
    limit = max(1, min(int(limit), 500))
    if status:
        rows = db.execute("SELECT * FROM jobs WHERE status=? ORDER BY COALESCE(created_at,updated_at) DESC,id DESC LIMIT ?", (status, limit)).fetchall()
    else:
        rows = db.execute("SELECT * FROM jobs ORDER BY COALESCE(created_at,updated_at) DESC,id DESC LIMIT ?", (limit,)).fetchall()
    return [task_view(r) for r in rows]


def get_task(db, task_id):
    r = db.execute("SELECT * FROM jobs WHERE id=?", (task_id,)).fetchone()
    return task_view(r, detail=True) if r else None


def worker_status(db):
    out = []
    for r in db.execute("SELECT id,last_seen FROM workers ORDER BY id"):
        age = time.time() - dt.datetime.fromisoformat(r["last_seen"]).timestamp()
        out.append({"id": r["id"], "last_seen": r["last_seen"], "online": age <= WORKER_ONLINE_SECONDS})
    pending = db.execute("SELECT COUNT(*) FROM jobs WHERE status='pending'").fetchone()[0]
    running = db.execute("SELECT COUNT(*) FROM jobs WHERE status='running'").fetchone()[0]
    return {"workers": out, "pending": pending, "running": running}


def any_worker_online(db) -> bool:
    return any(w["online"] for w in worker_status(db)["workers"])


def command_for(job):
    if job.get("origin") == "api":
        if job.get("task_type") != "command" or job["project"] not in COMMANDS:
            raise ValueError("task is not an allowlisted command")
        return _expand(COMMANDS[job["project"]])
    if job["id"] not in BATCHES or BATCHES[job["id"]] != (job["kind"], job["project"]):
        raise ValueError("task is not in the trusted manifest")
    return _expand(COMMANDS[job["project"]])


def _expand(template):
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


def _resolve_prompt_dir(root: pathlib.Path, workdir: str | None) -> pathlib.Path:
    base = root.resolve()
    if not workdir:
        return base
    target = (base / workdir).resolve()
    if not target.is_relative_to(base) or not target.is_dir():
        raise ValueError("invalid prompt workdir")
    return target


def _parse_verdict_file(path: pathlib.Path, pi_rc: int, pi_output: str):
    if not path.is_file():
        return {
            "exit_code": 1,
            "pi_exit_code": pi_rc,
            "verdict": "failed",
            "summary": _sanitize_summary("missing verdict.json; " + (pi_output or "no output")),
        }
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("not an object")
        verdict = data.get("verdict")
        if verdict not in ("passed", "blocked", "failed"):
            raise ValueError("bad verdict")
        artifacts = data.get("artifacts")
        if artifacts is not None:
            if not isinstance(artifacts, list):
                artifacts = None
            else:
                artifacts = [str(x)[:512] for x in artifacts[:32]]
        summary = _sanitize_summary(str(data.get("summary") or pi_output or verdict))
    except (OSError, ValueError, TypeError) as error:
        return {
            "exit_code": 1,
            "pi_exit_code": pi_rc,
            "verdict": "failed",
            "summary": _sanitize_summary(f"invalid verdict.json ({type(error).__name__}); " + (pi_output or "")),
        }
    exit_code = 0 if (verdict == "passed" and pi_rc == 0) else (2 if verdict == "blocked" else 1)
    out = {"exit_code": exit_code, "pi_exit_code": pi_rc, "verdict": verdict, "summary": summary}
    if artifacts is not None:
        out["artifacts"] = artifacts
    return out


def _run_prompt(job, timeout, worktree):
    """Run a free-form prompt task. When require_verdict is set, Pi must write verdict.json."""
    if job.get("origin") != "api":
        raise ValueError("prompt tasks come only from the API")
    tools = [t for t in (job.get("tools") or "read").split(",") if t]
    if not tools or any(t not in PROMPT_TOOLS_ALLOWED for t in tools):
        raise ValueError("prompt tools not permitted on this worker")
    prompt = job.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip():
        raise ValueError("empty prompt")
    cwd = _resolve_prompt_dir(pathlib.Path(worktree), job.get("workdir"))
    require_verdict = bool(job.get("require_verdict"))
    with tempfile.TemporaryDirectory(prefix="task-dispatcher-verdict-") as tmp:
        verdict_path = pathlib.Path(tmp) / "verdict.json"
        full_prompt = f"Task {job['id']}. {prompt}"
        if require_verdict:
            full_prompt += (
                f"\n\nMANDATORY RECEIPT: Before finishing, write a valid JSON file to {verdict_path} with keys "
                '{"verdict": "passed" | "blocked" | "failed", "summary": "<one short paragraph>", '
                '"artifacts": ["<report path or commit SHA>"]}. '
                'Use "passed" ONLY if every acceptance criterion is verified with evidence; '
                'use "blocked" if a prerequisite or environment blocker prevents completion; '
                'use "failed" if checks fail. Only "passed" marks the task done.'
            )
        process = subprocess.Popen(
            [str(PI), "--provider", PI_PROVIDER, "--model", PI_MODEL, "--thinking", PI_THINKING, "--print", "--no-session",
             "--no-mcp", "--no-extensions", "--tools", ",".join(tools), full_prompt],
            cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True,
        )
        try:
            output, _ = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_process_group(process)
            process.communicate()
            raise
        if require_verdict:
            return _parse_verdict_file(verdict_path, process.returncode, output)
        return {"exit_code": process.returncode, "pi_exit_code": process.returncode,
                "summary": _sanitize_summary(output or "Pi returned no output")}


def run_pi(job, timeout, worktree):
    if job.get("task_type") == "prompt":
        return _run_prompt(job, timeout, worktree)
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
            stdin=subprocess.DEVNULL,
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


def next_pending_task(db):
    r = _select_ready_pending(db, now())
    return {"id": r["id"], "task_type": r["task_type"], "title": r["title"]} if r else None


def running_task(db):
    r = db.execute("SELECT id,task_type,title FROM jobs WHERE status='running' ORDER BY started_at LIMIT 1").fetchone()
    return dict(r) if r else None


def has_running_task(db) -> bool:
    return running_task(db) is not None


def build_remote_worker_cmd(broker_url, source_sha, remote_dir, remote_worktree, *, worker_id="grok-bot", pi_timeout=None, detached=True):
    pi_timeout = int(pi_timeout or os.environ.get("TASK_DISPATCHER_TASK_TIMEOUT_SECONDS", "3600"))
    pi_bin = os.environ.get("TASK_DISPATCHER_REMOTE_PI_BIN", "$HOME/.local/bin/pi")
    provider = os.environ.get("TASK_DISPATCHER_PI_PROVIDER", "magpie")
    model = os.environ.get("TASK_DISPATCHER_PI_MODEL", "group/default")
    thinking = os.environ.get("TASK_DISPATCHER_PI_THINKING", "off")
    prompt_tools = os.environ.get("TASK_DISPATCHER_PROMPT_TOOLS", "read")
    env_part = (
        f"TASK_DISPATCHER_PI_BIN={pi_bin} "
        f"TASK_DISPATCHER_PI_PROVIDER={shlex.quote(provider)} "
        f"TASK_DISPATCHER_PI_MODEL={shlex.quote(model)} "
        f"TASK_DISPATCHER_PI_THINKING={shlex.quote(thinking)} "
        f"TASK_DISPATCHER_PROMPT_TOOLS={shlex.quote(prompt_tools)}"
    )
    args = [
        "python3", "app/src/task_dispatcher.py",
        "--manifest", "tasks.json",
        "--db", "/tmp/task-dispatcher-worker-unused.sqlite3",
        "worker",
        "--url", broker_url,
        "--token-file", "worker.token",
        "--outbox-dir", "outbox",
        "--worker", worker_id,
        "--source-sha", source_sha,
        "--worktree", remote_worktree,
        "--pi-timeout", str(pi_timeout),
        "--once",
    ]
    cmd = f"{env_part} {shlex.join(args)}"
    if detached:
        return f"cd {remote_dir} && nohup env {cmd} >> worker.log 2>&1 </dev/null &"
    return f"cd {remote_dir} && {cmd}"


class WebhookDispatcher:
    """pve-side scheduler (Plan A): trigger the wake webhook directly so the remote agent runs worker --once inside its active tool call."""

    def __init__(self, dbpath, *, callback_grace=CALLBACK_GRACE_SECONDS, launch_cooldown=20.0):
        self.dbpath = dbpath
        self.callback_grace = callback_grace
        self.launch_cooldown = launch_cooldown
        self._last_launch_mono = 0.0
        self._event = threading.Event()
        self._stop = threading.Event()
        self._thread = None

    def notify(self):
        self._event.set()

    def start(self):
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, name="webhook-dispatcher", daemon=True)
        self._thread.start()
        self.notify()

    def stop(self):
        self._stop.set()
        self._event.set()

    def dispatch_once(self) -> bool:
        if self._last_launch_mono and (time.monotonic() - self._last_launch_mono) < self.launch_cooldown:
            return False
        if not wake.is_configured():
            return False
        db = db_open(self.dbpath)
        try:
            expire(db, self.callback_grace)
            if has_running_task(db):
                return False
            task = next_pending_task(db)
        finally:
            db.close()
        if not task:
            return False
        msg = wake.format_task_message(task["id"], task["task_type"], task["title"])
        code, res = wake.trigger(reason="task", message=msg, force=True)
        if code == 200 and res.get("woke"):
            self._last_launch_mono = time.monotonic()
            return True
        return False

    def _loop(self):
        while not self._stop.is_set():
            self._event.wait(timeout=20.0)
            self._event.clear()
            if not self._stop.is_set():
                self.dispatch_once()


class SshDispatcher:
    """pve-side scheduler: wake sleeping peer on demand, wait online, and launch detached remote worker --once over Tailscale SSH."""

    def __init__(
        self,
        dbpath,
        peer,
        ssh_target,
        remote_cmd,
        *,
        wake_enabled=True,
        callback_grace=CALLBACK_GRACE_SECONDS,
        wait_timeout=90,
        poll_interval=5,
        ssh_timeout=30,
        launch_cooldown=15.0,
    ):
        self.dbpath = dbpath
        self.peer = peer
        self.ssh_target = ssh_target
        self.remote_cmd = remote_cmd
        self.wake_enabled = wake_enabled
        self.callback_grace = callback_grace
        self.wait_timeout = wait_timeout
        self.poll_interval = poll_interval
        self.ssh_timeout = ssh_timeout
        self.launch_cooldown = launch_cooldown
        self._last_launch_mono = 0.0
        self._event = threading.Event()
        self._stop = threading.Event()
        self._thread = None

    def notify(self):
        self._event.set()

    def start(self):
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, name="ssh-dispatcher", daemon=True)
        self._thread.start()
        self.notify()

    def stop(self):
        self._stop.set()
        self._event.set()

    def _ensure_online(self, task) -> bool:
        probe = wake.probe_peer(self.peer)
        if probe.get("awake") is True:
            return True
        if not self.wake_enabled or not wake.is_configured():
            return False
        msg = wake.format_task_message(task["id"], task["task_type"], task["title"])
        code, res = wake.trigger(reason="task", message=msg, peer=self.peer)
        if code == 200 and res.get("already_online"):
            return True
        if code not in (200, 429):
            return False
        deadline = time.monotonic() + self.wait_timeout
        while time.monotonic() < deadline and not self._stop.is_set():
            time.sleep(self.poll_interval)
            if wake.probe_peer(self.peer).get("awake") is True:
                return True
        return False

    def dispatch_once(self) -> bool:
        db = db_open(self.dbpath)
        try:
            expire(db, self.callback_grace)
            active = running_task(db)
            task = None if active else next_pending_task(db)
        finally:
            db.close()
        if active:
            if self.wake_enabled and wake.is_configured():
                probe = wake.probe_peer(self.peer)
                if probe.get("awake") is False:
                    msg = wake.clean_message(f"keepalive | {active['id']} | {active['title']}")
                    wake.trigger(reason="keepalive", message=msg, peer=self.peer)
            return False
        if self._last_launch_mono and (time.monotonic() - self._last_launch_mono) < self.launch_cooldown:
            return False
        if not task:
            return False
        if not self._ensure_online(task):
            return False
        try:
            proc = subprocess.run(
                ["tailscale", "ssh", self.ssh_target, self.remote_cmd],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=self.ssh_timeout,
            )
            if proc.returncode == 0:
                self._last_launch_mono = time.monotonic()
                return True
            return False
        except (subprocess.TimeoutExpired, OSError):
            return False

    def _loop(self):
        while not self._stop.is_set():
            self._event.wait(timeout=15.0)
            self._event.clear()
            if not self._stop.is_set():
                self.dispatch_once()


class H(http.server.BaseHTTPRequestHandler):
    dbpath = token = peer = None
    callback_grace = CALLBACK_GRACE_SECONDS
    dispatcher = None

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

    submit_token = None
    submit_peers = ()
    wake_enabled = True

    def auth_submit(self):
        return bool(self.submit_token) and secrets.compare_digest(
            self.headers.get("Authorization", ""), "Bearer " + self.submit_token
        ) and self.client_address[0] in self.submit_peers

    def _db(self):
        return db_open(self.dbpath)

    def _body(self, limit=16384):
        length = int(self.headers.get("Content-Length", "0"))
        if not 1 <= length <= limit:
            raise ValueError("bad length")
        return json.loads(self.rfile.read(length))

    def do_GET(self):
        path, _, query = self.path.partition("?")
        if path == "/v1/claim":
            if not self.auth():
                self.send_error(401)
                return
            try:
                db = self._db()
                try:
                    job = claim(db, self.headers.get("X-Worker", "grok-bot"), self.callback_grace)
                finally:
                    db.close()
                self.reply(200, {"job": job})
            except Exception:
                self.send_error(400)
            return
        if path in ("/v1/tasks", "/v1/worker") or path.startswith("/v1/tasks/"):
            if not self.auth_submit():
                self.send_error(401)
                return
            try:
                params = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
                db = self._db()
                try:
                    if path == "/v1/worker":
                        self.reply(200, worker_status(db))
                    elif path == "/v1/tasks":
                        status = params.get("status") or None
                        if status not in (None, "pending", "running", "done", "failed", "stalled"):
                            raise ValueError("bad status")
                        self.reply(200, {"tasks": list_tasks(db, status, params.get("limit", 50))})
                    else:
                        task = get_task(db, path[len("/v1/tasks/"):])
                        if task is None:
                            self.send_error(404)
                        else:
                            self.reply(200, {"task": task})
                finally:
                    db.close()
            except Exception:
                self.send_error(400)
            return
        self.send_error(404)

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/v1/result":
            if not self.auth():
                self.send_error(401)
                return
            try:
                db = self._db()
                try:
                    accepted = finish(db, self._body(16384))
                finally:
                    db.close()
                if accepted and self.dispatcher is not None:
                    self.dispatcher._last_launch_mono = 0.0
                    self.dispatcher.notify()
                self.reply(202 if accepted else 409, {"accepted": accepted})
            except StaleAttempt:
                self.reply(409, {"accepted": False, "stale": True})
            except Exception:
                self.send_error(400)
            return
        if path in ("/v1/tasks", "/v1/plans") or (path.startswith("/v1/tasks/") and path.endswith(("/cancel", "/retry"))):
            if not self.auth_submit():
                self.send_error(401)
                return
            try:
                db = self._db()
                try:
                    if path == "/v1/plans":
                        res = submit_plan(db, self._body(4 * 1024 * 1024))
                        if res["submitted"] and self.dispatcher is not None:
                            self.dispatcher.notify()
                            res["wake"] = "scheduled"
                        self.reply(201, res)
                    elif path == "/v1/tasks":
                        tid = submit(db, self._body())
                        task = get_task(db, tid)
                        if self.dispatcher is not None:
                            self.dispatcher.notify()
                            wake_state = "scheduled"
                        elif self.wake_enabled:
                            online = any_worker_online(db)
                            wake_state = wake.maybe_wake_for_task(online, tid, task["task_type"], task["title"], peer=self.peer)
                        else:
                            wake_state = "disabled"
                        self.reply(201, {"id": tid, "wake": wake_state})
                    else:
                        task_id, action = path[len("/v1/tasks/"):].rsplit("/", 1)
                        if action == "cancel":
                            cancel(db, task_id)
                            self.reply(200, {"ok": True})
                        else:
                            retry_failed(db, task_id)
                            task = get_task(db, task_id)
                            if self.dispatcher is not None:
                                self.dispatcher.notify()
                                wake_state = "scheduled"
                            elif self.wake_enabled and task:
                                online = any_worker_online(db)
                                wake_state = wake.maybe_wake_for_task(online, task_id, task["task_type"], task["title"], peer=self.peer)
                            else:
                                wake_state = "disabled"
                            self.reply(200, {"ok": True, "wake": wake_state})
                finally:
                    db.close()
            except Exception as error:
                self.reply(400, {"error": str(error)[:200] if isinstance(error, ValueError) else "bad request"})
            return
        self.send_error(404)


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
    H.wake_enabled = not a.no_wake
    if a.submit_token_file:
        H.submit_token = read_token(a.submit_token_file)
        if H.submit_token == H.token:
            raise SystemExit("submit token must differ from the worker token")
        peers = list(a.submit_peer or []) or [a.listen]
        for peer in peers:
            ipaddress.ip_address(peer)
        H.submit_peers = tuple(peers)
    db = db_open(a.db)
    try:
        expire(db, a.callback_grace)
        enqueue(db, a.manifest)
    finally:
        db.close()
    H.dispatcher = None
    if a.dispatch_mode == "webhook":
        H.dispatcher = WebhookDispatcher(a.db, callback_grace=a.callback_grace)
        H.dispatcher.start()
    elif a.dispatch_ssh:
        remote_cmd = a.dispatch_remote_cmd or build_remote_worker_cmd(
            f"http://{a.listen}:{a.port}",
            SOURCE_SHA,
            a.remote_dir,
            a.remote_worktree,
        )
        H.dispatcher = SshDispatcher(
            a.db,
            a.peer,
            a.dispatch_ssh,
            remote_cmd,
            wake_enabled=H.wake_enabled,
            callback_grace=a.callback_grace,
        )
        H.dispatcher.start()
    http.server.ThreadingHTTPServer((a.listen, a.port), H).serve_forever()


def main():
    p = argparse.ArgumentParser(description="Persistent allow-listed task dispatcher")
    p.add_argument("--db", default=str(DEFAULT_DB))
    p.add_argument("--manifest", default=str(MANIFEST_PATH))
    q = p.add_subparsers(dest="action", required=True)
    q.add_parser("enqueue")
    q.add_parser("status")
    submit_parser = q.add_parser("submit")
    submit_parser.add_argument("spec", help="task spec as JSON")
    submit_parser.add_argument("--no-wake", action="store_true")
    plan_parser = q.add_parser("submit-plan")
    plan_parser.add_argument("plan_file", help="JSON plan file with sequential/DAG tasks")
    plan_parser.add_argument("--no-wake", action="store_true")
    tasks_parser = q.add_parser("tasks")
    tasks_parser.add_argument("--status")
    wake_parser = q.add_parser("wake")
    wake_parser.add_argument("--message", help="short task intro to echo on wake")
    wake_parser.add_argument("--peer", default=os.environ.get("TASK_DISPATCHER_WAKE_PEER") or os.environ.get("TASK_DISPATCHER_WORKER_PEER"))
    wake_parser.add_argument("--force", action="store_true", help="skip Tailscale ping probe")
    token = q.add_parser("init-token")
    token.add_argument("--token-file", required=True)
    retry = q.add_parser("retry")
    retry.add_argument("batch_id")
    serve_parser = q.add_parser("serve")
    serve_parser.add_argument("--listen", default=os.environ.get("TASK_DISPATCHER_LISTEN"), required=not bool(os.environ.get("TASK_DISPATCHER_LISTEN")))
    serve_parser.add_argument("--port", type=int, default=int(os.environ.get("TASK_DISPATCHER_PORT", "18948")))
    serve_parser.add_argument("--token-file", default=os.environ.get("TASK_DISPATCHER_TOKEN_FILE"), required=not bool(os.environ.get("TASK_DISPATCHER_TOKEN_FILE")))
    serve_parser.add_argument("--peer", default=os.environ.get("TASK_DISPATCHER_WORKER_PEER"), required=not bool(os.environ.get("TASK_DISPATCHER_WORKER_PEER")))
    serve_parser.add_argument("--submit-token-file", default=os.environ.get("TASK_DISPATCHER_SUBMIT_TOKEN_FILE"))
    serve_parser.add_argument("--submit-peer", action="append", help="allowed submit client IP (repeatable; default: the listen address)")
    serve_parser.add_argument("--dispatch-mode", choices=("ssh", "webhook"), default=os.environ.get("TASK_DISPATCHER_DISPATCH_MODE", "ssh"))
    serve_parser.add_argument("--dispatch-ssh", default=os.environ.get("TASK_DISPATCHER_DISPATCH_SSH"), help="Tailscale SSH target (e.g. box@grok-bot) for pve-driven on-demand worker dispatch")
    serve_parser.add_argument("--dispatch-remote-cmd", default=os.environ.get("TASK_DISPATCHER_DISPATCH_REMOTE_CMD"), help="optional override for remote worker --once command")
    serve_parser.add_argument("--remote-dir", default=os.environ.get("TASK_DISPATCHER_REMOTE_DIR", "~/dispatcher-exp"))
    serve_parser.add_argument("--remote-worktree", default=os.environ.get("TASK_DISPATCHER_REMOTE_WORKTREE", "/workspace"))
    serve_parser.add_argument("--no-wake", action="store_true", help="disable on-demand wake on task submit/retry")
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
    if a.action == "wake":
        code, res = wake.trigger(reason="manual", message=a.message, force=a.force, peer=a.peer)
        print(json.dumps({"http_code": code, **res}, ensure_ascii=False))
        return 0 if code == 200 else 1
    load_manifest(a.manifest)
    if a.action == "worker":
        return worker(a)
    db = db_open(a.db)
    try:
        if a.action == "enqueue":
            print("enqueued", enqueue(db, a.manifest))
        elif a.action == "retry":
            print("retry attempt", retry_failed(db, a.batch_id))
        elif a.action == "submit":
            tid = submit(db, json.loads(a.spec))
            task = get_task(db, tid)
            wake_state = (
                wake.maybe_wake_for_task(any_worker_online(db), tid, task["task_type"], task["title"], async_send=False)
                if not a.no_wake
                else "disabled"
            )
            print("submitted", tid, "wake=" + wake_state)
        elif a.action == "submit-plan":
            res = submit_plan(db, json.loads(pathlib.Path(a.plan_file).read_text(encoding="utf-8")))
            if res["submitted"] and not a.no_wake:
                first = get_task(db, res["submitted"][0])
                if first:
                    res["wake"] = wake.maybe_wake_for_task(any_worker_online(db), first["id"], first["task_type"], first["title"], async_send=False)
            print(json.dumps(res, ensure_ascii=False))
        elif a.action == "tasks":
            for row in list_tasks(db, a.status):
                print(json.dumps(row, ensure_ascii=False))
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
