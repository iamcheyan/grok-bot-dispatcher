import importlib.util
import json
import pathlib
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from unittest import mock
import http.server

ROOT = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("task_dispatcher", ROOT / "src/task_dispatcher.py")
td = importlib.util.module_from_spec(spec)
spec.loader.exec_module(td)


class DispatcherTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = pathlib.Path(self.tmp.name)
        self.manifest = self.base / "tasks.json"
        self.write_manifest()
        td.load_manifest(self.manifest)
        self.db = td.db_open(self.base / "state/state.sqlite3")
        self.addCleanup(self.db.close)
        td.enqueue(self.db, self.manifest)

    def write_manifest(self, tasks=None):
        data = {
            "version": 1,
            "source_sha": "0123456789ab",
            "commands": {"alpha-check": ["python3", "-c", "print('ok')"], "beta-check": ["python3", "-c", "print('beta')"]},
            "tasks": tasks or [
                {"id": "alpha", "kind": "test", "command": "alpha-check", "lease_seconds": 60, "max_attempts": 2},
                {"id": "beta", "kind": "test", "command": "beta-check", "lease_seconds": 60, "max_attempts": 2},
            ],
        }
        self.manifest.write_text(json.dumps(data))

    def test_manifest_loads_generic_commands(self):
        self.assertEqual(set(td.BATCHES), {"alpha", "beta"})
        self.assertEqual(td.command_for({"id": "alpha", "kind": "test", "project": "alpha-check"})[:2], ["python3", "-c"])

    def test_unset_command_environment_variable_is_rejected(self):
        self.write_manifest()
        data = json.loads(self.manifest.read_text())
        data["commands"]["alpha-check"] = ["${TASK_DISPATCHER_MISSING}", "--version"]
        self.manifest.write_text(json.dumps(data))
        td.load_manifest(self.manifest)
        with self.assertRaisesRegex(ValueError, "unset environment variable"):
            td.command_for({"id": "alpha", "kind": "test", "project": "alpha-check"})

    def test_manifest_rejects_unregistered_command_and_duplicate_id(self):
        self.write_manifest([{"id": "alpha", "command": "missing"}])
        with self.assertRaises(ValueError): td.load_manifest(self.manifest)
        self.write_manifest([{"id": "alpha", "command": "alpha-check"}, {"id": "alpha", "command": "beta-check"}])
        with self.assertRaises(ValueError): td.load_manifest(self.manifest)

    def test_enqueue_is_idempotent(self):
        self.assertEqual(td.enqueue(self.db, self.manifest), 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM jobs").fetchone()[0], 2)

    def test_claim_and_result_are_idempotent(self):
        job = td.claim(self.db, "worker-1")
        result = {"id": job["id"], "attempt_id": job["attempt_id"], "exit_code": 0, "pi_exit_code": 0, "summary": "ok"}
        self.assertTrue(td.finish(self.db, result))
        self.assertTrue(td.finish(self.db, result))
        self.assertEqual(self.db.execute("SELECT status FROM jobs WHERE id=?", (job["id"],)).fetchone()[0], "done")

    def test_stale_attempt_is_rejected(self):
        job = td.claim(self.db, "worker-1")
        bad = {"id": job["id"], "attempt_id": "0" * 32, "exit_code": 0, "pi_exit_code": 0, "summary": "late"}
        with self.assertRaises(td.StaleAttempt): td.finish(self.db, bad)

    def test_failed_task_retries_then_fails(self):
        job = td.claim(self.db, "worker-1")
        result = {"id": job["id"], "attempt_id": job["attempt_id"], "exit_code": 1, "pi_exit_code": 0, "summary": "failed"}
        td.finish(self.db, result)
        again = td.claim(self.db, "worker-1")
        result["attempt_id"] = again["attempt_id"]
        td.finish(self.db, result)
        self.assertEqual(self.db.execute("SELECT status FROM jobs WHERE id=?", (job["id"],)).fetchone()[0], "failed")

    def test_explicit_retry_clears_terminal_attempt(self):
        job = td.claim(self.db, "worker-1")
        data = {"id": job["id"], "attempt_id": job["attempt_id"], "exit_code": 1, "pi_exit_code": 0, "summary": "fail"}
        td.finish(self.db, data)
        job = td.claim(self.db, "worker-1")
        data["attempt_id"] = job["attempt_id"]
        td.finish(self.db, data)
        self.assertEqual(td.retry_failed(self.db, job["id"]), 3)
        row = self.db.execute("SELECT status,attempt_id FROM jobs WHERE id=?", (job["id"],)).fetchone()
        self.assertEqual((row["status"], row["attempt_id"]), ("pending", None))

    def test_expired_lease_allows_late_callback_during_grace(self):
        import datetime as dt
        job = td.claim(self.db, "worker-1")
        old = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=600)).isoformat()
        self.db.execute("UPDATE jobs SET started_at=? WHERE id=?", (old, job["id"]))
        td.expire(self.db, grace_seconds=60)
        row = self.db.execute("SELECT status,attempt_id,claim_after FROM jobs WHERE id=?", (job["id"],)).fetchone()
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["attempt_id"], job["attempt_id"])
        self.assertIsNotNone(row["claim_after"])
        result = {"id": job["id"], "attempt_id": job["attempt_id"], "exit_code": 0, "pi_exit_code": 0, "summary": "late success"}
        self.assertTrue(td.finish(self.db, result))

    def test_token_and_outbox_permissions(self):
        token = self.base / "token"
        token.write_text("x" * 48)
        token.chmod(0o644)
        with self.assertRaises(ValueError): td.read_token(token)
        token.chmod(0o600)
        self.assertEqual(td.read_token(token), "x" * 48)
        payload = {"id": "alpha", "attempt_id": "a" * 32, "exit_code": 0, "pi_exit_code": 0, "summary": "ok"}
        result = td.persist_outbox(self.base / "outbox", payload)
        self.assertEqual(result.stat().st_mode & 0o777, 0o600)

    def test_outbox_kept_on_network_failure_then_drained(self):
        outbox = self.base / "outbox"
        payload = {"id": "alpha", "attempt_id": "b" * 32, "exit_code": 0, "pi_exit_code": 0, "summary": "ok"}
        path = td.persist_outbox(outbox, payload)
        with mock.patch.object(td, "post_result", return_value="retry"):
            self.assertFalse(td.drain_outbox(outbox, "http://broker", "t" * 48))
        with mock.patch.object(td, "post_result", return_value="accepted"):
            self.assertTrue(td.drain_outbox(outbox, "http://broker", "t" * 48))
        self.assertFalse(path.exists())

    def test_http_rejects_missing_and_wrong_token(self):
        td.H.dbpath = self.base / "http/state.sqlite3"
        td.H.token, td.H.peer = "s" * 48, None
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), td.H)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_port}/v1/claim"
        for authorization in ("", "Bearer wrong"):
            req = urllib.request.Request(url, headers={"Authorization": authorization})
            with self.assertRaises(urllib.error.HTTPError) as error: urllib.request.urlopen(req)
            self.assertEqual(error.exception.code, 401)

    def test_summary_redacts_bearer_tokens(self):
        self.assertIn("[redacted]", td._sanitize_summary("failed Bearer abcdefghijklmnopqrstuvwxyz0123456789"))


if __name__ == "__main__":
    unittest.main()
