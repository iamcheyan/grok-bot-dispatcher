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

    # --- API tasks (submit/query) -------------------------------------------------

    def test_submit_command_and_prompt_tasks(self):
        cid = td.submit(self.db, {"type": "command", "command": "alpha-check", "title": "run\nalpha"})
        pid = td.submit(self.db, {"type": "prompt", "prompt": "Summarize README.md", "tools": ["read"]})
        c, p = td.get_task(self.db, cid), td.get_task(self.db, pid)
        self.assertEqual((c["task_type"], c["command"], c["title"], c["status"]), ("command", "alpha-check", "run alpha", "pending"))
        self.assertEqual((p["task_type"], p["tools"], p["prompt"]), ("prompt", "read", "Summarize README.md"))
        listed = {t["id"]: t for t in td.list_tasks(self.db)}
        self.assertNotIn("prompt", listed[pid])
        self.assertIn(cid, listed)

    def test_submit_rejects_bad_specs(self):
        bad = [
            {"type": "shell", "command": "x"},
            {"type": "command", "command": "not-in-manifest"},
            {"type": "command", "command": ["rm", "-rf", "/"]},
            {"type": "prompt", "prompt": ""},
            {"type": "prompt", "prompt": "x" * (td.PROMPT_MAX_CHARS + 1)},
            {"type": "prompt", "prompt": "hi", "tools": ["rm"]},
            {"type": "prompt", "prompt": "hi", "tools": []},
            {"type": "prompt", "prompt": "hi", "lease_seconds": 5},
            "not-an-object",
        ]
        for spec in bad:
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                td.submit(self.db, spec)

    def test_api_task_claim_result_and_dynamic_ids_accepted(self):
        self.db.execute("UPDATE jobs SET status='done' WHERE origin='manifest'")
        tid = td.submit(self.db, {"type": "prompt", "prompt": "say hi", "tools": ["read"]})
        job = td.claim(self.db, "w1")
        self.assertEqual((job["id"], job["origin"], job["task_type"], job["prompt"]), (tid, "api", "prompt", "say hi"))
        self.assertTrue(td.finish(self.db, {"id": tid, "attempt_id": job["attempt_id"], "exit_code": 0, "pi_exit_code": 0, "summary": "hi"}))
        self.assertEqual(td.get_task(self.db, tid)["status"], "done")

    def test_cancel_only_pending_and_explicit_retry(self):
        tid = td.submit(self.db, {"type": "command", "command": "alpha-check"})
        td.cancel(self.db, tid)
        view = td.get_task(self.db, tid)
        self.assertEqual((view["status"], view["summary"]), ("failed", "cancelled"))
        self.assertEqual(td.retry_failed(self.db, tid), 1)
        self.assertEqual(td.get_task(self.db, tid)["status"], "pending")
        self.db.execute("UPDATE jobs SET status='running' WHERE id=?", (tid,))
        with self.assertRaises(ValueError):
            td.cancel(self.db, tid)
        with self.assertRaises(ValueError):
            td.cancel(self.db, "missing")

    def test_worker_status_tracks_claims(self):
        self.assertEqual(td.worker_status(self.db)["workers"], [])
        td.claim(self.db, "w1")
        status = td.worker_status(self.db)
        self.assertTrue(status["workers"][0]["online"])
        self.assertEqual(status["running"], 1)

    def test_api_command_must_be_allowlisted_by_name(self):
        job = {"id": "t1", "origin": "api", "task_type": "command", "project": "alpha-check", "kind": "command"}
        self.assertEqual(td.command_for(job)[:2], ["python3", "-c"])
        with self.assertRaises(ValueError):
            td.command_for({**job, "project": "evil"})
        with self.assertRaises(ValueError):
            td.command_for({**job, "task_type": "prompt"})

    def test_prompt_runs_pi_with_closed_stdin_and_capped_tools(self):
        fake = self.base / "fake-pi"
        fake.write_text("#!/bin/sh\necho \"args: $*\"\nexit ${FAKE_PI_EXIT:-0}\n")
        fake.chmod(0o700)
        job = {"id": "t9", "origin": "api", "task_type": "prompt", "prompt": "do it", "tools": "read"}
        with mock.patch.object(td, "PI", fake):
            result = td._run_prompt(job, 10, self.base)
            self.assertEqual((result["exit_code"], result["pi_exit_code"]), (0, 0))
            self.assertIn("--tools read", result["summary"])
            self.assertIn("Task t9. do it", result["summary"])
            with self.assertRaises(ValueError):
                td._run_prompt({**job, "tools": "bash"}, 10, self.base)
            with self.assertRaises(ValueError):
                td._run_prompt({**job, "origin": "manifest"}, 10, self.base)
            with mock.patch.dict("os.environ", {"FAKE_PI_EXIT": "3"}):
                self.assertEqual(td._run_prompt(job, 10, self.base)["exit_code"], 3)

    def serve_http(self):
        td.H.dbpath = self.base / "http2/state.sqlite3"
        td.H.token, td.H.peer = "w" * 48, None
        td.H.submit_token, td.H.submit_peers = "s" * 48, ("127.0.0.1",)
        self.addCleanup(setattr, td.H, "submit_token", None)
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), td.H)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_port}"

    def call(self, base, method, path, token, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(base + path, data=data, method=method, headers={"Authorization": "Bearer " + token})
        try:
            with urllib.request.urlopen(req) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as error:
            return error.code, None

    def test_http_submit_query_cancel_flow_and_token_separation(self):
        base = self.serve_http()
        td.db_open(td.H.dbpath).close()
        code, body = self.call(base, "POST", "/v1/tasks", "s" * 48, {"type": "command", "command": "alpha-check"})
        self.assertEqual(code, 201)
        tid = body["id"]
        # worker token cannot submit; submit token cannot claim
        self.assertEqual(self.call(base, "POST", "/v1/tasks", "w" * 48, {"type": "command", "command": "alpha-check"})[0], 401)
        self.assertEqual(self.call(base, "GET", "/v1/claim", "s" * 48)[0], 401)
        code, body = self.call(base, "GET", "/v1/tasks/" + tid, "s" * 48)
        self.assertEqual((code, body["task"]["status"]), (200, "pending"))
        code, body = self.call(base, "GET", "/v1/tasks?status=pending", "s" * 48)
        self.assertEqual((code, [t["id"] for t in body["tasks"]]), (200, [tid]))
        self.assertEqual(self.call(base, "POST", "/v1/tasks/%s/cancel" % tid, "s" * 48)[0], 200)
        self.assertEqual(self.call(base, "GET", "/v1/tasks/" + tid, "s" * 48)[1]["task"]["summary"], "cancelled")
        self.assertEqual(self.call(base, "GET", "/v1/tasks/nope", "s" * 48)[0], 404)
        code, body = self.call(base, "POST", "/v1/tasks", "s" * 48, {"type": "command", "command": "evil"})
        self.assertEqual(code, 400)
        self.assertEqual(self.call(base, "GET", "/v1/worker", "s" * 48)[0], 200)

    def test_http_submit_disabled_without_token_or_from_wrong_peer(self):
        base = self.serve_http()
        td.H.submit_peers = ("100.64.0.9",)
        self.assertEqual(self.call(base, "GET", "/v1/worker", "s" * 48)[0], 401)
        td.H.submit_token = None
        self.assertEqual(self.call(base, "GET", "/v1/worker", "")[0], 401)

    def test_http_submit_triggers_on_demand_wake_only_when_worker_offline(self):
        base = self.serve_http()
        td.db_open(td.H.dbpath).close()
        with mock.patch.object(td.wake, "maybe_wake_for_task", return_value="triggered") as wake_mock:
            code, body = self.call(base, "POST", "/v1/tasks", "s" * 48, {"type": "prompt", "title": "check", "prompt": "hi"})
            self.assertEqual((code, body["wake"]), (201, "triggered"))
            wake_mock.assert_called_once()
            self.assertFalse(wake_mock.call_args.args[0])  # worker_online=False
        # Once worker claims (becomes online), next submit passes worker_online=True
        self.assertEqual(self.call(base, "GET", "/v1/claim", "w" * 48)[0], 200)
        with mock.patch.object(td.wake, "maybe_wake_for_task", return_value="worker_online") as wake_mock:
            code, body = self.call(base, "POST", "/v1/tasks", "s" * 48, {"type": "command", "command": "alpha-check"})
            self.assertEqual((code, body["wake"]), (201, "worker_online"))
            self.assertTrue(wake_mock.call_args.args[0])  # worker_online=True

    def test_prompt_workdir_validation_and_resolution(self):
        sub = self.base / "projA"
        sub.mkdir()
        tid = td.submit(self.db, {"type": "prompt", "prompt": "check", "tools": ["read"], "workdir": "projA"})
        self.assertEqual(td.get_task(self.db, tid)["workdir"], "projA")
        for bad_wd in ("/etc", "../outside", "a/../b", "bad space"):
            with self.assertRaises(ValueError):
                td.submit(self.db, {"type": "prompt", "prompt": "check", "workdir": bad_wd})
        fake = self.base / "fake-pi-pwd"
        fake.write_text("#!/bin/sh\npwd\n")
        fake.chmod(0o700)
        job = {"id": tid, "origin": "api", "task_type": "prompt", "prompt": "check", "tools": "read", "workdir": "projA"}
        with mock.patch.object(td, "PI", fake):
            res = td.run_pi(job, 10, self.base)  # self.base is not a git repo, should still succeed for prompt
            self.assertEqual(res["exit_code"], 0)
            self.assertIn("projA", res["summary"])

    def test_ssh_dispatcher_wakes_waits_and_runs_remote_worker(self):
        self.db.execute("UPDATE jobs SET status='done' WHERE origin='manifest'")
        tid = td.submit(self.db, {"type": "prompt", "title": "check-ws", "prompt": "hi", "tools": ["read"]})
        dbpath = self.base / "state/state.sqlite3"
        disp = td.SshDispatcher(dbpath, "100.64.0.42", "box@grok-bot", "echo ok", poll_interval=0.01, wait_timeout=1)
        probes = iter([{"awake": False}, {"awake": True}])
        with mock.patch.object(td.wake, "is_configured", return_value=True), \
             mock.patch.object(td.wake, "probe_peer", side_effect=lambda *a, **k: next(probes)), \
             mock.patch.object(td.wake, "trigger", return_value=(200, {"ok": True, "woke": True})) as trig, \
             mock.patch.object(td.subprocess, "run", return_value=mock.Mock(returncode=0)) as srun:
            self.assertTrue(disp.dispatch_once())
            trig.assert_called_once()
            self.assertIn(tid, trig.call_args.kwargs["message"])
            srun.assert_called_once()
            self.assertEqual(srun.call_args.args[0], ["tailscale", "ssh", "box@grok-bot", "echo ok"])

    def test_http_submit_notifies_ssh_dispatcher(self):
        base = self.serve_http()
        td.db_open(td.H.dbpath).close()
        fake_disp = mock.MagicMock()
        td.H.dispatcher = fake_disp
        self.addCleanup(setattr, td.H, "dispatcher", None)
        code, body = self.call(base, "POST", "/v1/tasks", "s" * 48, {"type": "prompt", "title": "auto", "prompt": "hi"})
        self.assertEqual((code, body["wake"]), (201, "scheduled"))
        fake_disp.notify.assert_called_once()

    def test_depends_on_blocks_downstream_until_upstream_done(self):
        self.db.execute("UPDATE jobs SET status='done' WHERE origin='manifest'")
        t0 = td.submit(self.db, {"id": "m00", "type": "prompt", "prompt": "step 0", "require_verdict": True, "max_attempts": 2})
        t1 = td.submit(self.db, {"id": "m01", "type": "prompt", "prompt": "step 1", "depends_on": ["m00"]})
        job0 = td.claim(self.db, "w1")
        self.assertEqual((job0["id"], job0["require_verdict"]), (t0, True))
        # While m00 is running, m01 must NOT be claimable
        self.assertIsNone(td.claim(self.db, "w1"))
        # If m00 reports verdict=blocked, it stops (terminal failed, no blind retry) and m01 stays blocked
        td.finish(self.db, {"id": t0, "attempt_id": job0["attempt_id"], "exit_code": 2, "pi_exit_code": 0, "verdict": "blocked", "summary": "env down", "artifacts": ["reports/m00/README.md"]})
        v0 = td.get_task(self.db, t0)
        self.assertEqual((v0["status"], v0["verdict"], v0["artifacts"]), ("failed", "blocked", ["reports/m00/README.md"]))
        self.assertIsNone(td.claim(self.db, "w1"))
        # Once operator retries m00 and it passes, m01 becomes claimable
        td.retry_failed(self.db, t0)
        job0b = td.claim(self.db, "w1")
        self.assertEqual(job0b["id"], t0)
        td.finish(self.db, {"id": t0, "attempt_id": job0b["attempt_id"], "exit_code": 0, "pi_exit_code": 0, "verdict": "passed", "summary": "ok"})
        self.assertEqual(td.get_task(self.db, t0)["status"], "done")
        job1 = td.claim(self.db, "w1")
        self.assertEqual(job1["id"], t1)

    def test_require_verdict_rejects_missing_or_non_passed_receipt(self):
        # Fake pi exits 0 without writing verdict.json -> must NOT pass
        fake_no_file = self.base / "fake-pi-noverdict"
        fake_no_file.write_text("#!/bin/sh\necho 'looks good'\nexit 0\n")
        fake_no_file.chmod(0o700)
        job = {"id": "v1", "origin": "api", "task_type": "prompt", "prompt": "verify", "tools": "read", "require_verdict": True}
        with mock.patch.object(td, "PI", fake_no_file):
            res = td.run_pi(job, 10, self.base)
            self.assertEqual((res["exit_code"], res["verdict"]), (1, "failed"))
            self.assertIn("missing verdict.json", res["summary"])
        # Fake pi writes verdict.json with verdict=passed -> passes with artifacts
        fake_ok = self.base / "fake-pi-verdict"
        fake_ok.write_text(
            "#!/bin/sh\n"
            "p=$(printf '%s' \"$*\" | sed -n 's/.*JSON file to \\([^ ]*verdict.json\\).*/\\1/p')\n"
            "printf '{\"verdict\":\"passed\",\"summary\":\"verified\",\"artifacts\":[\"reports/m00/README.md\"]}' > \"$p\"\n"
            "exit 0\n"
        )
        fake_ok.chmod(0o700)
        with mock.patch.object(td, "PI", fake_ok):
            res2 = td.run_pi(job, 10, self.base)
            self.assertEqual((res2["exit_code"], res2["verdict"], res2["artifacts"]), (0, "passed", ["reports/m00/README.md"]))

    def test_submit_plan_chains_sequentially_and_is_idempotent(self):
        self.db.execute("UPDATE jobs SET status='done' WHERE origin='manifest'")
        plan = {
            "version": 1,
            "workdir": "mir2ei-test-reports",
            "tools": ["read", "bash"],
            "lease_seconds": 3600,
            "require_verdict": True,
            "tasks": [
                {"id": "p0", "title": "M00", "prompt": "do m00"},
                {"id": "p1", "title": "M01", "prompt": "do m01"},
            ],
        }
        r1 = td.submit_plan(self.db, plan)
        self.assertEqual(r1, {"submitted": ["p0", "p1"], "skipped": []})
        self.assertEqual(td.get_task(self.db, "p1")["depends_on"], ["p0"])
        self.assertTrue(td.get_task(self.db, "p0")["require_verdict"])
        # Re-submitting the same plan skips existing IDs
        r2 = td.submit_plan(self.db, plan)
        self.assertEqual(r2["submitted"], [])
        self.assertEqual([s["id"] for s in r2["skipped"]], ["p0", "p1"])

    def test_ssh_dispatcher_skips_when_job_already_running_and_rewakes_if_asleep(self):
        self.db.execute("UPDATE jobs SET status='done' WHERE origin='manifest'")
        td.submit(self.db, {"id": "r0", "type": "prompt", "title": "long-job", "prompt": "hi"})
        td.submit(self.db, {"id": "r1", "type": "prompt", "prompt": "hi2"})
        td.claim(self.db, "w1")  # r0 is now running
        disp = td.SshDispatcher(self.base / "state/state.sqlite3", "100.64.0.42", "box@grok-bot", "echo ok")
        with mock.patch.object(td.wake, "is_configured", return_value=True), \
             mock.patch.object(td.wake, "probe_peer", return_value={"awake": False}), \
             mock.patch.object(td.wake, "trigger", return_value=(200, {"ok": True, "woke": True})) as trig, \
             mock.patch.object(td.subprocess, "run") as srun:
            self.assertFalse(disp.dispatch_once())
            srun.assert_not_called()
            trig.assert_called_once()
            self.assertEqual(trig.call_args.kwargs["reason"], "keepalive")
            self.assertIn("r0", trig.call_args.kwargs["message"])

    def test_progress_file_auto_updates_across_subtasks(self):
        self.db.execute("UPDATE jobs SET status='done' WHERE origin='manifest'")
        pfile = self.base / "project-progress.json"
        pfile.write_text(json.dumps({
            "version": 1,
            "updatedAt": "2026-01-01T00:00:00+00:00",
            "projects": [{"id": "p", "phases": [{"id": "w1", "items": [
                {"id": "zircon-m01", "title": "M01", "progress": 0, "status": "planned"},
            ]}]}],
        }))
        with mock.patch.object(td, "PROGRESS_ROOT", self.base.resolve()):
            with self.assertRaises(ValueError):
                td.submit(self.db, {"type": "prompt", "prompt": "x", "progress_file": "/etc/passwd.json"})
            plan = {
                "version": 1,
                "sequential": True,
                "require_verdict": True,
                "progress_file": str(pfile),
                "tasks": [
                    {"id": "zircon-m01-01", "progress_item": "zircon-m01", "prompt": "part 1"},
                    {"id": "zircon-m01-02", "progress_item": "zircon-m01", "prompt": "part 2"},
                ],
            }
            td.submit_plan(self.db, plan)
            j1 = td.claim(self.db, "w1")
            item = lambda: json.loads(pfile.read_text())["projects"][0]["phases"][0]["items"][0]
            self.assertEqual((item()["status"], item()["progress"]), ("in_progress", 0))
            td.finish(self.db, {"id": j1["id"], "attempt_id": j1["attempt_id"], "exit_code": 0, "pi_exit_code": 0, "verdict": "passed", "summary": "ok"})
            self.assertEqual((item()["status"], item()["progress"]), ("in_progress", 50))
            j2 = td.claim(self.db, "w1")
            td.finish(self.db, {"id": j2["id"], "attempt_id": j2["attempt_id"], "exit_code": 2, "pi_exit_code": 0, "verdict": "blocked", "summary": "blocked"})
            self.assertEqual((item()["status"], item()["progress"]), ("blocked", 50))
            td.retry_failed(self.db, j2["id"])
            j2b = td.claim(self.db, "w1")
            td.finish(self.db, {"id": j2b["id"], "attempt_id": j2b["attempt_id"], "exit_code": 0, "pi_exit_code": 0, "verdict": "passed", "summary": "done"})
            self.assertEqual((item()["status"], item()["progress"]), ("done", 100))

    def test_webhook_dispatcher_triggers_force_wake_and_skips_when_running(self):
        self.db.execute("UPDATE jobs SET status='done' WHERE origin='manifest'")
        tid = td.submit(self.db, {"id": "w0", "type": "prompt", "title": "fast-task", "prompt": "hi"})
        disp = td.WebhookDispatcher(self.base / "state/state.sqlite3", launch_cooldown=10.0)
        with mock.patch.object(td.wake, "is_configured", return_value=True), \
             mock.patch.object(td.wake, "trigger", return_value=(200, {"ok": True, "woke": True})) as trig:
            self.assertTrue(disp.dispatch_once())
            trig.assert_called_once()
            self.assertTrue(trig.call_args.kwargs["force"])
            self.assertIn(tid, trig.call_args.kwargs["message"])
            # Cooldown prevents duplicate launch before worker claims
            self.assertFalse(disp.dispatch_once())

    def test_summary_redacts_bearer_tokens(self):
        self.assertIn("[redacted]", td._sanitize_summary("failed Bearer abcdefghijklmnopqrstuvwxyz0123456789"))


if __name__ == "__main__":
    unittest.main()
