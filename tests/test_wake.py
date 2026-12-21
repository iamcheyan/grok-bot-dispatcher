import base64
import importlib.util
import io
import json
import os
import pathlib
import tempfile
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("wake", ROOT / "src/wake.py")
wake = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wake)


class _FakeResp(io.BytesIO):
    def __init__(self, status=200, body=b"{}"):
        super().__init__(body)
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class WakeTests(unittest.TestCase):
    def setUp(self):
        wake._LAST_WAKE_MONO = 0.0
        wake._LAST_WAKE_WALL = 0

    def test_validate_webhook_url_blocks_ssrf_and_non_https(self):
        for bad in (
            "http://example.com/hook",
            "https://localhost/hook",
            "https://127.0.0.1/hook",
            "https://10.0.0.1/hook",
            "https://100.64.0.42/hook",
            "https://grok-bot.tailnet.ts.net/hook",
            "https://user:pass@example.com/hook",
            "not-a-url",
        ):
            url, err = wake.validate_webhook_url(bad)
            self.assertIsNone(url, bad)
            self.assertIsNotNone(err, bad)
        url, err = wake.validate_webhook_url("https://hooks.example.com/v1/wake")
        self.assertEqual((url, err), ("https://hooks.example.com/v1/wake", None))

    def test_clean_and_format_task_message(self):
        self.assertIsNone(wake.clean_message("  \n\t "))
        self.assertEqual(wake.clean_message("a\nb\x00  c"), "a b c")
        self.assertEqual(len(wake.clean_message("x" * 500)), 200)
        self.assertEqual(
            wake.format_task_message("t1", "prompt", "check\nstatus"),
            "task t1 | prompt | check status",
        )

    def test_load_config_prefers_env_and_falls_back_to_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = pathlib.Path(tmp) / "wake.json"
            cfg.write_text(json.dumps({"url": "https://hooks.example.com/json", "secret": "Bearer s1"}))
            with mock.patch.dict(os.environ, {"SVC_DASHBOARD_GROK_WAKE_CONFIG": str(cfg), "SVC_GROK_WAKE_URL": ""}, clear=False):
                self.assertEqual(wake.load_config(), {"url": "https://hooks.example.com/json", "secret": "s1"})
            with mock.patch.dict(
                os.environ,
                {"SVC_DASHBOARD_GROK_WAKE_CONFIG": str(cfg), "SVC_GROK_WAKE_URL": "https://hooks.example.com/env", "SVC_GROK_WAKE_SECRET": "s2"},
                clear=False,
            ):
                self.assertEqual(wake.load_config(), {"url": "https://hooks.example.com/env", "secret": "s2"})

    def test_trigger_signs_standard_webhook_sends_message_and_enforces_cooldown(self):
        secret = "whsec_" + base64.b64encode(b"test-secret-key").decode("ascii")
        captured = {}

        def fake_open(req, timeout=10):
            captured["url"] = req.full_url
            captured["headers"] = {k.lower(): v for k, v in req.header_items()}
            captured["body"] = req.data.decode("utf-8")
            return _FakeResp(200, b'{"ok":true}')

        opener = mock.MagicMock()
        opener.open.side_effect = fake_open
        public_addr = [(2, 1, 6, "", ("93.184.216.34", 443))]

        env = {"SVC_GROK_WAKE_URL": "https://hooks.example.com/wake", "SVC_GROK_WAKE_SECRET": secret}
        with mock.patch.dict(os.environ, env, clear=False), \
             mock.patch.object(wake, "probe_peer", return_value={"awake": False, "latency_ms": None, "checked_at": 1}), \
             mock.patch.object(wake.socket, "getaddrinfo", return_value=public_addr), \
             mock.patch.object(wake.urllib.request, "build_opener", return_value=opener):
            code, res = wake.trigger(reason="task", message="task t1 | prompt | hello\nworld")
            self.assertEqual((code, res["ok"], res["woke"]), (200, True, True))
            body = json.loads(captured["body"])
            self.assertEqual(body["event"], "svc_dashboard.wake")
            self.assertEqual(body["message"], "task t1 | prompt | hello world")
            expected_sig = wake.sign_standard_webhook(
                secret,
                captured["headers"]["webhook-id"],
                captured["headers"]["webhook-timestamp"],
                captured["body"],
            )
            self.assertEqual(captured["headers"]["webhook-signature"], expected_sig)

            # Second immediate call hits cooldown
            code2, res2 = wake.trigger(reason="task", message="task t2 | prompt | again")
            self.assertEqual((code2, res2["code"]), (429, "cooldown"))

    def test_trigger_skips_when_peer_already_online(self):
        env = {"SVC_GROK_WAKE_URL": "https://hooks.example.com/wake", "SVC_GROK_WAKE_SECRET": ""}
        with mock.patch.dict(os.environ, env, clear=False), \
             mock.patch.object(wake, "probe_peer", return_value={"awake": True, "latency_ms": 42.0, "checked_at": 1}):
            code, res = wake.trigger(reason="task", message="task t1 | command | test")
            self.assertEqual((code, res["already_online"], res["woke"]), (200, True, False))

    def test_maybe_wake_for_task_respects_worker_online_and_config(self):
        self.assertEqual(wake.maybe_wake_for_task(True, "t1", "prompt", "hi", async_send=False), "worker_online")
        with mock.patch.dict(os.environ, {"SVC_GROK_WAKE_URL": "", "SVC_DASHBOARD_GROK_WAKE_CONFIG": ""}, clear=False):
            self.assertEqual(wake.maybe_wake_for_task(False, "t1", "prompt", "hi", async_send=False), "not_configured")
        with mock.patch.object(wake, "is_configured", return_value=True), \
             mock.patch.object(wake, "trigger", return_value=(200, {"ok": True, "woke": True})) as trig:
            state = wake.maybe_wake_for_task(False, "t1", "prompt", "check", peer="100.64.0.42", async_send=False)
            self.assertEqual(state, "woke")
            trig.assert_called_once_with(reason="task", message="task t1 | prompt | check", peer="100.64.0.42")


if __name__ == "__main__":
    unittest.main()
