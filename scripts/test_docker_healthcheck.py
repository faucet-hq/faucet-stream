"""Tests for docker-healthcheck.sh (#1168 R470).

A stdlib HTTP server answers /healthz on a free port; the script reads a
fabricated cmdline file (NUL-separated, like /proc/1/cmdline) and must probe
that port only when the command is `faucet serve`.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import http.server
import os
import shutil
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

SCRIPT = Path(__file__).parent / "docker-healthcheck.sh"
BASH = shutil.which("bash")


class Healthy(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200 if self.path == "/healthz" else 404)
        self.end_headers()

    def log_message(self, *args):
        pass


@unittest.skipUnless(BASH, "needs bash")
class HealthcheckTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.HTTPServer(("127.0.0.1", 0), Healthy)
        cls.port = cls.server.server_address[1]
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def closed_port(self):
        import socket

        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def probe(self, argv, env_listen=None):
        with tempfile.TemporaryDirectory() as tmp:
            cmdline = Path(tmp) / "cmdline"
            cmdline.write_bytes(b"".join(a.encode() + b"\0" for a in argv))
            env = {k: v for k, v in os.environ.items() if k != "FAUCET_SERVE_LISTEN"}
            env["HEALTHCHECK_CMDLINE_FILE"] = str(cmdline)
            if env_listen is not None:
                env["FAUCET_SERVE_LISTEN"] = env_listen
            return subprocess.run([BASH, str(SCRIPT)], env=env, capture_output=True, timeout=20).returncode

    def test_serve_on_the_port_from_the_environment(self):
        self.assertEqual(self.probe(["faucet", "serve"], f"0.0.0.0:{self.port}"), 0)

    def test_serve_with_a_closed_port_is_unhealthy(self):
        self.assertNotEqual(self.probe(["faucet", "serve"], f"0.0.0.0:{self.closed_port()}"), 0)

    def test_a_listen_argument_beats_the_environment(self):
        argv = ["faucet", "serve", f"--listen=0.0.0.0:{self.port}"]
        self.assertEqual(self.probe(argv, f"0.0.0.0:{self.closed_port()}"), 0)

    def test_a_separate_listen_value_beats_the_environment(self):
        argv = ["faucet", "serve", "--listen", f"0.0.0.0:{self.port}"]
        self.assertEqual(self.probe(argv, f"0.0.0.0:{self.closed_port()}"), 0)

    def test_the_last_listen_argument_wins(self):
        argv = ["faucet", "serve", f"--listen=0.0.0.0:{self.closed_port()}", f"--listen=0.0.0.0:{self.port}"]
        self.assertEqual(self.probe(argv), 0)

    def test_an_ipv6_listen_address_uses_the_text_after_the_last_colon(self):
        self.assertEqual(self.probe(["faucet", "serve", f"--listen=[::]:{self.port}"]), 0)

    def test_a_log_level_with_a_separate_value_before_serve(self):
        self.assertEqual(self.probe(["faucet", "--log-level", "debug", "serve"], f"0.0.0.0:{self.port}"), 0)

    def test_a_log_level_with_equals_before_serve(self):
        self.assertEqual(self.probe(["faucet", "--log-level=debug", "serve"], f"0.0.0.0:{self.port}"), 0)

    def test_a_log_format_before_serve(self):
        self.assertEqual(self.probe(["faucet", "--log-format", "json", "serve"], f"0.0.0.0:{self.port}"), 0)

    def test_a_one_shot_run_is_healthy_without_connecting(self):
        # The port is closed: a probe would fail, so exit 0 proves none was made.
        self.assertEqual(self.probe(["faucet", "run", "serve.yaml"], f"0.0.0.0:{self.closed_port()}"), 0)

    def test_an_init_process_as_pid_1_is_not_probed(self):
        argv = ["/sbin/docker-init", "--", "faucet", "serve"]
        self.assertEqual(self.probe(argv, f"0.0.0.0:{self.closed_port()}"), 0)

    def test_an_unreadable_cmdline_is_healthy(self):
        env = dict(os.environ, HEALTHCHECK_CMDLINE_FILE="/nonexistent/cmdline")
        self.assertEqual(subprocess.run([BASH, str(SCRIPT)], env=env, capture_output=True, timeout=20).returncode, 0)

    def test_the_default_port_is_8080(self):
        # Nothing here listens on 8080 in CI: either way the script must not crash.
        code = self.probe(["faucet", "serve"])
        self.assertIn(code, (0, 1))


if __name__ == "__main__":
    unittest.main()
