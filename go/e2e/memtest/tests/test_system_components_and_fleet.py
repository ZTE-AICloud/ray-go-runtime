"""Offline unit tests for run_fleet.sh and test_go_system_components.py."""

import http.server
import json
import os
import subprocess
import sys
import threading

E2E_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if E2E_DIR not in sys.path:
    sys.path.insert(0, E2E_DIR)

import test_go_system_components as syscomp  # noqa: E402


class _MockDashboardHandler(http.server.BaseHTTPRequestHandler):
    require_token = None
    logs_require_node = False
    logs_requests = []

    def log_message(self, format, *args):  # noqa: A002
        return

    def _send_json(self, status, body):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.require_token is not None:
            auth = self.headers.get("Authorization", "")
            if auth != f"Bearer {self.require_token}":
                self.send_response(401)
                self.end_headers()
                self.wfile.write(b'{"error":"unauthorized"}')
                return
        if self.path.startswith("/api/v0/logs"):
            self.logs_requests.append(self.path)
            if (
                self.logs_require_node
                and "node_id=" not in self.path
                and "node_ip=" not in self.path
            ):
                # Both the Python and the Go dashboard head reject a logs
                # query without a node selector (HTTP 400).
                self._send_json(
                    400,
                    b'{"data":{"result":null},"msg":"Both node id and node ip'
                    b' are not provided. Please provide at least one of them.",'
                    b'"result":false}',
                )
                return
        if self.path.startswith("/api/v0/nodes"):
            self._send_json(
                200,
                b'{"result": true, "msg": "", "data": {"nodes": ['
                b'{"node_id": "deadbeefdeadbeef", "node_ip": "10.0.0.1",'
                b' "state": "ALIVE"}]}}',
            )
            return
        self._send_json(200, b'{"result": true, "data": {}}')


def _start_server(require_token=None, logs_require_node=False):
    class Handler(_MockDashboardHandler):
        pass

    Handler.require_token = require_token
    Handler.logs_require_node = logs_require_node
    Handler.logs_requests = []
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv


def test_run_fleet_dry_run_all_phases(tmp_path):
    script = os.path.join(E2E_DIR, "run_fleet.sh")
    proc = subprocess.run(
        [
            "bash",
            script,
            "--phase",
            "all",
            "--dry-run",
            "--results-dir",
            str(tmp_path / "fleet"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "planned for phase all" in proc.stdout
    assert "json out:" in proc.stdout


def test_system_api_check_against_mock_server():
    srv = _start_server(require_token=None)
    try:
        port = srv.server_address[1]
        out = syscomp.check_system_api(host="127.0.0.1", port=port)
        assert "/api/version" in out
        assert "/api/v0/nodes" in out
        assert "/api/cluster_status" in out
    finally:
        srv.shutdown()
        srv.server_close()


def test_system_api_logs_check_passes_node_selector():
    """The logs query must carry a node selector or the head returns 400.

    Mirrors the real dashboard contract: GET /api/v0/nodes advertises the
    node ids and GET /api/v0/logs rejects a query without node_id/node_ip.
    """
    srv = _start_server(logs_require_node=True)
    try:
        port = srv.server_address[1]
        out = syscomp.check_system_api(host="127.0.0.1", port=port)
        assert "/api/v0/logs" in out
        logs_requests = list(srv.RequestHandlerClass.logs_requests)
        assert logs_requests, "no logs request was issued"
        assert any(
            "node_id=deadbeefdeadbeef" in p for p in logs_requests
        ), f"logs query without node selector: {logs_requests}"
    finally:
        srv.shutdown()
        srv.server_close()


def test_auth_negative_and_json_report(tmp_path, monkeypatch):
    srv = _start_server(require_token="secret-tok")
    try:
        port = srv.server_address[1]
        monkeypatch.setenv("RAY_AUTH_MODE", "token")
        monkeypatch.setenv("RAY_AUTH_TOKEN", "secret-tok")
        report_path = tmp_path / "syscomp.json"
        failed = syscomp.run(
            component="auth",
            ray_address="127.0.0.1:6379",
            no_start=True,
            dashboard_host="127.0.0.1",
            dashboard_port=port,
            json_report=str(report_path),
        )
        assert failed == []
        data = json.loads(report_path.read_text(encoding="utf-8"))
        assert data["summary"]["total"] == 1
        assert data["summary"]["pass"] == 1
        assert data["cases"][0]["verdict"] == "PASS"
    finally:
        srv.shutdown()
        srv.server_close()
