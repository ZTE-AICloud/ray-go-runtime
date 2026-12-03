#!/usr/bin/env python3
"""Tests for the arm proof: scope handling and the per-component assertions."""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import mem_proof  # noqa: E402


def py(_argv):
    return (1, "python3", "", "python3")


def raygo(sub):
    return (2, "raygo", sub, "raygo")


THREE_PY = {
    "log_monitor": [py(["/opt/python/bin/python3", "/tmp/log_monitor.py", "--x"])],
    "runtime_env_agent": [
        py(["/opt/python/bin/python3", "/ray/runtime_env/agent/main.py"])
    ],
    "dashboard_agent": [py(["/opt/python/bin/python3", "/ray/dashboard/agent.py"])],
}


def three(sub):
    return {name: [raygo(sub)] for name in mem_proof.WORKER_COMPONENTS}


class EvaluateTest(unittest.TestCase):
    def test_worker_scope_python_arm_passes(self):
        self.assertEqual(mem_proof.evaluate(THREE_PY, "a", "worker"), [])

    def test_worker_scope_go_arm_passes(self):
        self.assertEqual(mem_proof.evaluate(three("log-monitor"), "b", "worker"), [])

    def test_missing_component_fails(self):
        found = dict(THREE_PY)
        del found["log_monitor"]
        failures = mem_proof.evaluate(found, "a", "worker")
        self.assertTrue(
            any("log_monitor: not running" in f for f in failures), failures
        )

    def test_python_arm_rejects_raygo_component(self):
        found = dict(THREE_PY)
        found["runtime_env_agent"] = [raygo("runtime-env-agent")]
        failures = mem_proof.evaluate(found, "a", "worker")
        self.assertTrue(
            any(
                "runtime_env_agent" in f and "not the Python arm" in f for f in failures
            ),
            failures,
        )

    def test_go_arm_rejects_partial_migration(self):
        found = three("log-monitor")
        found["dashboard_agent"] = THREE_PY["dashboard_agent"]
        failures = mem_proof.evaluate(found, "b", "worker")
        self.assertTrue(
            any("dashboard_agent: expected every instance" in f for f in failures),
            failures,
        )

    def test_head_scope_requires_dashboard_head(self):
        failures = mem_proof.evaluate(THREE_PY, "a", "head")
        self.assertTrue(
            any("dashboard_head: not running" in f for f in failures), failures
        )

    def test_head_scope_passes_without_monitor(self):
        found = dict(THREE_PY)
        found["dashboard_head"] = [
            py(
                [
                    "/opt/python/bin/python3",
                    "/opt/ray/python/ray/dashboard/dashboard.py",
                ]
            )
        ]
        self.assertEqual(mem_proof.evaluate(found, "a", "head"), [])

    def test_optional_monitor_is_checked_when_present(self):
        found = dict(THREE_PY)
        found["dashboard_head"] = [
            py(
                [
                    "/opt/python/bin/python3",
                    "/opt/ray/python/ray/dashboard/dashboard.py",
                ]
            )
        ]
        found["autoscaler_monitor"] = [raygo("monitor")]
        failures = mem_proof.evaluate(found, "a", "head")
        self.assertTrue(
            any(
                "autoscaler_monitor" in f and "not the Python arm" in f
                for f in failures
            ),
            failures,
        )

    def test_go_head_scope_passes(self):
        found = three("log-monitor")
        found["dashboard_head"] = [raygo("dashboard")]
        found["autoscaler_monitor"] = [raygo("monitor")]
        self.assertEqual(mem_proof.evaluate(found, "b", "head"), [])

    def test_worker_scope_ignores_extra_python_processes(self):
        # A worker pod never hosts the dashboard head, but an extra Python
        # process must not turn the three-component check into a failure.
        found = dict(THREE_PY)
        found["dashboard_head"] = [
            py(["/opt/python/bin/python3", "/ray/dashboard/dashboard.py"])
        ]
        self.assertEqual(mem_proof.evaluate(found, "a", "worker"), [])

    def test_python_arm_flags_any_raygo_process(self):
        found = dict(THREE_PY)
        found["dashboard_head"] = [raygo("dashboard")]
        failures = mem_proof.evaluate(found, "a", "worker")
        self.assertTrue(
            any("raygo processes present on the Python arm" in f for f in failures),
            failures,
        )


class ScanTest(unittest.TestCase):
    def _write(self, root, pid, argv):
        d = os.path.join(root, str(pid))
        os.makedirs(d)
        with open(os.path.join(d, "cmdline"), "wb") as handle:
            handle.write(b"\x00".join(a.encode() for a in argv) + b"\x00")
        with open(os.path.join(d, "comm"), "w") as handle:
            handle.write("comm\n")

    def test_scan_classifies_and_skips_the_sampler(self):
        with tempfile.TemporaryDirectory() as root:
            self._write(root, 10, ["/opt/python/bin/python3", "/tmp/log_monitor.py"])
            self._write(root, 11, ["raygo", "runtime-env-agent"])
            self._write(root, 12, ["/opt/python/bin/python3", "/tmp/mem_sampler.py"])
            os.makedirs(os.path.join(root, "self"))
            found = mem_proof.scan(root)
        self.assertIn("log_monitor", found)
        self.assertIn("runtime_env_agent", found)
        self.assertNotIn("sampler", found)
        self.assertEqual(found["log_monitor"][0][1], "python3")
        self.assertEqual(found["runtime_env_agent"][0][2], "runtime-env-agent")


if __name__ == "__main__":
    unittest.main()
