#!/usr/bin/env python3
"""Tests for the head-profile gate checker."""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import head_gates  # noqa: E402

HEADER = "ts_iso,epoch_ms,arm,repeat,scenario,phase,pod,node,pid,category\n"
CG_HEADER = "ts_iso,epoch_ms,arm,repeat,scenario,phase,pod,node,mem_current_bytes,mem_peak_bytes\n"


def good_run(
    tag="head-a-1",
    node="node-head",
    image="sha256:fd579f02235a4b",
    calls=62000,
    duration=360.0,
    peak=900 * 1024**2,
    samples=480,
):
    return {
        "tag": tag,
        "node": node,
        "image": image,
        "proof": True,
        "calls": calls,
        "duration": duration,
        "peak": peak,
        "samples": samples,
    }


class RunGatesTest(unittest.TestCase):
    def test_good_run_passes(self):
        lines, failures = head_gates.run_gates([good_run()])
        self.assertEqual(failures, [])
        self.assertEqual(len(lines), 3)

    def test_head_on_another_node_fails_when_expected(self):
        _lines, failures = head_gates.run_gates(
            [good_run(node="node-b")], head_node="node-head"
        )
        self.assertTrue(any("head on node-b" in f for f in failures), failures)

    def test_no_head_node_expectation_skips_node_check(self):
        _lines, failures = head_gates.run_gates([good_run(node="node-b")])
        self.assertEqual(failures, [])

    def test_custom_container_limit_moves_peak_gate(self):
        near_limit = good_run(peak=1900 * 1024**2)
        _lines, default_failures = head_gates.run_gates([near_limit])
        self.assertTrue(any("within" in f for f in default_failures), default_failures)
        _lines, relaxed_failures = head_gates.run_gates(
            [near_limit], container_limit=4 * 1024**3
        )
        self.assertEqual(relaxed_failures, [])

    def test_mixed_images_fail(self):
        _lines, failures = head_gates.run_gates(
            [good_run("head-a-1"), good_run("head-b-1", image="sha256:c67389c755523e")]
        )
        self.assertTrue(any("image differs" in f for f in failures), failures)

    def test_failed_proof_fails(self):
        run = good_run()
        run["proof"] = False
        _lines, failures = head_gates.run_gates([run])
        self.assertTrue(any("arm proof failed" in f for f in failures), failures)

    def test_weak_load_fails(self):
        _lines, failures = head_gates.run_gates([good_run(calls=1000, duration=40.0)])
        self.assertTrue(any("calls_total=1000" in f for f in failures), failures)
        self.assertTrue(any("load window" in f for f in failures), failures)

    def test_peak_near_the_limit_fails(self):
        _lines, failures = head_gates.run_gates([good_run(peak=int(1.95 * 1024**3))])
        self.assertTrue(any("within 90%" in f for f in failures), failures)

    def test_short_series_fails(self):
        _lines, failures = head_gates.run_gates([good_run(samples=100)])
        self.assertTrue(any("only 100 samples" in f for f in failures), failures)


class ParsingTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self, name, text):
        path = os.path.join(self.dir, name)
        with open(path, "w") as handle:
            handle.write(text)
        return path

    def test_load_stats(self):
        path = self._write(
            "load.txt",
            "tasks=8 calls_total=62413 checksum=1 duration_s=360.02 nodes=2\n",
        )
        self.assertEqual(head_gates.load_stats(path), (62413, 360.02))

    def test_load_stats_absent(self):
        path = self._write("load.txt", "Traceback...\n")
        self.assertEqual(head_gates.load_stats(path), (None, None))

    def test_timeline_stats_reads_node_and_peak(self):
        self._write("x-timeline.csv", HEADER + "t,1,a,1,load,load,p,n,42,raylet\n")
        self._write(
            "x-timeline.cgroup.csv",
            CG_HEADER
            + "t,1,a,1,load,load,p,n,100,2048\nt,2,a,1,load,load,p,n,100,4096\n",
        )
        samples, nodes, peak = head_gates.timeline_stats(
            os.path.join(self.dir, "x-timeline.csv")
        )
        self.assertEqual((samples, nodes, peak), (1, {"n"}, 4096))

    def test_proof_ok(self):
        ok = self._write("proof-ok.txt", "OK: node runs the Go implementation of x\n")
        bad = self._write(
            "proof-bad.txt", "MISMATCH for arm b:\n  - log_monitor: not running\n"
        )
        self.assertTrue(head_gates.proof_ok(ok))
        self.assertFalse(head_gates.proof_ok(bad))

    def test_load_runs_rejects_two_nodes_in_one_series(self):
        self._write(
            "head-a-1-timeline.csv",
            HEADER
            + "t,1,a,1,load,load,p,node-head,42,raylet\n"
            + "t,1,a,1,load,load,p,node-b,42,raylet\n",
        )
        self._write(
            "head-a-1-timeline.cgroup.csv", CG_HEADER + "t,1,a,1,load,load,p,x,1,2\n"
        )
        self._write("head-a-1-load.txt", "calls_total=1 duration_s=1\n")
        self._write("head-a-1-image.txt", "sha256:abc")
        self._write("head-a-1-proof.txt", "OK: node runs the")
        with self.assertRaises(SystemExit):
            head_gates.load_runs(self.dir, ["head-a-1"])


if __name__ == "__main__":
    unittest.main()
