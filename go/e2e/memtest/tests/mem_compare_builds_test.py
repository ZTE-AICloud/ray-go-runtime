import os
import shutil
import tempfile
import unittest

import mem_compare_builds as mc

# Every fixture run is 250 samples at 1 Hz, starting 40 s before the load. With
# load_seconds=200 the windows window_stats uses are idle = [-40, 0) (samples
# 0..39) and load steady = [60, 170) (samples 100..209), so a fixture that only
# fills the head and tail of the series lands exactly one constant in each.
SERIES_LEN = 250
LOAD_SECONDS = 200
# Real epoch milliseconds: window_stats mixes epoch_ms (ms) with the window file's
# load_start_epoch_s (s), so the two only line up when the fixture uses the same
# units the sampler writes.
START_MS = 1794812308000


def write_run(root, tag, category, idle_kb, load_kb, load_calls=None, with_window=True):
    """Write one minimal collected run: timeline CSV, cgroup CSV, window file."""
    os.makedirs(root, exist_ok=True)
    epochs = [START_MS + i * 1000 for i in range(SERIES_LEN)]
    # Rows are appended so one tag can hold several categories, the way the
    # sampler writes them; the header is only written when creating the file.
    timeline = os.path.join(root, "%s-timeline.csv" % tag)
    fresh = not os.path.exists(timeline)
    with open(timeline, "a") as handle:
        if fresh:
            handle.write("epoch_ms,category,uss_kb,pss_kb,rss_kb\n")
        for index, epoch in enumerate(epochs):
            value = idle_kb if index < 40 else load_kb
            handle.write("%d,%s,%d,%d,%d\n" % (epoch, category, value, value, value))
    cgroup = os.path.join(root, "%s-timeline.cgroup.csv" % tag)
    fresh = not os.path.exists(cgroup)
    with open(cgroup, "a") as handle:
        if fresh:
            handle.write("epoch_ms,mem_current_bytes\n")
        for epoch in epochs:
            handle.write("%d,%d\n" % (epoch, 1024))
    if with_window:
        with open(os.path.join(root, "window-%s.txt" % tag), "w") as handle:
            handle.write(
                "load_start_epoch_s=%d idle_lead_s=60 load_seconds=%d\n"
                % (START_MS // 1000 + 40, LOAD_SECONDS)
            )
    if load_calls is not None:
        with open(os.path.join(root, "load-%s.txt" % tag), "w") as handle:
            handle.write(
                "tasks=8 calc_cpus=0.25 calls_total=%d checksum=1 duration_s=360.00 nodes=2\n"
                % load_calls
            )


class CompareTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.base = os.path.join(self.root, "base")
        self.new = os.path.join(self.root, "new")

    def tearDown(self):
        shutil.rmtree(self.root)

    def test_windows_are_the_ones_the_fixture_expects(self):
        # Pins the fixture's premise, so a change to window_stats shows up here
        # instead of silently emptying the load window in every other test.
        write_run(self.base, "a-1", "log_monitor", 1000, 2000)
        run = mc.load_dir(self.base)[0]
        points = sorted(run["series"][("log_monitor", "uss_kb")].items())
        stats = mc.mt.window_stats(points, run["t_load"], run["t_load_end"])
        self.assertEqual(stats["idle"], 1000)
        self.assertEqual(stats["load"], 2000)

    def test_window_median_takes_the_median_across_repeats(self):
        write_run(self.base, "a-1", "log_monitor", 1000, 2000)
        write_run(self.base, "a-2", "log_monitor", 1000, 4000)
        runs = mc.load_dir(self.base)
        self.assertEqual(mc.window_median(runs, "log_monitor", "uss_kb", "load"), 3000)

    def test_missing_component_returns_none_not_zero(self):
        write_run(self.base, "a-1", "log_monitor", 1000, 2000)
        runs = mc.load_dir(self.base)
        self.assertIsNone(mc.window_median(runs, "runtime_env_agent", "uss_kb", "load"))
        self.assertEqual(mc.mib(None), "n/a")
        self.assertEqual(mc.delta_cell(None, 1024), "n/a")

    def test_run_without_window_file_is_skipped(self):
        write_run(self.base, "a-1", "log_monitor", 1000, 2000)
        write_run(self.base, "a-2", "log_monitor", 1000, 2000, with_window=False)
        self.assertEqual([r["tag"] for r in mc.load_dir(self.base)], ["a-1"])

    def test_total_median_sums_components_before_median(self):
        write_run(self.base, "a-1", "log_monitor", 1000, 2000)
        write_run(self.base, "a-1", "dashboard_agent", 1000, 500)
        runs = mc.load_dir(self.base)
        total = mc.total_median(
            runs, ["log_monitor", "dashboard_agent"], "uss_kb", "load"
        )
        self.assertEqual(total, 2500)

    def test_throughput_is_calls_over_duration(self):
        write_run(self.base, "a-1", "log_monitor", 1000, 2000, load_calls=7200)
        self.assertEqual(mc.load_throughput(self.base)["a-1"], (7200, 20.0))

    def test_worker_peak_counts_processes_inside_the_load_window(self):
        write_run(self.base, "a-1", "worker", 1000, 2000)
        run = mc.load_dir(self.base)[0]
        self.assertEqual(mc.worker_peak(run), 1)

    def test_render_table_reports_both_builds_and_the_delta(self):
        write_run(self.base, "a-1", "log_monitor", 2048, 2048)
        write_run(self.new, "a-1", "log_monitor", 1024, 1024)
        table = mc.build_table(
            mc.load_dir(self.base),
            "oss",
            mc.load_dir(self.new),
            "int",
            "log_monitor",
            "uss_kb",
            "USS",
        )
        self.assertIn("| log_monitor | USS |", table)
        self.assertIn("| 2.0 |", table)  # 2048 kB = 2.0 MiB
        self.assertIn("| 1.0 |", table)  # 1024 kB = 1.0 MiB
        self.assertIn("-1.0 MiB (-50.0%)", table)


if __name__ == "__main__":
    unittest.main()
