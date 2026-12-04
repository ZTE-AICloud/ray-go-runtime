import csv
import os
import tempfile
import unittest

from mem_sampler import (
    Context,
    classify,
    list_pids,
    process_row,
    read_cgroup,
    read_ppid,
    read_smaps_rollup,
    read_status,
    run,
    sample_once,
    uss_kb,
)


def _write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


class TestClassify(unittest.TestCase):
    def test_go_log_monitor(self):
        self.assertEqual(
            classify(
                ["raygo", "log-monitor", "--session-dir=/tmp/ray"],
                "raygo",
                "/opt/ray/go/cmd/raygo",
            ),
            "log_monitor",
        )

    def test_go_runtime_env_agent(self):
        self.assertEqual(
            classify(
                ["raygo", "runtime-env-agent", "--runtime-env-agent-port=1"],
                "raygo",
                "/opt/ray/go/cmd/raygo",
            ),
            "runtime_env_agent",
        )

    def test_go_dashboard_agent_is_not_dashboard_head(self):
        # The single most fragile rule: dashboard-agent must be tested before the
        # bare dashboard subcommand, or every component row is shifted.
        self.assertEqual(
            classify(
                ["raygo", "dashboard-agent", "--node-id-hex=ab"],
                "raygo",
                "/opt/ray/go/cmd/raygo",
            ),
            "dashboard_agent",
        )

    def test_go_dashboard_head(self):
        self.assertEqual(
            classify(
                ["raygo", "dashboard", "--host=0.0.0.0"],
                "raygo",
                "/opt/ray/go/cmd/raygo",
            ),
            "dashboard_head",
        )

    def test_go_autoscaler_monitor(self):
        self.assertEqual(
            classify(
                ["raygo", "monitor", "--logs-dir=/tmp/ray"],
                "raygo",
                "/opt/ray/go/cmd/raygo",
            ),
            "autoscaler_monitor",
        )

    def test_go_worker_by_subcommand(self):
        self.assertEqual(
            classify(
                ["raygo", "defaultworker", "--language=GO"],
                "raygo",
                "/opt/ray/go/cmd/raygo",
            ),
            "worker",
        )

    def test_python_log_monitor(self):
        self.assertEqual(
            classify(
                ["python3", "-u", "/opt/ray/_private/log_monitor.py"],
                "python3",
                "/usr/bin/python3",
            ),
            "log_monitor",
        )

    def test_python_dashboard_agent_script_path(self):
        self.assertEqual(
            classify(
                [
                    "python3",
                    "-u",
                    "/opt/ray/dashboard/agent.py",
                    "--node-ip-address=1.2.3.4",
                ],
                "python3",
                "/usr/bin/python3",
            ),
            "dashboard_agent",
        )

    def test_python_dashboard_agent_rewritten_title(self):
        # dashboard/agent.py calls setproctitle("ray::DashboardAgent") at startup,
        # so the script path is gone by the time the sampler looks at it.
        self.assertEqual(
            classify(
                ["ray::DashboardAgent"], "ray::Dashboard", "/opt/python/python3.11"
            ),
            "dashboard_agent",
        )

    def test_python_runtime_env_agent_script_path(self):
        # The real script path is _private/runtime_env/agent/main.py; there is no
        # file named runtime_env_agent.py, so matching that name never fires.
        self.assertEqual(
            classify(
                ["python3", "-u", "/opt/ray/_private/runtime_env/agent/main.py"],
                "python3",
                "/usr/bin/python3",
            ),
            "runtime_env_agent",
        )

    def test_python_runtime_env_agent_rewritten_title(self):
        self.assertEqual(
            classify(
                ["ray::RuntimeEnvAgent"], "ray::RuntimeEnv", "/opt/python/python3.11"
            ),
            "runtime_env_agent",
        )

    def test_agent_titles_are_not_workers(self):
        # A generic "ray::" prefix -> worker rule would swallow both agents and
        # silently drop the whole Python arm's component data.
        for title, expected in (
            ("ray::DashboardAgent", "dashboard_agent"),
            ("ray::RuntimeEnvAgent", "runtime_env_agent"),
        ):
            self.assertNotEqual(classify([title], title[:15], ""), "worker", title)
            self.assertEqual(classify([title], title[:15], ""), expected, title)

    def test_python_dashboard_head(self):
        self.assertEqual(
            classify(
                ["python3", "/opt/ray/dashboard/dashboard.py"],
                "python3",
                "/usr/bin/python3",
            ),
            "dashboard_head",
        )

    def test_python_worker_by_script(self):
        self.assertEqual(
            classify(
                ["python3", "/opt/ray/workers/default_worker.py"],
                "python3",
                "/usr/bin/python3",
            ),
            "worker",
        )

    def test_worker_with_rewritten_proctitle(self):
        # After SetTitle a Go worker's argv is only ray::IDLE; it must still be a worker.
        self.assertEqual(
            classify(["ray::IDLE"], "ray::IDLE", "/opt/ray/go/cmd/raygo"), "worker"
        )
        self.assertEqual(
            classify(["ray::Counter.inc"], "ray::Counter.inc", "/usr/bin/python3"),
            "worker",
        )

    def test_raylet_and_gcs(self):
        self.assertEqual(
            classify(["/opt/ray/raylet"], "raylet", "/opt/ray/raylet"), "raylet"
        )
        self.assertEqual(
            classify(["/opt/ray/gcs_server"], "gcs_server", "/opt/ray/gcs_server"),
            "gcs_server",
        )

    def test_sampler_itself(self):
        self.assertEqual(
            classify(
                ["python3", "/tmp/mem_sampler.py", "--out=/tmp/a.csv"],
                "python3",
                "/usr/bin/python3",
            ),
            "sampler",
        )

    def test_raylet_whose_argv_embeds_child_commands(self):
        # The raylet receives every child command line as a flag value. Matching
        # the joined argv classifies the raylet as a child and drops the control
        # group from the comparison.
        argv = [
            "/home/oes/.local/lib/python3.11/site-packages/ray/core/src/ray/raylet/raylet",
            "--raylet_socket_name=/tmp/ray/session/sockets/raylet",
            "--python_worker_command=/opt/python/bin/python3 "
            "/home/oes/.local/lib/python3.11/site-packages/ray/_private/workers/default_worker.py",
            "--go_worker_command=/opt/python/bin/python3 "
            "/home/oes/.local/lib/python3.11/site-packages/ray/go/cmd/raygo defaultworker --language=GO",
            "--dashboard_agent_command=/opt/python/bin/python3 -u "
            "/home/oes/.local/lib/python3.11/site-packages/ray/dashboard/agent.py --grpc-port=0",
            "--runtime_env_agent_command=/opt/python/bin/python3 -u "
            "/home/oes/.local/lib/python3.11/site-packages/ray/_private/runtime_env/agent/main.py",
        ]
        self.assertEqual(
            classify(
                argv,
                "raylet",
                "/home/oes/.local/lib/python3.11/site-packages/ray/core/src/ray/raylet/raylet",
            ),
            "raylet",
        )

    def test_raylet_without_readable_exe(self):
        self.assertEqual(
            classify(["/opt/ray/raylet", "--head"], "raylet", ""), "raylet"
        )

    def test_ray_start_supervisor(self):
        argv = [
            "/opt/python/bin/python3",
            "/home/oes/.local/bin/ray",
            "start",
            "--memory=6442450944",
            "--block",
            "--num-cpus=2",
        ]
        self.assertEqual(
            classify(argv, "ray", "/opt/python/bin/python3.11"), "ray_start"
        )

    def test_harness_scripts_count_as_sampler(self):
        for script in (
            "mem_precheck.py",
            "mem_proof.py",
            "mem_gates.py",
            "mem_load_gen.py",
        ):
            self.assertEqual(
                classify(["python3", "/tmp/" + script], "python3", "/usr/bin/python3"),
                "sampler",
                script,
            )

    def test_go_setup_worker_is_its_own_category(self):
        self.assertEqual(
            classify(
                ["raygo", "setup_worker", "--language=PYTHON"],
                "raygo",
                "/opt/ray/go/cmd/raygo",
            ),
            "other",
        )

    def test_unknown_is_other_not_dropped(self):
        self.assertEqual(
            classify(["bash", "-c", "sleep 1"], "bash", "/bin/bash"), "other"
        )


class TestProcParsing(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_read_status(self):
        _write(
            os.path.join(self.root, "42", "status"),
            "Name:\tpython3\nVmRSS:\t  20480 kB\nVmHWM:\t  30000 kB\n",
        )
        got = read_status(42, self.root)
        self.assertEqual(got["vmrss_kb"], 20480)
        self.assertEqual(got["vmhwm_kb"], 30000)

    def test_missing_pid_returns_none_not_zero(self):
        self.assertIsNone(read_status(9999, self.root))
        self.assertIsNone(read_smaps_rollup(9999, self.root))

    def test_smaps_rollup_parse_and_uss(self):
        _write(
            os.path.join(self.root, "42", "smaps_rollup"),
            "55d0-7ffc ---p 00000000 00:00 0\n"
            "Rss:               20000 kB\n"
            "Pss:               12000 kB\n"
            "Pss_Anon:          10000 kB\n"
            "Shared_Clean:       2000 kB\n"
            "Private_Clean:       500 kB\n"
            "Private_Dirty:      7500 kB\n"
            "Private_Hugetlb:       0 kB\n"
            "Swap:                  0 kB\n",
        )
        got = read_smaps_rollup(42, self.root)
        self.assertEqual(got["pss_kb"], 12000)
        self.assertEqual(got["private_dirty_kb"], 7500)
        self.assertEqual(uss_kb(got), 8000)

    def test_uss_is_none_when_smaps_unreadable(self):
        # Permission denied must yield None, never 0.
        self.assertIsNone(uss_kb(None))

    def test_list_pids(self):
        for pid in (1, 42, 300):
            os.makedirs(os.path.join(self.root, str(pid)))
        os.makedirs(os.path.join(self.root, "self"))
        os.makedirs(os.path.join(self.root, "net"))
        self.assertEqual(sorted(list_pids(self.root)), [1, 42, 300])

    def test_cgroup_v2(self):
        cg = os.path.join(self.root, "cg")
        _write(os.path.join(cg, "memory.current"), "123456789\n")
        _write(os.path.join(cg, "memory.peak"), "222222222\n")
        _write(
            os.path.join(cg, "memory.stat"),
            "anon 111111\nfile 22222\nkernel 3333\nslab 4444\n",
        )
        got = read_cgroup(cg)
        self.assertEqual(got["mem_current_bytes"], 123456789)
        self.assertEqual(got["mem_peak_bytes"], 222222222)
        self.assertEqual(got["mem_anon_bytes"], 111111)
        self.assertEqual(got["mem_kernel_bytes"], 3333)
        self.assertEqual(got["mem_slab_bytes"], 4444)

    def test_cgroup_absent_returns_none(self):
        self.assertIsNone(read_cgroup(os.path.join(self.root, "nope")))

    def test_cgroup_v1(self):
        # The target cluster runs a legacy v1 hierarchy with the container's own
        # memory controller mounted at <root>/memory.
        v1 = os.path.join(self.root, "cg1", "memory")
        _write(os.path.join(v1, "memory.usage_in_bytes"), "323399680\n")
        _write(os.path.join(v1, "memory.max_usage_in_bytes"), "339034112\n")
        _write(os.path.join(v1, "memory.kmem.usage_in_bytes"), "777\n")
        _write(
            os.path.join(v1, "memory.stat"),
            "cache 12165120\nrss 310751232\ntotal_cache 12165120\ntotal_rss 310751232\n",
        )
        got = read_cgroup(os.path.join(self.root, "cg1"))
        self.assertEqual(got["mem_current_bytes"], 323399680)
        self.assertEqual(got["mem_peak_bytes"], 339034112)
        self.assertEqual(got["mem_anon_bytes"], 310751232)
        self.assertEqual(got["mem_file_bytes"], 12165120)
        self.assertEqual(got["mem_kernel_bytes"], 777)

    def test_cgroup_v2_wins_when_both_layouts_exist(self):
        root = os.path.join(self.root, "cgboth")
        _write(os.path.join(root, "memory.current"), "100\n")
        _write(os.path.join(root, "memory.stat"), "anon 60\n")
        _write(os.path.join(root, "memory", "memory.usage_in_bytes"), "999\n")
        got = read_cgroup(root)
        self.assertEqual(got["mem_current_bytes"], 100)


def _fake_proc(root, pid, argv, comm, smaps=True, ppid=None):
    d = os.path.join(root, str(pid))
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "cmdline"), "wb") as f:
        f.write(b"\x00".join(a.encode() for a in argv) + b"\x00")
    with open(os.path.join(d, "comm"), "w") as f:
        f.write(comm + "\n")
    if ppid is not None:
        with open(os.path.join(d, "stat"), "w") as f:
            f.write("%d (%s) S %d 1 1 0 -1 4194560\n" % (pid, comm, ppid))
    with open(os.path.join(d, "status"), "w") as f:
        f.write("Name:\t%s\nVmRSS:\t  1024 kB\nVmHWM:\t  2048 kB\n" % comm)
    if smaps:
        with open(os.path.join(d, "smaps_rollup"), "w") as f:
            f.write(
                "Pss:  600 kB\nPrivate_Clean: 100 kB\nPrivate_Dirty: 400 kB\n"
                "Private_Hugetlb: 0 kB\nShared_Clean: 50 kB\nSwap: 0 kB\n"
            )


class TestSampling(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.ctx = Context(
            arm="a",
            repeat=1,
            scenario="idle",
            phase="startup_30s",
            pod="p",
            node="n",
            proc_root=self.root,
            cgroup_root=os.path.join(self.root, "cg"),
            interval=1.0,
            duration=0.0,
            out_path=os.path.join(self.root, "out.csv"),
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_process_row_fields(self):
        _fake_proc(self.root, 42, ["raygo", "log-monitor"], "raygo")
        row = process_row(self.ctx, 42)
        self.assertEqual(row["category"], "log_monitor")
        self.assertEqual(row["uss_kb"], 500)
        self.assertEqual(row["pss_kb"], 600)
        self.assertEqual(row["rss_kb"], 1024)
        self.assertEqual(row["pid"], 42)
        self.assertEqual(row["arm"], "a")
        self.assertEqual(row["cmdline"], "raygo log-monitor")

    def test_process_row_none_when_gone(self):
        self.assertIsNone(process_row(self.ctx, 9999))

    def test_unreadable_smaps_keeps_uss_empty(self):
        _fake_proc(self.root, 43, ["raygo", "dashboard-agent"], "raygo", smaps=False)
        row = process_row(self.ctx, 43)
        self.assertIsNone(row["uss_kb"])

    def test_sample_once_includes_cgroup_row(self):
        _fake_proc(self.root, 42, ["raygo", "log-monitor"], "raygo")
        _write(os.path.join(self.root, "cg", "memory.current"), "99999\n")
        _write(os.path.join(self.root, "cg", "memory.stat"), "anon 50000\n")
        rows = sample_once(self.ctx)
        cats = [r["category"] for r in rows]
        self.assertIn("__cgroup__", cats)
        self.assertIn("log_monitor", cats)
        cg = [r for r in rows if r["category"] == "__cgroup__"][0]
        self.assertEqual(cg["mem_current_bytes"], 99999)

    def test_all_rows_of_one_sample_share_a_timestamp(self):
        # The cgroup row is joined to the process rows by epoch_ms.
        _fake_proc(self.root, 42, ["raygo", "log-monitor"], "raygo")
        _fake_proc(self.root, 43, ["raygo", "dashboard-agent"], "raygo")
        _write(os.path.join(self.root, "cg", "memory.current"), "99999\n")
        rows = sample_once(self.ctx)
        self.assertEqual(len({r["epoch_ms"] for r in rows}), 1)
        self.assertEqual(len(rows), 3)

    def test_run_writes_exactly_the_requested_number_of_samples(self):
        _fake_proc(self.root, 42, ["raygo", "log-monitor"], "raygo")
        _write(os.path.join(self.root, "cg", "memory.current"), "99999\n")
        self.ctx.interval = 0.01
        self.ctx.duration = 0.05
        self.assertEqual(run(self.ctx), 0)
        with open(self.ctx.out_path) as f:
            proc_rows = list(csv.DictReader(f))
        self.assertEqual(len(proc_rows), 5)
        with open(self.ctx.out_path.replace(".csv", ".cgroup.csv")) as f:
            self.assertEqual(len(list(csv.DictReader(f))), 5)


class TestHeadProcessAttribution(unittest.TestCase):
    """The head runs processes the worker never sees; each must keep its own row."""

    DASHBOARD = [
        "/opt/python/bin/python3",
        "/opt/ray/python/ray/dashboard/dashboard.py",
    ]
    FORKSERVER = [
        "/opt/python/bin/python3",
        "-c",
        "from multiprocessing.forkserver import main; main(25, 27)",
    ]
    TRACKER = [
        "/opt/python/bin/python3",
        "-c",
        "from multiprocessing.resource_tracker import main;main(25)",
    ]

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.ctx = Context(
            arm="a",
            repeat=1,
            scenario="idle",
            phase="startup_30s",
            pod="p",
            node="n",
            proc_root=self.root,
            cgroup_root=os.path.join(self.root, "cg"),
            interval=1.0,
            duration=0.0,
            out_path=os.path.join(self.root, "out.csv"),
        )
        _write(os.path.join(self.root, "cg", "memory.current"), "1000\n")

    def tearDown(self):
        self.tmp.cleanup()

    def _categories(self):
        return {
            r["pid"]: r["category"]
            for r in sample_once(self.ctx)
            if r["category"] != "__cgroup__"
        }

    def test_dashboard_module_processes_join_the_dashboard_head(self):
        _fake_proc(self.root, 118, self.DASHBOARD, "python3", ppid=1)
        _fake_proc(
            self.root,
            901,
            ["ray-dashboard-MetricsHead-0 (/opt/python/bin/python3 -c x)"],
            "ray-dashboard-M",
            ppid=118,
        )
        _fake_proc(
            self.root,
            902,
            ["ray-dashboard-NodeHead-0 (/opt/python/bin/python3 -c x)"],
            "ray-dashboard-N",
            ppid=118,
        )
        cats = self._categories()
        self.assertEqual(cats[118], "dashboard_head")
        self.assertEqual(cats[901], "dashboard_head")
        self.assertEqual(cats[902], "dashboard_head")

    def test_forkserver_and_tracker_follow_the_dashboard(self):
        _fake_proc(self.root, 118, self.DASHBOARD, "python3", ppid=1)
        _fake_proc(self.root, 223, self.FORKSERVER, "python3", ppid=118)
        _fake_proc(self.root, 222, self.TRACKER, "python3", ppid=223)
        cats = self._categories()
        self.assertEqual(cats[223], "dashboard_head")
        self.assertEqual(cats[222], "dashboard_head")

    def test_helper_under_a_task_is_attributed_to_the_task(self):
        _fake_proc(self.root, 300, ["ray::IDLE"], "ray::IDLE", ppid=1)
        _fake_proc(self.root, 301, self.TRACKER, "python3", ppid=300)
        cats = self._categories()
        self.assertEqual(cats[300], "worker")
        self.assertEqual(cats[301], "worker")

    def test_health_probe_stays_unclassified(self):
        _fake_proc(self.root, 118, self.DASHBOARD, "python3", ppid=1)
        _fake_proc(
            self.root,
            400,
            [
                "python3",
                "-c",
                'import requests, sys; exit(0 if "success" in requests.get(x))',
            ],
            "python3",
            ppid=118,
        )
        cats = self._categories()
        self.assertEqual(cats[400], "other")

    def test_client_server_is_its_own_component(self):
        _fake_proc(
            self.root,
            117,
            [
                "/opt/python/bin/python3",
                "-m",
                "ray.util.client.server",
                "--address=10.0.0.1:6379",
            ],
            "python3",
            ppid=1,
        )
        self.assertEqual(self._categories()[117], "client_server")


class TestPpidParsing(unittest.TestCase):
    def test_comm_may_contain_spaces_and_parentheses(self):
        with tempfile.TemporaryDirectory() as root:
            d = os.path.join(root, "77")
            os.makedirs(d)
            _write(
                os.path.join(d, "stat"), "77 (ray (x) worker) S 42 1 1 0 -1 4194560\n"
            )
            self.assertEqual(read_ppid(77, root), 42)

    def test_missing_process_returns_none(self):
        self.assertIsNone(read_ppid(9999, "/proc"))


class TestCpuSampling(unittest.TestCase):
    def test_read_cpu_ticks_parses_utime_plus_stime(self):
        from mem_sampler import read_cpu_ticks

        with tempfile.TemporaryDirectory() as root:
            d = os.path.join(root, "88")
            os.makedirs(d)
            # fields after ')': state(0) ppid(1) ... utime(11)=150 stime(12)=50
            fields = [
                "S",
                "1",
                "1",
                "1",
                "0",
                "-1",
                "0",
                "0",
                "0",
                "0",
                "0",
                "150",
                "50",
            ]
            _write(
                os.path.join(d, "stat"),
                "88 (ray (worker) 1) " + " ".join(fields) + "\n",
            )
            self.assertEqual(read_cpu_ticks(88, root), 200)

    def test_compute_cpu_pct_delta(self):
        from mem_sampler import compute_cpu_pct

        prev = {}
        r1 = [
            {
                "category": "dashboard_head",
                "pid": 10,
                "epoch_ms": 1000,
                "cpu_ticks": 100,
                "cpu_pct": None,
            }
        ]
        compute_cpu_pct(r1, prev, clk_tck=100)
        self.assertIsNone(r1[0]["cpu_pct"])

        r2 = [
            {
                "category": "dashboard_head",
                "pid": 10,
                "epoch_ms": 2000,
                "cpu_ticks": 150,
                "cpu_pct": None,
            }
        ]
        compute_cpu_pct(r2, prev, clk_tck=100)
        self.assertEqual(r2[0]["cpu_pct"], 50.0)

    def test_main_accepts_soak_scenario(self):
        import csv

        import mem_sampler

        with tempfile.TemporaryDirectory() as root:
            out_csv = os.path.join(root, "soak.csv")
            rc = mem_sampler.main(
                [
                    "--out",
                    out_csv,
                    "--arm",
                    "b",
                    "--repeat",
                    "1",
                    "--scenario",
                    "soak",
                    "--phase",
                    "load",
                    "--interval",
                    "0.05",
                    "--duration",
                    "0.01",
                    "--proc-root",
                    root,
                    "--cgroup-root",
                    os.path.join(root, "missing_cgroup"),
                ]
            )
            self.assertEqual(rc, 0)
            self.assertTrue(os.path.exists(out_csv))
            with open(out_csv, newline="", encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
            self.assertEqual(rows, [])


if __name__ == "__main__":
    unittest.main()
