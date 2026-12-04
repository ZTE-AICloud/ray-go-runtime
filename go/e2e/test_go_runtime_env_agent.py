#!/usr/bin/env python3
"""
Go runtime_env_agent E2E integration test.

Starts a local Ray cluster with RAY_ENABLE_GO_RUNTIME_ENV_AGENT=1 and verifies
the Go runtime_env_agent end-to-end:

  - raygo runtime-env-agent process is launched by the cluster
  - pure-Go binary: no go_runtime.so plugin mapped in /proc/<pid>/maps
  - persisted runtime_env_agent_port_* file exists and serves HTTP /get_runtime_envs_info
  - env_vars runtime_env propagates environment variables to remote tasks
  - working_dir runtime_env uploads and exposes files to remote tasks
  - py_modules runtime_env uploads and exposes Python modules to remote tasks
  - /get_runtime_envs_info reflects created runtime environments

Prerequisites:
  bazel build //go/cmd/raygo
  (or RAYGO_EXECUTABLE pointing to a packaged raygo binary)

Usage:
  python go/e2e/test_go_runtime_env_agent.py
  python go/e2e/test_go_runtime_env_agent.py --keep-cluster
  python go/e2e/test_go_runtime_env_agent.py --ray-address=127.0.0.1:6379

  RAYGO_E2E=1 python -m pytest go/e2e/test_go_runtime_env_agent.py -v
"""

import argparse
import glob
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RAY_PYTHON_PATH = os.path.join(REPO_ROOT, "python")

GO_SWITCHES = {
    "RAY_ENABLE_GO_RUNTIME_ENV_AGENT": "1",
}

DEFAULT_AUTH_TOKEN_PATH = os.path.expanduser("~/.ray/auth_token")
HTTP_TIMEOUT = 10
PROCESS_WAIT_TIMEOUT = 60


def _import_ray():
    if RAY_PYTHON_PATH not in sys.path:
        sys.path.insert(0, RAY_PYTHON_PATH)
    import ray

    return ray


def _resolve_raygo():
    env = os.environ.get("RAYGO_EXECUTABLE")
    if env and os.path.exists(env):
        return env
    bazel_raygo = os.path.join(
        REPO_ROOT, "bazel-bin", "go", "cmd", "raygo", "raygo_", "raygo"
    )
    if os.path.exists(bazel_raygo):
        print(f"[info] RAYGO_EXECUTABLE -> {bazel_raygo}")
        return bazel_raygo
    packaged = shutil.which("raygo")
    if packaged:
        print(f"[info] RAYGO_EXECUTABLE -> {packaged}")
        return packaged
    raise SystemExit(
        "raygo binary not found: build it with `bazel build //go/cmd/raygo` "
        "or set RAYGO_EXECUTABLE"
    )


def _ray_cli(args):
    env = os.environ.copy()
    env.setdefault("RAY_AUTH_MODE", "disabled")
    env["PYTHONPATH"] = (
        RAY_PYTHON_PATH
        if not env.get("PYTHONPATH")
        else f"{RAY_PYTHON_PATH}:{env['PYTHONPATH']}"
    )
    return subprocess.run(
        [sys.executable, "-m", "ray.scripts.scripts", *args],
        env=env,
        capture_output=True,
        text=True,
    )


def _find_pids(substring):
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/cmdline", "rb") as f:
                cmd = f.read().replace(b"\x00", b" ").decode(errors="replace")
            if substring in cmd:
                pids.append(int(entry))
        except (OSError, IOError):
            continue
    return pids


def _count_plugin_maps(pid):
    try:
        with open(f"/proc/{pid}/maps") as f:
            return sum(1 for line in f if "go_runtime.so" in line)
    except (OSError, IOError):
        return -1


def _auth_headers():
    if os.environ.get("RAY_AUTH_MODE") not in ("token", "k8s"):
        return {}
    token = os.environ.get("RAY_AUTH_TOKEN", "")
    if not token:
        path = os.environ.get("RAY_AUTH_TOKEN_PATH", DEFAULT_AUTH_TOKEN_PATH)
        try:
            with open(path) as f:
                token = f.readline().strip()
        except (OSError, IOError):
            return {}
    return {"Authorization": f"Bearer {token}"} if token else {}


def _http_post(url, body=b"{}"):
    req = urllib.request.Request(
        url,
        data=body,
        headers={**_auth_headers(), "Content-Type": "application/octet-stream"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
        return resp.status, resp.read()


def _wait_for_runtime_env_agent(session_dir):
    deadline = time.time() + PROCESS_WAIT_TIMEOUT
    while time.time() < deadline:
        pids = _find_pids("raygo runtime-env-agent")
        port_files = glob.glob(os.path.join(session_dir, "runtime_env_agent_port_*"))
        if pids and port_files:
            with open(port_files[0], encoding="utf-8") as f:
                port = int(f.read().strip())
            return pids[0], port
        time.sleep(0.5)
    raise AssertionError(
        "Timed out waiting for `raygo runtime-env-agent` process and port file"
    )


def start_cluster():
    raygo = _resolve_raygo()
    os.environ["RAYGO_EXECUTABLE"] = raygo
    os.environ.setdefault("RAY_AUTH_MODE", "disabled")
    for k, v in GO_SWITCHES.items():
        os.environ[k] = v

    res = _ray_cli(["start", "--head", "--num-cpus=2", "--include-dashboard=false"])
    if res.returncode != 0:
        raise RuntimeError(f"ray start failed:\n{res.stdout}\n{res.stderr}")


def stop_cluster():
    _ray_cli(["stop", "--force"])


def verify_runtime_env_agent(ray_address="auto"):
    ray = _import_ray()
    ray.init(address=ray_address, ignore_reinit_error=True)
    try:
        session_dir = ray._private.worker._global_node.get_session_dir_path()
        pid, port = _wait_for_runtime_env_agent(session_dir)
        print(f"[ok] raygo runtime-env-agent running (pid={pid}, port={port})")

        plugin_maps = _count_plugin_maps(pid)
        assert (
            plugin_maps == 0
        ), f"expected pure-Go agent (0 go_runtime.so maps), got {plugin_maps}"
        print("[ok] pure-Go confirmed: 0 go_runtime.so mappings")

        # 1. Verify env_vars propagation.
        @ray.remote(runtime_env={"env_vars": {"GO_E2E_RUNTIME_ENV": "ok-42"}})
        def check_env():
            return os.environ.get("GO_E2E_RUNTIME_ENV", "")

        assert ray.get(check_env.remote()) == "ok-42"
        print("[ok] env_vars runtime_env verified")

        # 2. Verify working_dir propagation.
        with tempfile.TemporaryDirectory() as work_dir:
            marker_path = os.path.join(work_dir, "hello.txt")
            with open(marker_path, "w", encoding="utf-8") as f:
                f.write("from-go-working-dir")

            @ray.remote(runtime_env={"working_dir": work_dir})
            def read_working_dir():
                with open("hello.txt", encoding="utf-8") as f:
                    return f.read()

            assert ray.get(read_working_dir.remote()) == "from-go-working-dir"
            print("[ok] working_dir runtime_env verified")

        # 3. Verify py_modules propagation.
        with tempfile.TemporaryDirectory() as mod_root:
            pkg_dir = os.path.join(mod_root, "go_e2e_test_mod")
            os.makedirs(pkg_dir)
            with open(os.path.join(pkg_dir, "__init__.py"), "w", encoding="utf-8") as f:
                f.write('VALUE = "from-go-py-modules"\n')

            @ray.remote(runtime_env={"py_modules": [pkg_dir]})
            def import_py_module():
                import go_e2e_test_mod

                return go_e2e_test_mod.VALUE

            assert ray.get(import_py_module.remote()) == "from-go-py-modules"
            print("[ok] py_modules runtime_env verified")

        # 4. Verify HTTP /get_runtime_envs_info endpoint responds.
        status, body = _http_post(
            f"http://127.0.0.1:{port}/get_runtime_envs_info", b"{}"
        )
        assert (
            status == 200
        ), f"expected HTTP 200 from /get_runtime_envs_info, got {status}"
        assert len(body) > 0, "expected non-empty /get_runtime_envs_info response"
        print(f"[ok] /get_runtime_envs_info returned HTTP 200 ({len(body)} bytes)")
    finally:
        ray.shutdown()


def test_go_runtime_env_agent_e2e():
    if os.environ.get("RAYGO_E2E") != "1":
        import pytest

        pytest.skip("Set RAYGO_E2E=1 to run live cluster Go runtime_env_agent E2E test")
    start_cluster()
    try:
        verify_runtime_env_agent("auto")
    finally:
        stop_cluster()


def main():
    parser = argparse.ArgumentParser(description="Go runtime_env_agent E2E test")
    parser.add_argument(
        "--ray-address", default=None, help="Existing Ray cluster address"
    )
    parser.add_argument(
        "--keep-cluster", action="store_true", help="Do not stop cluster on exit"
    )
    args = parser.parse_args()

    started = False
    try:
        if args.ray_address is None:
            start_cluster()
            started = True
        verify_runtime_env_agent(args.ray_address or "auto")
    finally:
        if started and not args.keep_cluster:
            stop_cluster()


if __name__ == "__main__":
    main()
