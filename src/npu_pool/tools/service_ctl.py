#!/usr/bin/env python3
"""Service lifecycle helper used by start-service.bat / bin wrappers."""
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from ..common import registry
from ..common.state import read_json, state_dir


def _health():
    port = registry.service_port()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(f"http://127.0.0.1:{port}/health", timeout=2) as response:
            return json.load(response)
    except Exception:
        return None


def cmd_status(args):
    health = _health()
    if not health:
        print("down")
        return 1
    print(f"up pid={health.get('pid')} url={health.get('url')} state_dir_id={health.get('state_dir_id')}")
    return 0


def cmd_start(args):
    health = _health()
    if health:
        print(f"already running pid={health.get('pid')} url={health.get('url')}")
        return 0
    repo = Path(__file__).resolve().parents[3]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo / "src") + os.pathsep + env.get("PYTHONPATH", "")
    flags = 0
    if os.name == "nt":
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    subprocess.Popen([sys.executable, "-m", "npu_pool.server.main"], cwd=str(repo), env=env,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     creationflags=flags, close_fds=True)
    deadline = time.time() + 10
    while time.time() < deadline:
        health = _health()
        if health:
            print(f"up pid={health.get('pid')} url={health.get('url')}")
            return 0
        time.sleep(0.25)
    print("service did not start; see service.log in state dir")
    return 2


def cmd_stop(args):
    info = read_json(state_dir() / "service.json", {}) or {}
    pid = info.get("pid")
    if not pid:
        print("no service.json")
        return 1
    if os.name == "nt":
        ps = ("$p=Get-CimInstance Win32_Process -Filter 'ProcessId=" + str(int(pid)) + "' -ErrorAction SilentlyContinue;"
              "if($p -and $p.CommandLine -match 'npu_pool\\.server\\.main'){Stop-Process -Id " + str(int(pid)) + " -Force; exit 0} else {exit 3}")
        rc = subprocess.call(["powershell", "-NoProfile", "-Command", ps])
        if rc != 0:
            print("PID does not belong to this service or is gone")
            return 1
    else:
        try:
            cmdline = Path(f"/proc/{int(pid)}/cmdline").read_bytes()
            if b"npu_pool.server.main" not in cmdline:
                print("PID does not belong to this service"); return 1
            os.kill(int(pid), 15)
        except OSError:
            print("service process not found"); return 1
    print(f"stopped pid={pid}")
    return 0


def main(argv=None):
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["start", "status", "stop"])
    args = p.parse_args(argv)
    return {"start": cmd_start, "status": cmd_status, "stop": cmd_stop}[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
