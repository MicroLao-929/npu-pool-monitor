#!/usr/bin/env python3
"""Migrate a legacy installation into the new local state directory.

Legacy paths (relative to --from):
  scripts/ascend_npu_hosts.json, scripts/ascend_npu_host_arch.json, .npu-pool/config.json
  and .npu-pool/{clusters.json,observations.sqlite3}
All machine-specific values come from the legacy files or CLI arguments; nothing is written to the repo.
"""
import argparse
import json
import os
import pathlib
import shutil
import sqlite3
import sys
import time
import uuid

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "src"))
from npu_pool.common.state import state_dir, write_json  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="src", required=True)
    ap.add_argument("--to", dest="dst", default=None)
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--ssh-user", default="root")
    ap.add_argument("--preferred", default=None)
    ap.add_argument("--last-resort", default="")
    ap.add_argument("--jump", action="append", default=[], help="host=user@jump (repeatable)")
    args = ap.parse_args(argv)
    src = pathlib.Path(args.src).expanduser().resolve()
    dst = pathlib.Path(args.dst).expanduser().resolve() if args.dst else state_dir()
    dst.mkdir(parents=True, exist_ok=True)
    legacy = src / ".npu-pool"
    hosts = json.loads((src / "scripts" / "ascend_npu_hosts.json").read_text(encoding="utf-8"))
    arch_path = src / "scripts" / "ascend_npu_host_arch.json"
    archs = json.loads(arch_path.read_text(encoding="utf-8")) if arch_path.exists() else {}
    last = {h for h in args.last_resort.split(",") if h}
    jumps = dict(item.split("=", 1) for item in args.jump)
    machines = []
    for host, container in hosts.items():
        machines.append(dict(host=host, arch=archs.get(host, "A5"),
            ssh=dict(user=args.ssh_user, port=22, jump=jumps.get(host), identity_file=None, auth="key", password_ref=None),
            container=container, container_image=None, enabled=True,
            preferred=(args.preferred == host), last_resort=(host in last), notes=""))
    write_json(dst / "machines.json", {"schema_version": 1, "machines": machines})
    write_json(dst / "settings.json", {
        "schema_version": 1, "default_arch": "A5",
        "service": {"port": 18868, "instance_id": "local-" + uuid.uuid4().hex[:12]},
        "ssh": {"identity_file": None, "known_hosts": None},
        "remote": {"lock_path": "/run/lock/npu-pool.lock", "owner_path": "/run/lock/npu-pool.owner"},
        "arch_profiles": {
            "A5": {"model": "Ascend950DT", "workdir": args.workdir, "npu_slots": 8},
            "A3": {"model": "Ascend910", "workdir": args.workdir, "npu_slots": 8, "chips_per_npu": 2}}})
    for name in ("config.json", "clusters.json"):
        if (legacy / name).exists():
            shutil.copy2(legacy / name, dst / name)
    db = legacy / "observations.sqlite3"
    if db.exists():
        a = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
        b = sqlite3.connect(str(dst / "observations.sqlite3"))
        a.backup(b)
        b.close(); a.close()
    kh = pathlib.Path.home() / ".ssh" / "known_hosts"
    if kh.exists():
        shutil.copy2(kh, dst / "known_hosts")
    print(f"migrated {len(machines)} machines to {dst}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
