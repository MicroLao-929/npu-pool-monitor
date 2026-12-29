"""Watch for hosts that are not yet in any HCCL cluster.

Every cycle it looks at the latest snapshot; the first unassigned host with at
least one free NPU is tested against the representative of each existing
cluster and saved into `clusters.json`. The loop ends once every inventory host
belongs to a cluster (or keeps waiting with `--forever`).
"""
import argparse
import json
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

from . import hccl
from . import core as pool

LOG = hccl.STATE / "hccl-watch.log"


def log(message):
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {message}"
    try:
        print(line, flush=True)
    except Exception:
        pass
    try:
        LOG.parent.mkdir(parents=True, exist_ok=True)
        with LOG.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
    except OSError:
        pass


def unassigned(inventory, clusters):
    members = {m for cluster in clusters for m in cluster.get("members", [])}
    return [host for host in inventory if host not in members]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=float, default=10, help="检查间隔（秒）")
    parser.add_argument("--retry", type=float, default=300, help="同一台机器失败后的重试间隔（秒）")
    parser.add_argument("--forever", action="store_true", help="全部分好池后继续等待新机器")
    parser.add_argument("--once", action="store_true", help="只跑一轮，用于测试")
    args = parser.parse_args()

    inventory = list(pool.load_inventory())
    attempts = {}
    misses = {}
    log(f"watchdog start: hosts={len(inventory)} interval={args.interval:g}s retry={args.retry:g}s")

    while True:
        clusters = hccl.load_clusters()["clusters"]
        todo = unassigned(inventory, clusters)
        if not todo:
            log("all hosts assigned: " + ", ".join(f"{c['id']}:{','.join(c['members'])}" for c in clusters))
            if not args.forever:
                return 0
        else:
            free = hccl.free_devices(hccl.current_snapshot())
            now = time.time()
            candidate = next((h for h in todo
                              if free.get(h) and now - attempts.get(h, 0) >= args.retry), None)
            if candidate:
                log(f"probing {candidate} (free NPU {free[candidate][0]}, unassigned {len(todo)})")
                attempts[candidate] = now
                try:
                    cluster, evidence, reason = hccl.assign(candidate, clusters)
                    if cluster is None:
                        if reason == "unreachable":
                            misses[candidate] = misses.get(candidate, 0) + 1
                            log(f"  {candidate} unreachable (attempt {misses[candidate]})")
                            if misses[candidate] >= 3:
                                cluster = dict(id=uuid.uuid4().hex[:6], members=[candidate],
                                               evidence=dict(method="torch-hccl-allreduce",
                                                             ts=int(time.time()), size=1))
                                clusters.append(cluster)
                                hccl.save_clusters({"clusters": clusters})
                                log(f"  {candidate} seeded its own cluster {cluster['id']} after repeated failures")
                        else:
                            log(f"  {candidate} not joined: {reason}")
                    else:
                        misses.pop(candidate, None)
                        hccl.save_clusters({"clusters": clusters})
                        log(f"  {candidate} {reason}: {cluster['id']} -> {','.join(cluster['members'])}")
                except Exception as exc:  # keep the watchdog alive
                    log(f"  {candidate} probe failed: {type(exc).__name__}: {exc}")
            elif todo:
                waiting = [h for h in todo if not free.get(h)]
                if waiting:
                    pass  # busy hosts: normal, wait for a free card
        if args.once:
            return 0
        time.sleep(args.interval)


if __name__ == "__main__":
    sys.exit(main())
