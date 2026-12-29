"""Star-topology HCCL connectivity probe for the NPU pool.

One NPU per node, a single all-reduce across N ranks, 60-90 s budget.
Results feed `.npu-pool/clusters.json`, and `-Count N` only ever returns
hosts that belong to the same connected cluster.
"""
import base64
import json
import os
import subprocess
import time
import uuid
from pathlib import Path

from ..common import registry
from ..common.state import state_dir, repo_root
SOURCE = Path(__file__).resolve()
WORKSPACE = repo_root()
STATE = state_dir()
CLUSTERS = STATE / "clusters.json"
_settings = registry.load_settings()
_inventory = registry.load_inventory()
SHARE = str(Path(registry.workdir_for(_settings.get("default_arch"), _settings)) / "hccl-probe")
CONTAINER = next(iter(_inventory.values()), "")
PYTHON_CANDIDATES = ("/usr/local/python3.11.10/bin/python3", "/usr/local/python3.12.13/bin/python3", "python3")
SSH_OPTS = ["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8",
            "-o", "ServerAliveInterval=20", "-o", "StrictHostKeyChecking=accept-new"]

PROBE = '''import json, os
import torch, torch_npu
import torch.distributed as dist

rank = int(os.environ["RANK"]); world = int(os.environ["WORLD_SIZE"])
dist.init_process_group(backend="hccl", rank=rank, world_size=world)
torch.npu.set_device(int(os.environ.get("DEVICE_INDEX", "0")))
x = torch.ones(1024 * 1024, dtype=torch.float32).npu() * float(rank + 1)
dist.all_reduce(x, op=dist.ReduceOp.SUM)
print(json.dumps({"rank": rank, "world": world, "head": float(x[0].item())}), flush=True)
dist.destroy_process_group()
'''


def ssh_run(host, script, timeout=120):
    encoded = base64.b64encode(script.encode("utf-8")).decode("ascii")
    command = f"echo {encoded} | base64 -d | bash"
    return subprocess.run(["ssh", *SSH_OPTS, "root@" + host, command],
                          capture_output=True, timeout=timeout)


def load_clusters():
    try:
        data = json.loads(CLUSTERS.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"updated": 0, "clusters": []}
    clusters = [c for c in data.get("clusters", [])
                if isinstance(c.get("members"), list) and c["members"]]
    return {"updated": data.get("updated", 0), "clusters": clusters}


def save_clusters(data):
    STATE.mkdir(parents=True, exist_ok=True)
    data["updated"] = int(time.time())
    tmp = CLUSTERS.with_name(CLUSTERS.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, CLUSTERS)


def free_devices(snapshot):
    """host -> list of NPU indexes with no process, from the latest snapshot."""
    result = {}
    for host, row in (snapshot.get("rows") or {}).items():
        if not row.get("known"):
            result[host] = []
            continue
        free = []
        for index, card in (row.get("cards") or {}).items():
            if str(card.get("health", "")).lower() in ("ok", "normal", "healthy") \
                    and card.get("idle_marker") and not card.get("processes"):
                free.append(int(index))
        result[host] = sorted(free)
    return result


def current_snapshot():
    try:
        return json.loads((STATE / "latest.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def probe(hosts, timeout=100):
    """Run one all-reduce across `hosts`; returns dict(ok, reason, elapsed)."""
    started = time.time()
    snapshot = current_snapshot()
    free = free_devices(snapshot)
    hosts = list(hosts)
    for host in hosts:
        if not free.get(host):
            return dict(ok=False, reason=f"{host} 没有空闲 NPU（或快照缺测）", elapsed=0,
                        devices={})
    devices = {host: free[host][0] for host in hosts}
    run = uuid.uuid4().hex[:8]
    directory = f"{SHARE}/{run}"
    master = hosts[0]
    port = 29600 + (int(run, 16) % 300)

    scripts = [f"mkdir -p {directory}", f"cat > {directory}/probe.py <<'PY'\n{PROBE}PY"]
    for rank, host in enumerate(hosts):
        body = (
            "#!/bin/bash\n"
            f"export RANK={rank} WORLD_SIZE={len(hosts)} MASTER_ADDR={master} MASTER_PORT={port}\n"
            f"export LOCAL_RANK=0 HCCL_IF_IP={host} HCCL_CONNECT_TIMEOUT=120 DEVICE_INDEX={devices[host]}\n"
            "PY=$(command -v python3 || echo /usr/local/python3.11.10/bin/python3)\n"
            "for c in " + " ".join(PYTHON_CANDIDATES) + "; do \"$c\" -c 'import torch' >/dev/null 2>&1 && { PY=\"$c\"; break; }; done\n"
            f"cd {directory} && \"$PY\" probe.py > {directory}/rank{rank}.log 2>&1\n"
        )
        encoded = base64.b64encode(body.encode()).decode()
        scripts.append(f"echo {encoded} | base64 -d > {directory}/run{rank}.sh")
    setup = "\n".join(scripts) + "\n"
    try:
        ssh_run(master, setup, timeout=30)
    except subprocess.TimeoutExpired:
        return dict(ok=False, reason="写入探测脚本超时", elapsed=0, devices=devices)

    # Start the highest rank first so it is waiting when the master dials.
    for rank in reversed(range(len(hosts))):
        host = hosts[rank]
        try:
            ssh_run(host, f"docker exec -d {CONTAINER} bash {directory}/run{rank}.sh", timeout=20)
        except subprocess.TimeoutExpired:
            return dict(ok=False, reason=f"{host} 启动探测容器超时", elapsed=0, devices=devices)

    deadline = started + timeout
    while time.time() < deadline:
        time.sleep(2)
        try:
            result = ssh_run(master, f"cat {directory}/rank*.log 2>/dev/null", timeout=15)
        except subprocess.TimeoutExpired:
            continue
        text = result.stdout.decode("utf-8", "replace")
        lines = [l for l in text.splitlines() if l.startswith('{"rank"')]
        if len(lines) >= len(hosts):
            values = []
            for line in lines:
                try:
                    values.append(json.loads(line))
                except ValueError:
                    pass
            if len(values) == len(hosts) and len({v.get("head") for v in values}) == 1:
                return dict(ok=True, reason="", elapsed=round(time.time() - started, 1),
                            devices=devices, evidence=[{"rank": v["rank"], "head": v["head"]} for v in values])
            return dict(ok=False, reason="各 rank 结果不一致", elapsed=round(time.time() - started, 1),
                        devices=devices)
        if "Error" in text or "error" in text or "Traceback" in text:
            tail = " | ".join(l for l in text.splitlines()[-3:] if l.strip())
            return dict(ok=False, reason=tail[:200] or "rank 报错", elapsed=round(time.time() - started, 1),
                        devices=devices)
    return dict(ok=False, reason=f"{timeout}s 内没有完成", elapsed=round(time.time() - started, 1),
                devices=devices)


def representative(cluster):
    return cluster["members"][0]


def assign(host, clusters, timeout=100):
    """Join `host` into the first cluster whose representative has a free NPU.

    Returns (cluster|None, evidence|None, reason). A host is never turned into a
    bogus singleton cluster just because every representative happened to be busy.
    """
    for cluster in clusters:
        if host in cluster.get("members", []):
            return cluster, None, "already"
    free = free_devices(current_snapshot())
    if not free.get(host):
        return None, None, "busy-host"
    joined, evidence, tried = [], None, 0
    for cluster in list(clusters):
        target = next((m for m in cluster["members"] if free.get(m)), None)
        if target is None:
            continue
        tried += 1
        result = probe([target, host], timeout=timeout)
        if result["ok"]:
            joined.append(cluster)
            evidence = result
    if not joined:
        return None, None, ("unreachable" if tried else "busy-clusters")
    members = sorted({m for c in joined for m in c["members"]} | {host})
    merged = dict(id=joined[0]["id"], members=members,
                  evidence=dict(method="torch-hccl-allreduce", ts=int(time.time()), size=len(members)))
    for cluster in joined:
        if cluster in clusters:
            clusters.remove(cluster)
    clusters.append(merged)
    return merged, evidence, "joined"

def build_clusters(hosts, timeout=100):
    """Fresh pass: the first host seeds a cluster, later hosts join or wait."""
    free = free_devices(current_snapshot())
    clusters, notes = [], []
    for host in hosts:
        if not free.get(host):
            notes.append(dict(host=host, cluster="-", members=[], ok=False, skipped=True, reason="busy-host"))
            continue
        if not clusters:
            cluster = dict(id=uuid.uuid4().hex[:6], members=[host],
                           evidence=dict(method="torch-hccl-allreduce", ts=int(time.time()), size=1))
            clusters.append(cluster)
            notes.append(dict(host=host, cluster=cluster["id"], members=cluster["members"],
                              ok=True, skipped=False, seeded=True))
            continue
        cluster, evidence, reason = assign(host, clusters, timeout=timeout)
        if cluster is None:
            notes.append(dict(host=host, cluster="-", members=[], ok=False, skipped=False, reason=reason))
        else:
            notes.append(dict(host=host, cluster=cluster["id"], members=cluster["members"],
                              ok=True, skipped=False, reason=reason))
    return clusters, notes


def pick(choices, clusters, count):
    """Choose `count` hosts from one connected cluster, in choice order."""
    try:
        count = int(count)
    except (TypeError, ValueError):
        return []
    if count <= 0:
        return []
    ordered = [h for h in (choices or []) if isinstance(h, str)]
    if count == 1:
        return ordered[:1]
    index = {host: i for i, host in enumerate(ordered)}
    best = None
    for cluster in clusters or []:
        if not isinstance(cluster, dict):
            continue
        members = set(cluster.get("members") or [])
        hosts = [h for h in ordered if h in members]
        if len(hosts) < count:
            continue
        key = (index[hosts[0]], str(cluster.get("id") or ""))
        if best is None or key < best[0]:
            best = (key, hosts[:count])
    return best[1] if best else []


def pick_explicit(hosts, choices, clusters):
    """Validate an explicitly chosen host list for a multi-host task.

    Returns (picked, rejected); rejected maps host -> reason code:
    duplicate / not-eligible / no-cluster / mixed-cluster.
    Caller order is preserved. A single host needs no cluster entry; two or
    more must share one recorded HCCL cluster.
    """
    allowed = {h for h in (choices or []) if isinstance(h, str)}
    cluster_of = {}
    for cluster in clusters or []:
        if not isinstance(cluster, dict):
            continue
        cid = str(cluster.get("id") or "")
        if not cid:
            continue
        for member in cluster.get("members") or []:
            if isinstance(member, str):
                cluster_of.setdefault(member, cid)
    picked, rejected, seen = [], {}, set()
    for raw in hosts or []:
        host = str(raw).strip()
        if not host:
            continue
        if host in seen:
            rejected[host] = "duplicate"
            continue
        seen.add(host)
        if host not in allowed:
            rejected[host] = "not-eligible"
            continue
        picked.append(host)
    if len(picked) > 1:
        for host in picked:
            if host not in cluster_of:
                rejected[host] = "no-cluster"
        used = {cluster_of[h] for h in picked if h in cluster_of}
        if len(used) > 1:
            for host in picked:
                if host in cluster_of:
                    rejected[host] = "mixed-cluster"
    if rejected:
        return [], rejected
    return picked, rejected
