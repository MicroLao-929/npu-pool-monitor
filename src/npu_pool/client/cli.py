#!/usr/bin/env python3
"""Thin HTTP client for the local NPU pool service (no server/node imports)."""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from ..common import registry
from ..common.state import state_dir

LOCAL = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _url(path, params=None):
    port = registry.service_port()
    base = f"http://127.0.0.1:{port}{path}"
    if params:
        clean = {k: v for k, v in params.items() if v is not None and v != ""}
        if clean:
            base += "?" + urllib.parse.urlencode(clean)
    return base


def _token():
    try:
        return (state_dir() / "api.token").read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def api(path, method="GET", params=None, body=None, auth=False, timeout=30):
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"}
    if auth and _token():
        headers["X-NPU-Pool-Token"] = _token()
    req = urllib.request.Request(_url(path, params), data=data, method=method, headers=headers)
    try:
        with LOCAL.open(req, timeout=timeout) as response:
            raw = response.read()
            return json.loads(raw.decode("utf-8") or "{}")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace").strip()
        raise RuntimeError(f"HTTP {exc.code}: {detail}") from exc


def _health(timeout=2):
    try:
        with LOCAL.open(_url("/health"), timeout=timeout) as response:
            return json.load(response)
    except (urllib.error.URLError, OSError, ValueError):
        return None


def ensure_server():
    health = _health()
    if health:
        return health
    repo = Path(__file__).resolve().parents[3]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo / "src") + os.pathsep + env.get("PYTHONPATH", "")
    command = [sys.executable, "-m", "npu_pool.server.main", "--serve"]
    flags = 0
    if os.name == "nt":
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    subprocess.Popen(command, cwd=str(repo), env=env, stdin=subprocess.DEVNULL,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     creationflags=flags, close_fds=True)
    deadline = time.time() + 10
    while time.time() < deadline:
        health = _health()
        if health:
            return health
        time.sleep(0.25)
    raise RuntimeError("NPU pool service did not start; check the local service.log")


def _print_table(snapshot, details=False):
    print(snapshot.get("utc", ""))
    print("优先级  地址              架构  容器状态     空闲秒  忙碌度  占用卡")
    for rank, host in enumerate(snapshot.get("eligible") or [], 1):
        row = (snapshot.get("rows") or {}).get(host, {})
        print(f"{rank:>2}      {host:<16} {row.get('arch',''):<4}  {row.get('container',''):<11} "
              f"{row.get('external_idle_s',0):>7}  {row.get('busyness',0):.2f}   {row.get('occupied', [])}")
    print("--- 全部主机 ---")
    for host, row in (snapshot.get("rows") or {}).items():
        print(f"{host:<17} {row.get('arch',''):<3} container={row.get('container','')} "
              f"eligible={row.get('eligible')} occupied={row.get('occupied', [])} {row.get('reason','')[:80]}")
        if details:
            for idx, card in (row.get("cards") or {}).items():
                print(f"    NPU {idx}: {card.get('model')} {card.get('health')} "
                      f"{card.get('hbm_mb')}/{card.get('capacity_mb')} procs={len(card.get('processes') or [])}")


def _follow(rid):
    offset = 0
    while True:
        try:
            status = api(f"/api/reservations/{rid}")
            logs = api(f"/api/reservations/{rid}/logs", params={"offset": offset, "tail": 200})
            if logs.get("next_offset", 0) > offset:
                sys.stdout.write(logs.get("text", ""))
                sys.stdout.flush()
                offset = logs.get("next_offset", offset)
        except RuntimeError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        if status.get("status") in ("done", "failed", "expired", "cancelled"):
            code = status.get("last_exit_code")
            if status.get("status") == "done":
                return 0
            return int(code) if isinstance(code, int) and code > 0 else 1
        time.sleep(1.0)


def build_parser():
    p = argparse.ArgumentParser(description="NPU pool client (HTTP only)")
    p.add_argument("--select", action="store_true")
    p.add_argument("--wait", action="store_true")
    p.add_argument("--next-sample", action="store_true")
    p.add_argument("--details", action="store_true")
    p.add_argument("--json", action="store_true")
    p.add_argument("--only")
    p.add_argument("--exclude", action="append", default=[])
    p.add_argument("--project")
    p.add_argument("--arch", default=None)
    p.add_argument("--count", type=int)
    p.add_argument("--pick")
    p.add_argument("--hccl-probe", action="store_true")
    p.add_argument("--hccl-hosts")
    p.add_argument("--recover", action="store_true")
    p.add_argument("--expected-minutes", type=float)
    p.add_argument("--task-key")
    p.add_argument("--reserve", action="store_true")
    p.add_argument("--follow", action="store_true")
    p.add_argument("--queue", action="store_true")
    p.add_argument("--reservation-status")
    p.add_argument("--reservation-logs")
    p.add_argument("--reservation-cancel")
    p.add_argument("--cancel-if-queued")
    p.add_argument("--request-id")
    p.add_argument("--expected-attempts",type=int)
    p.add_argument("--queue-revision",type=int)
    p.add_argument("--tail", type=int, default=200)
    p.add_argument("--allow-duplicate", action="store_true")
    p.add_argument("--max-wait-minutes", type=float)
    p.add_argument("--latest-start-epoch", type=int)
    p.add_argument("--fallback-on-wait-timeout", action="store_true")
    p.add_argument("--stop-at-epoch", type=int)
    p.add_argument("--ensure-service", action="store_true")
    p.add_argument("--retry-on-conflict", action="store_true")
    p.add_argument("--retry-on-failure", action="store_true")
    p.add_argument("--max-attempts", type=int)
    p.add_argument("--run", nargs=argparse.REMAINDER)
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    arch = (args.arch or registry.load_settings().get("default_arch") or "A5").upper()
    if arch not in ("A5", "A3"):
        print("--arch must be A5 or A3", file=sys.stderr)
        return 2
    if args.cancel_if_queued:
        import re
        if not (re.fullmatch(r"res_[a-zA-Z0-9_]+",args.cancel_if_queued) and
                all((args.project,args.task_key,args.request_id,args.queue_revision)) and
                args.expected_attempts is not None and args.expected_attempts>=0):
            print("missing or invalid conditional cancellation arguments",file=sys.stderr)
            return 2
        if not (_health() or {}).get("cancel_if_queued"):
            print("conditional cancellation unavailable",file=sys.stderr)
            return 2
        body=dict(request_id=args.request_id,project=args.project,task_key=args.task_key,
                  attempts=args.expected_attempts,queue_revision=args.queue_revision)
        try:
            result=api(f"/api/reservations/{args.cancel_if_queued}/cancel-if-queued",
                       method="POST",body=body,auth=True)
        except (RuntimeError, ValueError, OSError) as exc:
            print(f"conditional cancellation unconfirmed: {exc}",file=sys.stderr)
            return 2
        print(json.dumps(result))
        return 0
    if args.ensure_service:
        try:
            health = ensure_server()
            has_action = any((args.select, args.count, args.pick, args.run, args.queue,
                              args.reservation_status, args.reservation_logs, args.reservation_cancel,
                              args.json, args.next_sample, args.hccl_probe, args.recover, args.details))
            if not has_action:
                print(f"NPU pool service pid={health.get('pid')} url={health.get('url')}")
                return 0
        except RuntimeError as exc:
            print(str(exc), file=sys.stderr)
            return 2
    try:
        if args.recover:
            print(json.dumps(api("/api/recover", method="POST", body={}), ensure_ascii=False))
            return 0
        if args.queue:
            data = api("/api/reservations")
            print(json.dumps(data.get("counts", {}), ensure_ascii=False))
            for item in data.get("active", []):
                print(json.dumps(item, ensure_ascii=False))
            return 0
        if args.reservation_status:
            print(json.dumps(api(f"/api/reservations/{args.reservation_status}"), ensure_ascii=False))
            return 0
        if args.reservation_logs:
            print(json.dumps(api(f"/api/reservations/{args.reservation_logs}/logs",
                                 params={"tail": args.tail}), ensure_ascii=False))
            return 0
        if args.reservation_cancel:
            print(json.dumps(api(f"/api/reservations/{args.reservation_cancel}/cancel", method="POST", body={}, auth=True), ensure_ascii=False))
            return 0
        if args.hccl_probe:
            body = {"hosts": args.hccl_hosts} if args.hccl_hosts else {}
            data = api("/api/hccl/probe", method="POST", body=body, auth=True, timeout=300)
            for note in data.get("notes", []):
                print(f"{note.get('host',''):<17} cluster={note.get('cluster')} members={','.join(note.get('members') or [])} "
                      f"{'skipped ' + note.get('reason','') if note.get('skipped') else note.get('reason','')}")
            print(f"clusters={len(data.get('clusters', []))}")
            return 0
        if args.run:
            if args.expected_minutes is None:
                print("--run requires --expected-minutes", file=sys.stderr)
                return 2
            if args.expected_minutes <= 0:
                print("--expected-minutes must be > 0", file=sys.stderr)
                return 2
            body = dict(project=args.project or Path.cwd().name, task_key=args.task_key,
                        argv=args.run, expected_minutes=args.expected_minutes, arch=arch,
                        only_host=args.only, exclude_hosts=args.exclude,
                        model=registry.load_settings().get("arch_profiles", {}).get(arch, {}).get("model"),
                        retry_on_conflict=args.retry_on_conflict, retry_on_failure=args.retry_on_failure,
                        max_attempts=args.max_attempts, stop_at_epoch=args.stop_at_epoch,
                        allow_duplicate=args.allow_duplicate)
            if args.max_wait_minutes is not None:
                body["max_wait_minutes"] = args.max_wait_minutes
            if args.latest_start_epoch is not None:
                body["expires_at"] = args.latest_start_epoch
            created = api("/api/reservations", method="POST", body=body, auth=True)
            print(created.get("id", ""), flush=True)
            if args.follow or args.wait:
                return _follow(created["id"])
            return 0
        params = {"arch": arch, "only": args.only,
                  "expected_minutes": args.expected_minutes,
                  "count": args.count, "pick": args.pick}
        if args.exclude:
            params["exclude"] = ",".join(args.exclude)
        if args.select or args.count or args.pick:
            data = api("/api/select", params=params)
            hosts = data.get("hosts") or []
            if not data.get("ok") or not hosts:
                if data.get("rejected"):
                    for host, reason in data["rejected"].items():
                        print(f"--pick invalid: {host}: {reason}", file=sys.stderr)
                elif data.get("error"):
                    print(data["error"], file=sys.stderr)
                return 1
            for host in hosts:
                print(host, flush=True)
            return 0
        if args.next_sample:
            snap = api("/api/latest")
            snap = api("/api/latest", params={"after_generation": snap.get("generation")})
        else:
            snap = api("/api/latest")
        if args.json:
            print(json.dumps(snap, ensure_ascii=False))
        else:
            _print_table(snap, args.details)
        return 0
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
