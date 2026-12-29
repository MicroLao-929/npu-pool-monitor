#!/usr/bin/env python3
"""Local machine registry admin CLI (agent-guided onboarding)."""
import argparse
import getpass
import ipaddress
import json
import os
import subprocess
import sys
from pathlib import Path

from ..common import registry
from ..common.arch import ARCH_MODELS, DEFAULT_ARCH, model_arch
from ..common.ssh import ssh_command
from ..common.state import atomic_write, file_path, read_json, state_dir
from .container_provision import DEFAULT_CONTAINER, ensure_latest_container


def _secrets_path():
    return file_path("secrets.json")


def save_password(host, password):
    secrets = read_json(_secrets_path(), {}) or {}
    secrets[host] = password
    path = _secrets_path()
    atomic_write(path, json.dumps(secrets, ensure_ascii=False))
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def login_password(host):
    return (read_json(_secrets_path(), {}) or {}).get(host)


def cmd_list(args):
    machines = registry.load_machines()
    settings = registry.load_settings()
    print(f"state_dir={state_dir()}  default_arch={settings.get('default_arch')}  service_port={registry.service_port()}")
    for host, m in machines.items():
        ssh = m.get("ssh") or {}
        print(f"{host:<16} arch={m.get('arch'):<2} enabled={m.get('enabled')} container={m.get('container')} "
              f"preferred={m.get('preferred')} last_resort={m.get('last_resort')} ssh={ssh.get('user')}@{ssh.get('port')} "
              f"jump={'yes' if ssh.get('jump') else 'no'} workdir={registry.workdir_for(m.get('arch')) or '-'}")
    if not machines:
        print("no machines configured; use: npu-pool-machine add --host <ip> --ssh-user <user> --container <name> --arch A5|A3 --workdir <path>")
    return 0


def _probe(host, machine):
    settings = registry.load_settings()
    node = Path(__file__).resolve().parents[1] / "node" / "agent.py"
    cmd = ssh_command(host, machine, settings, connect_timeout=10)
    cmd += ["python3", "-", "--node-action", "query", "--target-container", machine["container"]]
    proc = subprocess.run(cmd, input=node.read_bytes(), capture_output=True, timeout=40)
    if proc.returncode:
        detail = proc.stderr.decode("utf-8", "replace").strip().splitlines()
        raise RuntimeError(detail[-1] if detail else f"ssh exit {proc.returncode}")
    lines = proc.stdout.decode("utf-8", "replace").strip().splitlines()
    return json.loads(lines[-1]) if lines else {}


def cmd_verify(args):
    machines = registry.load_machines()
    host = args.host
    if host not in machines:
        print(f"unknown machine {host}", file=sys.stderr)
        return 2
    try:
        row = _probe(host, machines[host])
    except Exception as exc:
        print(f"verify failed: {exc}", file=sys.stderr)
        return 1
    cards = row.get("cards") or {}
    models = {c.get("model") for c in cards.values() if c.get("model")}
    detected = model_arch(next(iter(models))) if len(models) == 1 else None
    print(json.dumps(dict(host=host, known=row.get("known"), container=row.get("container"),
                          cards=len(cards), models=sorted(models), detected_arch=detected,
                          reason=row.get("reason")), ensure_ascii=False))
    if detected and detected != machines[host].get("arch"):
        print(f"arch mismatch: recorded {machines[host].get('arch')} detected {detected}", file=sys.stderr)
        return 1
    return 0 if row.get("known") else 1


def cmd_add(args):
    machines = registry.load_machines()
    settings = registry.load_settings()
    host = args.host or input("host/IP: ").strip()
    try:
        ipaddress.IPv4Address(host)
    except ValueError:
        print("invalid IPv4 host", file=sys.stderr)
        return 2
    if host in machines and not args.update:
        print("host already exists; use --update or verify", file=sys.stderr)
        return 2
    arch = (args.arch or "").upper()
    if arch not in ARCH_MODELS:
        arch = input("arch [A5/A3] (A5): ").strip().upper() or DEFAULT_ARCH
    if arch not in ARCH_MODELS:
        print("arch must be A5 or A3", file=sys.stderr)
        return 2
    ssh_user = args.ssh_user or input("ssh user: ").strip()
    ssh_port = args.ssh_port or 22
    jump = args.jump if args.jump is not None else (input("jump host user@host (empty for none): ").strip() or None)
    container = args.container
    if not container:
        if sys.stdin.isatty():
            container = input(f"container name [{DEFAULT_CONTAINER}]: ").strip() or DEFAULT_CONTAINER
        else:
            container = DEFAULT_CONTAINER
    if not ssh_user or not container:
        print("ssh user and container are required", file=sys.stderr)
        return 2
    workdir = args.workdir
    if workdir is None:
        # The user (via the Agent) must choose the shared user directory; never bake
        # a personal username into the repo. Interactive callers may accept the default.
        existing = registry.workdir_for(arch)
        if sys.stdin.isatty():
            prompt = f"user workdir for {arch}" + (f" [{existing}]" if existing else "") + ": "
            workdir = input(prompt).strip() or (existing or "")
        else:
            workdir = existing or ""
    if workdir:
        settings.setdefault("arch_profiles", {}).setdefault(arch, {})["workdir"] = workdir
        registry.save_settings(settings)
    if not registry.workdir_for(arch):
        print(f"no workdir configured for {arch}; pass --workdir", file=sys.stderr)
        return 2
    password = None
    if args.password_stdin:
        password = sys.stdin.readline().rstrip("\r\n")
        if password:
            save_password(host, password)
    machines[host] = {
        "host": host, "arch": arch,
        "ssh": {"user": ssh_user, "port": ssh_port, "jump": jump, "identity_file": None,
                "auth": "key", "password_ref": host if password else None},
        "container": container, "container_image": None,
        "enabled": not args.disabled, "preferred": bool(args.preferred),
        "last_resort": bool(args.last_resort), "notes": args.notes or "",
    }
    if args.preferred:
        for h, m in machines.items():
            if h != host and m.get("arch") == arch:
                m["preferred"] = False
    registry.save_machines(machines)
    print(f"saved machine {host} ({arch}) enabled={not args.disabled}")
    if not args.no_verify:
        if not args.no_create:
            try:
                result = ensure_latest_container(host, machines[host])
            except Exception as exc:
                print(f"container setup failed: {exc}", file=sys.stderr)
                return 1
            print("container setup: " + json.dumps(result, ensure_ascii=False))
        return cmd_verify(args)
    return 0


def cmd_remove(args):
    machines = registry.load_machines()
    host = args.host
    if host not in machines:
        print("unknown machine", file=sys.stderr)
        return 2
    if args.disable_only:
        machines[host]["enabled"] = False
    else:
        machines.pop(host, None)
    registry.save_machines(machines)
    print("updated machines registry")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description="NPU pool local machine registry admin")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("list")
    p.set_defaults(func=cmd_list)
    p = sub.add_parser("add")
    p.add_argument("--host"); p.add_argument("--arch"); p.add_argument("--ssh-user")
    p.add_argument("--ssh-port", type=int, default=22); p.add_argument("--jump", default=None)
    p.add_argument("--container"); p.add_argument("--workdir", help="user-chosen shared dir; ask the user, do not hardcode a username"); p.add_argument("--notes")
    p.add_argument("--preferred", action="store_true"); p.add_argument("--last-resort", action="store_true")
    p.add_argument("--disabled", action="store_true"); p.add_argument("--update", action="store_true")
    p.add_argument("--password-stdin", action="store_true")
    p.add_argument("--no-create", action="store_true", help="do not auto-select image/create container; still verify")
    p.add_argument("--no-verify", action="store_true", help="save machine only; skip image/container setup and SSH verification")
    p.set_defaults(func=cmd_add)
    p = sub.add_parser("verify")
    p.add_argument("host"); p.set_defaults(func=cmd_verify)
    p = sub.add_parser("remove")
    p.add_argument("host"); p.add_argument("--disable-only", action="store_true")
    p.set_defaults(func=cmd_remove)
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
