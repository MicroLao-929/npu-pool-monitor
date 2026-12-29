"""Single place that builds SSH argv for managed hosts."""
from pathlib import Path

from . import registry
from .state import state_dir


def _known_hosts(settings):
    value = ((settings.get("ssh") or {}).get("known_hosts"))
    if value:
        return str(Path(value).expanduser())
    return str(state_dir() / "known_hosts")


def ssh_command(host, machine=None, settings=None, connect_timeout=8, batch_mode=True):
    settings = registry.load_settings() if settings is None else settings
    machine = machine or registry.load_machines().get(host) or {}
    ssh = machine.get("ssh") or {}
    user = ssh.get("user") or ""
    port = int(ssh.get("port") or 22)
    args = ["ssh", "-T", "-p", str(port),
            "-o", "ConnectTimeout=" + str(connect_timeout),
            "-o", "ServerAliveInterval=20", "-o", "ServerAliveCountMax=3",
            "-o", "UpdateHostKeys=no",
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", "UserKnownHostsFile=" + _known_hosts(settings)]
    if batch_mode:
        args += ["-o", "BatchMode=yes"]
    identity = ssh.get("identity_file") or ((settings.get("ssh") or {}).get("identity_file"))
    if identity:
        args += ["-i", str(Path(identity).expanduser())]
    jump = ssh.get("jump")
    if jump:
        args += ["-J", str(jump)]
    args.append((user + "@" + host) if user else host)
    return args
