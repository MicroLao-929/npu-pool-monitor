"""Local machine registry + settings + runtime config loaders.

machines.json / settings.json / config.json live in the local state directory
and are never tracked by git.
"""
import ipaddress
import json
import os
from pathlib import Path

from .arch import ARCH_MODELS, DEFAULT_ARCH, DEFAULT_ARCH_PROFILES
from .state import atomic_write, file_path, read_json

MACHINES = "machines.json"
SETTINGS = "settings.json"
CONFIG = "config.json"


def _settings_defaults():
    return {
        "schema_version": 1,
        "default_arch": DEFAULT_ARCH,
        "service": {"port": 18868, "instance_id": ""},
        "ssh": {"identity_file": None, "known_hosts": None},
        "remote": {"lock_path": "/run/lock/npu-pool.lock", "owner_path": "/run/lock/npu-pool.owner"},
        "arch_profiles": {k: dict(v) for k, v in DEFAULT_ARCH_PROFILES.items()},
    }


def load_settings():
    settings = _settings_defaults()
    raw = read_json(file_path(SETTINGS), None)
    if not isinstance(raw, dict):
        return settings
    if raw.get("default_arch") in ARCH_MODELS:
        settings["default_arch"] = raw["default_arch"]
    service = raw.get("service")
    if isinstance(service, dict):
        try:
            port = int(service.get("port") or settings["service"]["port"])
            if 1 <= port <= 65535:
                settings["service"]["port"] = port
        except (TypeError, ValueError):
            pass
        settings["service"]["instance_id"] = str(service.get("instance_id") or "")
    for section in ("ssh", "remote"):
        if isinstance(raw.get(section), dict):
            settings[section].update(raw[section])
    profiles = raw.get("arch_profiles")
    if isinstance(profiles, dict):
        for arch, profile in profiles.items():
            if arch in ARCH_MODELS and isinstance(profile, dict):
                merged = dict(DEFAULT_ARCH_PROFILES.get(arch, {}))
                merged.update(profile)
                settings["arch_profiles"][arch] = merged
    return settings


def save_settings(settings):
    atomic_write(file_path(SETTINGS), json.dumps(settings, ensure_ascii=False, indent=2) + "\n")


def load_machines():
    raw = read_json(file_path(MACHINES), {})
    entries = raw.get("machines") if isinstance(raw, dict) else None
    if not isinstance(entries, list):
        return {}
    machines = {}
    for item in entries:
        if not isinstance(item, dict):
            continue
        host = str(item.get("host") or "").strip()
        try:
            ipaddress.IPv4Address(host)
        except ValueError:
            continue
        if host in machines:
            continue
        ssh = item.get("ssh") if isinstance(item.get("ssh"), dict) else {}
        machines[host] = {
            "host": host,
            "arch": str(item.get("arch") or DEFAULT_ARCH).upper(),
            "ssh": {
                "user": ssh.get("user") or "",
                "port": int(ssh.get("port") or 22),
                "jump": ssh.get("jump") or None,
                "identity_file": ssh.get("identity_file") or None,
                "auth": ssh.get("auth") or "key",
                "password_ref": ssh.get("password_ref") or None,
            },
            "container": str(item.get("container") or ""),
            "container_image": item.get("container_image") or None,
            "enabled": bool(item.get("enabled", True)),
            "preferred": bool(item.get("preferred", False)),
            "last_resort": bool(item.get("last_resort", False)),
            "notes": str(item.get("notes") or ""),
        }
    return machines


def save_machines(machines):
    entries = list(machines.values()) if isinstance(machines, dict) else list(machines)
    entries.sort(key=lambda item: str(item.get("host") or ""))
    atomic_write(file_path(MACHINES), json.dumps({"schema_version": 1, "machines": entries},
                                                  ensure_ascii=False, indent=2) + "\n")


def load_inventory(machines=None):
    machines = load_machines() if machines is None else machines
    return {host: m["container"] for host, m in machines.items()
            if m.get("enabled") and m.get("container")}


def load_host_arch(machines=None):
    machines = load_machines() if machines is None else machines
    return {host: m.get("arch") for host, m in machines.items() if m.get("enabled") and m.get("arch")}


def arch_profile(arch, settings=None):
    settings = load_settings() if settings is None else settings
    profile = (settings.get("arch_profiles") or {}).get(arch) or {}
    merged = dict(DEFAULT_ARCH_PROFILES.get(arch, {}))
    merged.update(profile or {})
    return merged


def workdir_for(arch=None, settings=None):
    settings = load_settings() if settings is None else settings
    arch = arch or settings.get("default_arch") or DEFAULT_ARCH
    profile = arch_profile(arch, settings)
    return str(profile.get("workdir") or "")


def preferred_host(arch=None, machines=None, settings=None):
    machines = load_machines() if machines is None else machines
    settings = load_settings() if settings is None else settings
    arch = arch or settings.get("default_arch") or DEFAULT_ARCH
    for host, m in machines.items():
        if m.get("enabled") and m.get("arch") == arch and m.get("preferred"):
            return host
    return None


def last_resort_hosts(machines=None):
    machines = load_machines() if machines is None else machines
    return frozenset(host for host, m in machines.items() if m.get("enabled") and m.get("last_resort"))


def service_port(settings=None):
    settings = load_settings() if settings is None else settings
    return int((settings.get("service") or {}).get("port") or 18868)
