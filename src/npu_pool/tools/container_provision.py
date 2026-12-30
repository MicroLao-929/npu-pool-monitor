"""Onboarding helper: pick the newest vllm-ascend image and create the pool container.

Selection policy for a new machine:
1. Among local Docker images whose repository/tag matches ``vllm[-_]ascend``,
   exclude tags explicitly naming the other NPU generation and pick the newest
   ``CreatedAt``.
2. If there is no local candidate, look for archive files at the top level of
   ``/mnt/share`` and in ``/mnt/share/images`` (never in other users' private
   subdirectories), pick the newest matching vllm-ascend archive, ``docker load`` it,
   and use the loaded image.
3. Create the container with the standard docker-run specification. An existing
   container with the target name is reused/started, never deleted or replaced.
"""
import datetime as _dt
import re
import shlex
import subprocess

from ..common import registry
from ..common.ssh import ssh_command

DEFAULT_CONTAINER = "vllm-ascend-latest1313"

RUN_ARGS = [
    "docker", "run", "--runtime=runc", "-u", "root", "-it", "-d",
    "--net=host", "--privileged=true", "--shm-size=500g",
    "--device=/dev/davinci_manager", "--device=/dev/hisi_hdc",
    "--device=/dev/ummu", "--device=/dev/uburma",
    *[f"--device=/dev/davinci{i}" for i in range(8)],
    "-v", "/usr/local/Ascend/driver:/usr/local/Ascend/driver",
    "-v", "/usr/local/Ascend/firmware:/usr/local/Ascend/firmware",
    "-v", "/root/host:/root/host",
    "-v", "/usr/local/sbin/npu-smi:/usr/local/sbin/npu-smi",
    "-v", "/usr/local/sbin:/usr/local/sbin",
    "-v", "/usr/local/dcmi:/usr/local/dcmi",
    "-v", "/var/log/npu/:/var/log/npu/",
    "-v", "/mnt:/mnt", "-v", "/tmp:/tmp", "-v", "/data:/data",
    "-v", "/etc/ascend_install.info:/etc/ascend_install.info:ro",
    "-v", "/usr/share/zoneinfo/Asia/Shanghai:/etc/localtime",
    "-v", "/usr/lib64:/usr/lib64",
    "-v", "/usr/local/bin/npu-smi:/usr/local/bin/npu-smi",
    "-v", "/home/:/home/", "-v", "/etc/hixlep:/etc/hixlep",
    "-v", "/etc/hccn.conf:/etc/hccn.conf", "-v", "/opt/DPC:/opt/DPC",
    "--entrypoint", "/bin/bash",
]

_VLLM_ASCEND = re.compile(r"vllm[-_]ascend", re.I)
_ARCH_TOKEN = re.compile(r"(?<![a-z0-9])(a5|a3)(?![a-z0-9])", re.I)
_ARCHIVE_SUFFIX = re.compile(r"\.(?:tar|tar\.gz|tgz|tar\.xz|tar\.zst|tar\.bz2)$", re.I)


def _other_arch_conflict(text, arch):
    arch = (arch or "").upper()
    other = "a3" if arch == "A5" else "a5" if arch == "A3" else None
    if not other:
        return False
    return bool(re.search(r"(?<![a-z0-9])" + other + r"(?![a-z0-9])", text.lower()))


def _created_key(raw):
    try:
        parts = str(raw or "").split()
        if len(parts) < 3:
            return 0.0
        return _dt.datetime.strptime(" ".join(parts[:3]), "%Y-%m-%d %H:%M:%S %z").timestamp()
    except (TypeError, ValueError):
        return 0.0


def parse_local_images(output):
    images = []
    for line in (output or "").splitlines():
        parts = line.split("|")
        if len(parts) < 4:
            continue
        repo, tag, image_id, created = parts[0], parts[1], parts[2], "|".join(parts[3:])
        if not repo or not tag or tag == "<none>" or repo == "<none>":
            continue
        images.append({"repository": repo, "tag": tag, "id": image_id,
                       "created_at": created, "ref": f"{repo}:{tag}"})
    return images


def select_latest_local_image(images, arch):
    candidates = []
    for image in images:
        text = str(image.get("repository", "")) + ":" + str(image.get("tag", ""))
        if not _VLLM_ASCEND.search(text) or _other_arch_conflict(text, arch):
            continue
        candidates.append(image)
    if not candidates:
        return None
    return max(candidates, key=lambda item: (_created_key(item.get("created_at")), item.get("ref", "")))


def parse_archives(output):
    entries = []
    for line in (output or "").splitlines():
        parts = line.split("\t", 2)
        if len(parts) != 3:
            continue
        try:
            mtime = float(parts[0])
        except ValueError:
            mtime = 0.0
        entries.append({"mtime": mtime, "size": parts[1], "path": parts[2]})
    return entries


def select_latest_archive(entries, arch):
    candidates = []
    for entry in entries:
        path = str(entry.get("path", ""))
        base = path.rsplit("/", 1)[-1]
        if not _VLLM_ASCEND.search(base) or not _ARCHIVE_SUFFIX.search(base):
            continue
        if _other_arch_conflict(base, arch):
            continue
        candidates.append(entry)
    if not candidates:
        return None
    return max(candidates, key=lambda item: (float(item.get("mtime", 0)), item.get("path", "")))


def _run_remote(host, machine, script, timeout=60, with_stderr=False):
    proc = subprocess.run(ssh_command(host, machine, connect_timeout=10) + ["bash -s"],
                          input=script.encode("utf-8"), capture_output=True, timeout=timeout)
    out = proc.stdout.decode("utf-8", "replace")
    err = proc.stderr.decode("utf-8", "replace")
    if proc.returncode:
        tail = " | ".join(err.strip().splitlines()[-3:]) or "no stderr"
        raise RuntimeError(f"remote command failed on {host} (exit {proc.returncode}): {tail}")
    return (out + "\n" + err) if with_stderr else out


def _container_status(host, machine, container):
    script = "docker inspect --type container --format '{{.State.Status}}' " + shlex.quote(container) + " 2>/dev/null || true\n"
    return _run_remote(host, machine, script, timeout=30).strip()


def _local_images(host, machine):
    script = "docker images --format '{{.Repository}}|{{.Tag}}|{{.ID}}|{{.CreatedAt}}'\n"
    return parse_local_images(_run_remote(host, machine, script, timeout=40))


def _remote_archives(host, machine):
    script = (
        "find /mnt/share -maxdepth 1 -type f -printf '%T@\\t%s\\t%p\\n' 2>/dev/null\n"
        "find /mnt/share/images -maxdepth 1 -type f -printf '%T@\\t%s\\t%p\\n' 2>/dev/null\n"
    )
    return parse_archives(_run_remote(host, machine, script, timeout=60))


def ensure_latest_container(host, machine, workdir=None, dry_run=False):
    arch = (machine.get("arch") or registry.load_settings().get("default_arch") or "A5").upper()
    container = str(machine.get("container") or DEFAULT_CONTAINER)
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", container):
        raise ValueError("invalid container name")
    workdir = workdir or registry.workdir_for(arch)
    if not workdir:
        raise ValueError(f"no user workdir configured for {arch}; pass --workdir")
    exists = _run_remote(host, machine, f"test -d {shlex.quote(workdir)} && echo yes || echo no\n", timeout=20).strip()
    if exists != "yes":
        raise RuntimeError(f"user workdir {workdir} does not exist on {host}; ask the user where their shared directory is; refusing to create container")
    status = _container_status(host, machine, container)
    if status:
        if status in ("created", "exited"):
            _run_remote(host, machine, f"docker start {shlex.quote(container)}\n", timeout=60)
            status = _container_status(host, machine, container)
        return {"ok": status == "running", "action": "existing" if status == "running" else f"existing-{status}",
                "container": container, "status": status}
    images = _local_images(host, machine)
    selected = select_latest_local_image(images, arch)
    archive = None
    if selected is None:
        archive = select_latest_archive(_remote_archives(host, machine), arch)
        if archive is None:
            raise RuntimeError("no local vllm-ascend image and no matching vllm-ascend archive in /mnt/share or /mnt/share/images")
        if dry_run:
            return {"ok": True, "dry_run": True, "action": "would-load-and-create", "container": container,
                    "archive": archive["path"], "arch": arch}
        loaded = _run_remote(host, machine, "docker load -i " + shlex.quote(archive["path"]) + "\n", timeout=600, with_stderr=True)
        match = re.search(r"Loaded image:\s*(\S+)", loaded) or re.search(r"Loaded image ID:\s*(\S+)", loaded)
        loaded_ref = match.group(1) if match else None
        if loaded_ref and not loaded_ref.startswith("sha256:"):
            selected = {"ref": loaded_ref, "id": loaded_ref, "repository": loaded_ref.rsplit(":", 1)[0], "tag": ""}
        else:
            selected = select_latest_local_image(_local_images(host, machine), arch)
            if selected is None and loaded_ref:
                selected = {"ref": loaded_ref, "id": loaded_ref}
        if selected is None:
            raise RuntimeError("archive was loaded but no vllm-ascend image could be identified")
    if dry_run:
        return {"ok": True, "dry_run": True, "action": "would-create", "container": container,
                "image": selected.get("ref"), "image_id": selected.get("id"), "arch": arch, "archive": archive["path"] if archive else None}
    run = " ".join(shlex.quote(arg) for arg in (RUN_ARGS + ["--name", container, selected["ref"]]))
    _run_remote(host, machine, run + "\n", timeout=180)
    status = _container_status(host, machine, container)
    if status != "running":
        raise RuntimeError(f"container {container} was created but status is {status or 'absent'}")
    return {"ok": True, "action": "created", "container": container, "status": status,
            "image": selected.get("ref"), "image_id": selected.get("id"),
            "archive": archive["path"] if archive else None}
