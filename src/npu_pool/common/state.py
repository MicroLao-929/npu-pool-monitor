"""Local state directory and file helpers (never inside the git checkout)."""
import json
import os
import sys
import tempfile
import time
from pathlib import Path

def repo_root():
    return Path(__file__).resolve().parents[3]


def state_dir():
    override = os.environ.get("NPU_POOL_STATE_DIR")
    if override:
        return Path(override).expanduser().resolve()
    if os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return Path(base) / "npu-pool"
    base = os.environ.get("XDG_STATE_HOME") or str(Path.home() / ".local" / "state")
    return Path(base) / "npu-pool"


def ensure_state():
    path = state_dir()
    path.mkdir(parents=True, exist_ok=True)
    return path


def file_path(name):
    return state_dir() / name


def pack(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def atomic_write(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(data, str):
        data = data.encode("utf-8")
    with tempfile.NamedTemporaryFile("wb", dir=path.parent, delete=False) as handle:
        handle.write(data)
        temporary = Path(handle.name)
    try:
        for attempt in range(8):
            try:
                os.replace(temporary, path)
                return
            except PermissionError:
                if attempt == 7:
                    raise
                time.sleep(0.025 * (attempt + 1))
    finally:
        with_suppress = getattr(temporary, "unlink", None)
        if with_suppress:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


def write_json(path, value):
    atomic_write(path, pack(value))
