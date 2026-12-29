"""Single-instance lock and service process helpers."""
import json
import os
import time
from pathlib import Path

from ..common.state import state_dir, read_json, atomic_write


class InstanceLock:
    """OS-level exclusive lock for one state directory (auto-released on crash)."""
    def __init__(self, path=None):
        self.path = Path(path) if path else (state_dir() / "service.lock")
        self.handle = None

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)
        handle = open(self.path, "r+b")
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(1_048_576)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            return False
        self.handle = handle
        return True

    def write_owner(self, owner):
        handle = self.handle
        if handle is None:
            return
        data = json.dumps(owner, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        handle.seek(0)
        handle.truncate()
        handle.write(data)
        handle.flush()

    def owner(self):
        return read_json(self.path, {}) or {}

    def release(self):
        handle, self.handle = self.handle, None
        if handle is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(1_048_576)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                handle.close()
            except OSError:
                pass
