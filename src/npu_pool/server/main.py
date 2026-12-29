"""Entry point for the local NPU pool service (python -m npu_pool.server.main)."""
import sys
from pathlib import Path


def main():
    if __package__ in (None, ""):
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
        from npu_pool.server.service import serve
    else:
        from .service import serve
    return serve()


if __name__ == "__main__":
    raise SystemExit(main())
