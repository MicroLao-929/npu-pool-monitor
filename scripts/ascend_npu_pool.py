"""Compatibility shim: old scripts/ascend_npu_pool.py entry point -> new client."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from npu_pool.client.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
