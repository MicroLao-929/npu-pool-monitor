import json
import os
import pathlib
import tempfile
import unittest

from npu_pool.common import registry
from npu_pool.common.arch import model_arch, row_arch
from npu_pool.common.npu_smi import process_table
from npu_pool.common.state import state_dir, write_json, read_json
from npu_pool.server.lifecycle import InstanceLock


class StateRegistryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old = os.environ.get("NPU_POOL_STATE_DIR")
        os.environ["NPU_POOL_STATE_DIR"] = self.tmp.name
        self.root = pathlib.Path(self.tmp.name)

    def tearDown(self):
        if self.old is None:
            os.environ.pop("NPU_POOL_STATE_DIR", None)
        else:
            os.environ["NPU_POOL_STATE_DIR"] = self.old
        self.tmp.cleanup()

    def test_env_override_and_atomic_json(self):
        self.assertEqual(state_dir(), self.root)
        write_json(self.root / "x.json", {"a": 1})
        self.assertEqual(read_json(self.root / "x.json"), {"a": 1})

    def test_default_state_dir_is_repo_local(self):
        old = os.environ.pop("NPU_POOL_STATE_DIR", None)
        try:
            repo = pathlib.Path(__file__).resolve().parents[1]
            self.assertEqual(state_dir(), repo / ".npu-pool")
        finally:
            if old is not None:
                os.environ["NPU_POOL_STATE_DIR"] = old

    def test_machines_and_settings(self):
        write_json(self.root / "settings.json", {
            "default_arch": "A5", "service": {"port": 19999},
            "arch_profiles": {"A5": {"workdir": "/mnt/share/demo"},
                              "A3": {"workdir": "/mnt/share/demo"}},
        })
        machines = {
            "192.0.2.10": {"host": "192.0.2.10", "arch": "A5",
                           "ssh": {"user": "u", "port": 22, "jump": None},
                           "container": "c-a5", "enabled": True, "preferred": True, "last_resort": False},
            "192.0.2.11": {"host": "192.0.2.11", "arch": "A3",
                           "ssh": {"user": "u", "port": 22, "jump": "u@192.0.2.1"},
                           "container": "c-a3", "enabled": True, "preferred": False, "last_resort": True},
        }
        registry.save_machines(machines)
        loaded = registry.load_machines()
        self.assertEqual(registry.load_inventory(loaded), {"192.0.2.10": "c-a5", "192.0.2.11": "c-a3"})
        self.assertEqual(registry.load_host_arch(loaded), {"192.0.2.10": "A5", "192.0.2.11": "A3"})
        self.assertEqual(registry.preferred_host("A5", loaded), "192.0.2.10")
        self.assertEqual(registry.last_resort_hosts(loaded), frozenset({"192.0.2.11"}))
        self.assertEqual(registry.workdir_for("A5"), "/mnt/share/demo")
        self.assertEqual(registry.service_port(), 19999)

    def test_arch_and_parser(self):
        self.assertEqual(model_arch("Ascend950DT"), "A5")
        self.assertEqual(model_arch("Ascend910"), "A3")
        self.assertIsNone(model_arch("Ascend310"))
        row = {"cards": {str(i): {"model": "Ascend910"} for i in range(8)}}
        self.assertEqual(row_arch(row), "A3")
        raw = "| 0     Ascend910           | OK   | 1 2 0 / 0 |\n| 0     0                   | bus  | 0 0 / 0 48144/ 65536 |\n" \
              "| NPU     Chip              | Process id | Process name | Process memory(MB) | Process id in container |\n" \
              "| 0       0                 | 123 | python3 | 10 | NA |\n"
        cards, valid = process_table(raw)
        self.assertEqual(cards[0]["model"], "Ascend910")
        self.assertEqual(cards[0]["hbm_mb"], 48144)
        self.assertEqual(cards[0]["processes"][0]["pid"], 123)
        self.assertFalse(valid)  # only one of 8 NPUs present

    def test_instance_lock_exclusive_and_released(self):
        first = InstanceLock(self.root / "service.lock")
        second = InstanceLock(self.root / "service.lock")
        self.assertTrue(first.acquire())
        self.assertFalse(second.acquire())
        first.write_owner({"pid": 1, "port": 1})
        self.assertEqual(second.owner()["pid"], 1)
        first.release()
        self.assertTrue(second.acquire())
        second.release()


class RepoHygieneTests(unittest.TestCase):
    def test_no_runtime_files_or_private_ips_tracked(self):
        root = pathlib.Path(__file__).resolve().parents[1]
        forbidden_dirs = {"machines.json", "settings.json", "api.token", "service.lock", "service.json"}
        import re
        ip = re.compile(r"\b(?:10|141|172\.(?:1[6-9]|2\d|3[01])|192\.168)\.\d{1,3}\.\d{1,3}\b")
        allow = {"192.0.2.10", "192.0.2.11", "192.0.2.1"}
        for path in root.rglob("*"):
            if not path.is_file() or ".git" in path.parts or "__pycache__" in path.parts or ".npu-pool" in path.parts:
                continue
            if path.name in forbidden_dirs:
                self.fail(f"runtime state file present in repo: {path}")
            if path.suffix.lower() in {".py", ".md", ".html", ".json", ".ps1", ".bat"}:
                text = path.read_text(encoding="utf-8", errors="ignore")
                self.assertNotIn("l006" + "23238", text, str(path))
                self.assertNotIn("vllm-" + "ascend1103", text, str(path))
                for match in ip.findall(text):
                    self.assertIn(match, allow, f"private IP {match} in {path}")

    def test_runtime_state_dir_is_gitignored(self):
        root = pathlib.Path(__file__).resolve().parents[1]
        entries = (root / ".gitignore").read_text(encoding="utf-8").splitlines()
        self.assertIn(".npu-pool/", [line.strip() for line in entries])


if __name__ == "__main__":
    unittest.main()
