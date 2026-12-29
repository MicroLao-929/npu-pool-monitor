import unittest

from npu_pool.tools.container_provision import (
    DEFAULT_CONTAINER,
    parse_archives,
    parse_local_images,
    select_latest_archive,
    select_latest_local_image,
)


class ImageSelectionTests(unittest.TestCase):
    def test_default_container_name(self):
        self.assertEqual(DEFAULT_CONTAINER, "vllm-ascend-latest1313")

    def test_newest_local_vllm_ascend_image_for_arch(self):
        text = "\n".join([
            "registry.example/vllm-ascend|nightly-a5-20261228|a|2026-12-28 22:42:13 +0800 CST",
            "registry.example/vllm-ascend|nightly-a5-20261225|b|2026-12-25 23:14:52 +0800 CST",
            "registry.example/vllm-ascend|nightly-a3-20261229|c|2026-12-29 09:00:00 +0800 CST",
            "registry.example/vllm-omni|v0.35-a5|d|2026-12-29 10:00:00 +0800 CST",
            "registry.example/vllm-ascend|<none>|e|555|2026-12-29 11:00:00 +0800 CST",
            "registry.example/other|latest|f|2026-12-29 12:00:00 +0800 CST",
        ])
        images = parse_local_images(text)
        chosen = select_latest_local_image(images, "A5")
        self.assertEqual(chosen["ref"], "registry.example/vllm-ascend:nightly-a5-20261228")
        self.assertEqual(len(images), 5)

    def test_local_falls_back_to_archive_when_only_other_arch(self):
        images = parse_local_images(
            "registry.example/vllm-ascend|nightly-a5|a|2026-12-28 22:42:13 +0800 CST\n"
        )
        self.assertIsNone(select_latest_local_image(images, "A3"))
        archives = parse_archives("\n".join([
            "100\t10\t/mnt/share/images/old-vllm-ascend-a3.tar.gz",
            "300\t10\t/mnt/share/images/new-vllm-ascend-a5.tar",
            "400\t10\t/mnt/share/vllm-ascend-nightly-a3-arm64.tar.gz",
            "500\t10\t/mnt/share/vllm-ascend-a5-notes.tar.gz.sha256",
            "600\t10\t/mnt/share/vllm-ascend-patch.zip",
        ]))
        chosen = select_latest_archive(archives, "A3")
        self.assertTrue(chosen["path"].endswith("vllm-ascend-nightly-a3-arm64.tar.gz"))

    def test_archive_underscore_and_extension_filter(self):
        archives = parse_archives("\n".join([
            "100\t10\t/mnt/share/images/vllm_ascend-a5-old.tar",
            "200\t10\t/mnt/share/images/vllm_ascend-a5-new.tgz",
            "250\t10\t/mnt/share/images/vllm_ascend-a5-newer.tar.gz.sha256",
            "300\t10\t/mnt/share/images/vllm-ascend-a3.tar",
        ]))
        chosen = select_latest_archive(archives, "A5")
        self.assertEqual(chosen["path"], "/mnt/share/images/vllm_ascend-a5-new.tgz")


if __name__ == "__main__":
    unittest.main()
