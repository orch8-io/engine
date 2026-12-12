#!/usr/bin/env python3
"""Regression tests for the pre-publication release asset gate."""

import hashlib
import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    "release_assets", Path(__file__).with_name("check-release-assets.py")
)
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)

TAG = "v0.8.0"
WINDOWS = f"orch8-{TAG}-x86_64-pc-windows-msvc.zip"
MUSL = "orch8-engine-native-0.8.0-linux-arm64-musl.tar.gz"


class CheckReleaseAssets(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        for asset in release.release_assets(TAG):
            payload = asset.encode()
            (self.directory / asset).write_bytes(payload)
            digest = hashlib.sha256(payload).hexdigest()
            (self.directory / f"{asset}.sha256").write_text(f"{digest}  {asset}\n")

    def test_complete_inventory(self):
        self.assertTrue((self.directory / WINDOWS).is_file())
        self.assertTrue((self.directory / MUSL).is_file())
        self.assertEqual(release.verify(self.directory, TAG), 11)

    def test_missing_windows_binary_even_with_other_archives(self):
        (self.directory / WINDOWS).unlink()
        with self.assertRaisesRegex(ValueError, "missing:.*windows-msvc"):
            release.verify(self.directory, TAG)

    def test_corrupted_archive(self):
        (self.directory / MUSL).write_bytes(b"damaged")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            release.verify(self.directory, TAG)

    def test_checksum_names_a_different_file(self):
        sidecar = self.directory / f"{WINDOWS}.sha256"
        sidecar.write_text(sidecar.read_text().replace(WINDOWS, MUSL))
        with self.assertRaisesRegex(ValueError, "invalid SHA-256 record"):
            release.verify(self.directory, TAG)

    def test_unexpected_asset(self):
        (self.directory / "old.zip").touch()
        with self.assertRaisesRegex(ValueError, "unexpected: old.zip"):
            release.verify(self.directory, TAG)


if __name__ == "__main__":
    unittest.main()
