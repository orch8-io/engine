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


    def test_prerelease_names_and_windows_line_endings(self):
        tag = "v0.8.0-rc.1"
        expected = {
            f"orch8-{tag}-x86_64-unknown-linux-gnu.tar.gz",
            f"orch8-{tag}-aarch64-unknown-linux-gnu.tar.gz",
            f"orch8-{tag}-x86_64-apple-darwin.tar.gz",
            f"orch8-{tag}-aarch64-apple-darwin.tar.gz",
            f"orch8-{tag}-x86_64-pc-windows-msvc.zip",
            f"orch8-mobile-{tag}.aar",
            f"Orch8Mobile-{tag}.xcframework.zip",
            f"orch8-bindings-{tag}.zip",
            f"Orch8KmpBridge-{tag}.swift",
            "orch8-engine-native-0.8.0-rc.1-linux-arm64-musl.tar.gz",
            "orch8-engine-native-0.8.0-rc.1-linux-x64-musl.tar.gz",
        }
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for name in expected:
                data = name.encode()
                (root / name).write_bytes(data)
                line = f"{hashlib.sha256(data).hexdigest()}  {name}\r\n"
                (root / (name + ".sha256")).write_bytes(line.encode())
            self.assertEqual(release.verify(root, tag), 11)
            with self.assertRaisesRegex(ValueError, "missing"):
                release.verify(root, TAG)

    def test_missing_checksum(self):
        (self.directory / f"{WINDOWS}.sha256").unlink()
        with self.assertRaisesRegex(ValueError, "missing"):
            release.verify(self.directory, TAG)

    def test_extra_checksum_record(self):
        sidecar = self.directory / f"{WINDOWS}.sha256"
        sidecar.write_text(sidecar.read_text() * 2)
        with self.assertRaisesRegex(ValueError, "invalid SHA-256 record"):
            release.verify(self.directory, TAG)

    def test_empty_asset_with_matching_checksum(self):
        (self.directory / WINDOWS).write_bytes(b"")
        digest = hashlib.sha256(b"").hexdigest()
        (self.directory / f"{WINDOWS}.sha256").write_text(f"{digest}  {WINDOWS}\n")
        with self.assertRaisesRegex(ValueError, "empty"):
            release.verify(self.directory, TAG)

    def test_symlinked_asset_or_checksum(self):
        with tempfile.TemporaryDirectory() as temp:
            for name in (WINDOWS, f"{WINDOWS}.sha256"):
                with self.subTest(name=name):
                    source = self.directory / name
                    target = source.rename(Path(temp) / name)
                    source.symlink_to(target)
                    with self.assertRaisesRegex(ValueError, "regular"):
                        release.verify(self.directory, TAG)
                    target.replace(source)


if __name__ == "__main__":
    unittest.main()
