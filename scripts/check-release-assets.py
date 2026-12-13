#!/usr/bin/env python3
"""Check the complete set of release assets and their SHA-256 sidecars."""

import argparse
import hashlib
from pathlib import Path
import re


def release_assets(tag):
    version = tag.removeprefix("v")
    return [
        f"orch8-{tag}-x86_64-unknown-linux-gnu.tar.gz",
        f"orch8-{tag}-aarch64-unknown-linux-gnu.tar.gz",
        f"orch8-{tag}-x86_64-apple-darwin.tar.gz",
        f"orch8-{tag}-aarch64-apple-darwin.tar.gz",
        f"orch8-{tag}-x86_64-pc-windows-msvc.zip",
        f"Orch8Mobile-{tag}.xcframework.zip",
        f"orch8-mobile-{tag}.aar",
        f"orch8-bindings-{tag}.zip",
        f"Orch8KmpBridge-{tag}.swift",
        f"orch8-engine-native-{version}-linux-x64-musl.tar.gz",
        f"orch8-engine-native-{version}-linux-arm64-musl.tar.gz",
    ]


def verify(directory, tag):
    assets = release_assets(tag)
    expected = {name for asset in assets for name in (asset, f"{asset}.sha256")}
    actual = {path.name for path in directory.iterdir()}
    if expected != actual:
        missing = ", ".join(sorted(expected - actual)) or "none"
        unexpected = ", ".join(sorted(actual - expected)) or "none"
        raise ValueError(f"release assets differ (missing: {missing}; unexpected: {unexpected})")

    for asset in assets:
        path = directory / asset
        checksum = directory / f"{asset}.sha256"
        if any(file.is_symlink() or not file.is_file() for file in (path, checksum)):
            raise ValueError(f"expected regular asset and checksum files for {asset}")
        if not path.stat().st_size:
            raise ValueError(f"empty release asset: {asset}")
        record = re.fullmatch(r"([0-9a-fA-F]{64}) [ *](.+)", checksum.read_text().strip())
        if record is None or record[2] != asset:
            raise ValueError(f"invalid SHA-256 record for {asset}")
        with path.open("rb") as contents:
            digest = hashlib.file_digest(contents, "sha256").hexdigest()
        if record[1].lower() != digest:
            raise ValueError(f"checksum mismatch for {asset}")
    return len(assets)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("tag")
    args = parser.parse_args()
    try:
        count = verify(args.directory, args.tag)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
    print(f"Verified {count} release assets and SHA-256 sidecars")


if __name__ == "__main__":
    main()
