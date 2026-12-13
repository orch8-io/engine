#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../packages/swift"
export ORCH8_MOBILE_LOCAL_XCFRAMEWORK=1
udid="$(xcrun simctl list devices available -j | python3 -c '
import json, sys

devices = json.load(sys.stdin)["devices"]
for runtime, items in sorted(devices.items(), reverse=True):
    if "iOS" not in runtime:
        continue
    for device in items:
        if device["name"].startswith("iPhone") and device["isAvailable"]:
            sys.exit(print(device["udid"]))
sys.exit("no iPhone simulator available")
')"
xcodebuild test -scheme Orch8Mobile -destination "platform=iOS Simulator,id=$udid" \
  SWIFT_STRICT_CONCURRENCY=complete SWIFT_TREAT_WARNINGS_AS_ERRORS=YES
