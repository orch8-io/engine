# I-H14 gRPC boundary implementation report

## Changes

- All 37 RPCs remain in `proto/orch8.proto`. Marked the 28 management methods
  deprecated with protobuf method options. Retained the exact nine approved
  methods, including telemetry and both streams; no message/field changes.
- `GrpcAuthService::call` now counts each deprecated request once at ingress,
  including rejected auth/role attempts. Metric:
  `orch8_grpc_deprecated_rpc_requests_total{rpc="<fixed method>"}`.
  An explicit 28-name allowlist prevents arbitrary path/identity labels.
- `build.rs` now emits `OUT_DIR/orch8_descriptor.bin` through the existing
  tonic generator. Added descriptor and middleware metric tests. Added only
  workspace `metrics` and dev `prost-types` dependencies; Cargo.lock records
  those existing package dependencies.
- `docs/GRPC_DEPRECATION.md` maps every deprecated method to REST and documents
  compatibility, generated artifacts, metric semantics, and count correction:
  37 present = 9 retained + 28 deprecated, rather than the TODO's stale 27.

## Validation evidence

- RED: `cargo test -p orch8-grpc --test deprecation_descriptor --offline`
  initially failed the retained-set assertion: all 37 methods were initially
  non-deprecated. Initial build took 4m35s.
- RED: `protoc --proto_path=proto --descriptor_set_out=/tmp/orch8-before-deprecation.bin proto/orch8.proto`,
  descriptor decoding with `protoc --decode=google.protobuf.FileDescriptorSet google/protobuf/descriptor.proto`,
  and Python count assertion failed with `expected 28 ... got 0` before edits.
- GREEN: generated after descriptor with the same protoc command (using
  `/tmp/orch8-after-deprecation.bin`), decoded it, and compared text in Python.
  Exactly 28 deprecated options exist. Removing only those options yields an
  exact match to the before descriptor: all other wire/service fields unchanged.
  Protoc reports only existing unused timestamp/struct import warnings.
- `git diff --check -- proto/orch8.proto orch8-grpc/Cargo.toml orch8-grpc/build.rs orch8-grpc/src/auth.rs orch8-grpc/src/lib.rs` passed.
- `rustfmt --edition 2024 --check orch8-grpc/src/deprecation_tests.rs orch8-grpc/tests/deprecation_descriptor.rs` passed.
- `cargo test -p orch8-grpc --lib deprecated_rpc_requests_count_once_at_auth_boundary --offline`
  was initially blocked by concurrent storage compilation: `instance_tx.rs`
  digest formatting lacked `LowerHex`. Root fixed that storage error; focused
  tests were queued, then terminated at parent request to let the central
  compile run against stabilized source. No metric RED execution is claimed: compilation blocked
  it before implementation, and source work proceeded per parent direction.

## Remaining release gates

Pending focused Rust descriptor/metric test success and the complete existing
`cargo test -p orch8-grpc` authorization/worker suite. Focused metric test sends
all 37 declared RPC paths twice, verifies 28 exact fixed-label counters, checks
retained and attacker-controlled paths create no series, and verifies a denied
role request counts without reaching the handler.

Generated Rust client/server and descriptor are build outputs, not checked-in
artifacts. Existing REST export scripts need no update for method options.
External SDK generation and broad packaging/wire release checks remain with
release integration; no external SDK artifact exists in this checkout.
