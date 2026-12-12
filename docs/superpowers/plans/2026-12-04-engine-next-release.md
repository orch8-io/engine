# Engine next release implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans or superpowers:subagent-driven-development to implement this plan task-by-task.

**Goal:** Implement and verify all requirements of ENGINE_TODO_NEXT_RELEASE.md.
**Architecture:** Guarded instance transactions own snapshot changes and typed events. Transport adapters share worker commands; durable intents drive terminal follow-ups and due-time indexes drive scheduler work.
**Tech Stack:** Rust, SQLx, PostgreSQL, SQLite, Tokio, Axum, Tonic.
**Spec:** `docs/superpowers/specs/2026-12-04-engine-next-release-design.md` (approved by user).

## Global Constraints

- Preserve previous lint fixes and published migrations/wire identities.
- No sequential fallback for transactions; tenant, claim, and ownership fences are mandatory.
- Snapshots remain authoritative; notifications are hints.
- Four backend matrix legs are required for release evidence; skipped tests are not success.
- Work in the user-selected checkout; no commits or publication of unfinished integration.

## Review Focus

- Cancellation racing resume must preserve all preexisting evidence on conflict.
- Worker receipt replay after hot-history cleanup must preserve tenant and claim isolation.
- Run/activation identity fences old deadlines and terminal intents.
- Encryption must cover new sensitive payloads and idempotency receipts.
- Mixed-version writers cannot silently bypass complete event-log semantics.

## Task 1: Shared traversal and fixtures (I-H16, I-H32)

Files: `orch8-types/src/sequence.rs`, evaluator/lint callers, `orch8-storage/src/testing/fixtures.rs`, existing harnesses.
Interfaces: public branch-aware `sequence::for_each_child_slice`; new Step/Context/WorkerTask builders alongside existing builders.
- [x] Add exhaustive branch-order and fixture-default regression tests.
- [x] Move traversal and fill builder gaps, migrate real consumers.
- [x] Run affected tests and Clippy.

## Task 2: gRPC boundary (I-H14)

Files: `proto/orch8.proto`, `orch8-grpc` interceptor/service and descriptor tests, generated docs.
Interfaces: fixed retained RPC set in spec; low-cardinality deprecated-RPC counter.
- [x] Add descriptor and usage regression tests.
- [x] Deprecate management methods without wire removal, count requests once.
- [x] Verify descriptors, authorization, worker behavior, generated contracts.

## Task 3: Small-item gaps (D-07–D-11, server binary)

Files: push, scheduler retry/deferred-wake tests, triggers, managed control, migration warnings, e2e binary helper.
Interfaces: existing cap/backoff/helper policies; no success ack for unknown/undecodable commands.
- [x] Verify existing fixes with focused tests; add missing regressions.
- [x] Fix uncovered gaps and run focused suites.

## Task 4: Instance transaction core and resume (I-C02, I-H01)

Files: new shared transaction types, backend transaction modules, encryption adapter, additive migrations, lifecycle/resume callers.
Interfaces: tenant-scoped `apply_instance_tx`, typed expectations/changes/events, operation receipts and version/sequence counters.
- [x] Add backend conformance tests for atomicity, replay, conflicts, scope, and encryption.
- [x] Implement SQL transaction boundary on both backends and decorator.
- [x] Replace resume's multi-write operation and remaining production blind state updates.
- [x] Run races, fault injection, backend matrix, migration contracts.

## Task 5: Shared worker commands (I-C01)

Files: new engine worker_completion module, HTTP/gRPC adapters, parity tests.
Interfaces: transport-neutral complete/fail; existing durable receipt/effect/lease contracts.
- [x] Add parity/replay/cancellation regression tests.
- [x] Move shared admission/commit/integration/breaker/provenance policy; retain authentication in adapters.
- [x] Run both transport suites and backend matrix.

## Task 6: Durable terminal policies (I-H02)

Files: lifecycle, scheduler, signals, saga/cancel handling, backend intents and tests.
Interfaces: `lifecycle::on_terminal`, run/event-keyed durable intent claim/ack.
- [x] Add terminal-source/policy matrix and restart tests.
- [x] Consolidate parent wakes, compensation, on_cancel and terminal outbox.
- [x] Verify restart/idempotency and stale-run isolation.

## Task 7: Durable waits, deadlines, events (I-H03/I-H08)

Files: await types/storage, due indexes/migrations, waiting sweep, human input, events routes/SSE.
Interfaces: run/activation-keyed await rows, earliest deadline projection, after_seq stream cursor.
- [x] Reproduce deadline-scale and await/SSE race cases.
- [x] Implement atomic awaits/projection, resumable backfill and keyset due queries.
- [x] Add replayable events routes with cursor validation and retention response.
- [x] Verify all backend legs, activation fences and mixed-version safety.

## Task 8: Scheduler wake and preloads (I-H09/I-H12/I-H13)

Files: scheduler, backend wake services, tree/step executor, counting tests.
Interfaces: backend-scoped Notify, PostgreSQL LISTEN hints, claim-scoped preload.
- [x] Add wake/reconnect/full-batch fairness and query-count baselines.
- [x] Notify after commits, supervised reconnect, capacity-bounded drain.
- [x] Reuse/batch context/output reads without weakening fences; verify counts.

## Task 9: Storage layout and enforcement (I-H06/I-H07/I-H35)

Files: domain capability modules, backend impl modules, clippy.toml, deny.toml, AGENTS.md, CI guards.
Interfaces: existing capability names/reexports; compatibility facade.
- [x] Add unsupported-capability and guard checks.
- [x] Split definitions and remove domain forwarders with conformance retained.
- [x] Ban blind state writes outside documented boundaries and obsolete dependencies.
- [x] Run complete lint, deny and standalone compilation.

## Task 10: Release integration

- [x] Review every spec requirement against production wiring and tests.
- [x] Run broad workspace/transport/backend/migration/generated-contract checks.
- [x] Fresh independent review, address material findings with regression tests.
- [x] Record evidence and remaining blockers per TODO ID without false completion.

## Progress ledger

- User approved design and implementation on 2026-12-04.
- Ruling: retain the existing dirty checkout rather than hiding prior lint fixes in a separate worktree; all changes remain reviewable together.
- Ruling: independent disjoint tasks may use parallel agents under dispatching-parallel-agents; coupled transaction/lifecycle work remains sequential.
- Traversal/builders, gRPC deprecation/metrics, shared completion, bounded small-item fixes, indexed deadlines, scheduler notifications, and safe preloads have implementations; verification remains pending central integration.
- InstanceTx and resume now have SQL implementations, encrypted event payloads bound to tenant/instance/operation, stable replay fingerprints, and transaction-local deadline updates. Initial SQLite regression caught an unnecessary deadline-trigger update advancing the version twice; fixed the no-op trigger write.
- Ruling: legacy snapshot updates increment mutation_version through DB triggers, so Version expectations also observe old mutation paths during rollout. The returned version is the actual committed snapshot version after projection updates.
- Ruling: verification uses per-command opt-level=0/codegen-units=16 and CARGO_INCREMENTAL=0. Saved Cargo configuration is untouched. Removed only regenerable target incremental cache after it grew to 16 GB and nearly filled disk.
- Started an isolated PostgreSQL 14 server on a private Unix socket under `/tmp/orch8-release-pg.2fhae4q9` for required backend tests; stop it after verification.
- Terminal snapshots/leased intents and typed human-input awaits are in progress; their features are not marked complete.

### Central integration development ledger (historical)

- Final transaction regressions: 36 passed on the required native/encrypted SQLite/PostgreSQL matrix, including child metadata lock ordering, cancellation/resume races, sealed audit/webhook delivery, Resume+MergeContextData, and one version increment when leaving Waiting with supplied deadlines.
- Capability layout 6, claimed SLA transition 12, durable await 8, release activation 3, transactional scheduler notification 1, and terminal intent 20 regressions passed. PostgreSQL was required with `ORCH8_REQUIRE_PG=1`, using only the isolated local Unix-socket server.
- Bridge matrix initially caught a test fixture omitting its required context-replacement expectation. Fixture correction and semantic output-delete event/version coverage are in progress; bridge completion is not claimed.
- Independent rereviews found and drove fixes for deadline version edges, output deletion event coverage, deferred worker report overtaking, and pending terminal policy retention during GC. Their final regressions remain required.
- Documentation links/examples, released-migration immutability, destructive-migration markers, SDK package contracts, standalone lockfile metadata, and cached cargo-deny policy/advisory checks passed. Cached advisory checks include optional workspace features and Node/Python/fuzz graphs; no online advisory freshness claim is made.
- Full workspace tests, final `make lint`, generated OpenAPI fingerprint/client checks and standalone compilation remain pending. Earlier source-specific report statements about pending central execution are historical; this ledger is the integration record.

### Closing record (2026-12-05)

All implementation/checklist tasks above are complete under the approved design.
The historical ledger and per-area reports preserve development-stage failures
and pending notes; the authoritative closing results and measurement limits are
in [release-validation-report.md](release-validation-report.md). Every original
integration target has successful evidence after corrections, with added wake
and deadline matrix coverage. Final workspace lint, affected library suites,
standalone package Clippy, browser Wasm, doctests and generated clients passed.
The isolated PostgreSQL server was stopped. No commit or publication was made.
No retrospective runtime RED claim is made for tests originally added while
compilation was centrally coordinated; actual failed integration runs remain
recorded and drove the fixes.

## Full-scope continuation (user: “do all”)

Ruling: reopen the two previously disclosed limits: remove the optional-domain
compatibility requirement and remaining native facade forwarding, and meet the
simple-step round-trip budget with real wire measurements. This supersedes the
prior completion status for I-H06/I-H07 and I-H12/I-H13. Preserve all existing
claim, tenant, continuity, encryption and event guarantees.

### Task 11: Complete storage boundary

- [x] Permit full-service/core backends with unsupported optional capabilities.
- [x] Migrate callers and decorators to explicit accessors without policy bypass.
- [x] Replace native thin forwarding entries with direct SQL implementations;
  retain genuine shared transaction helpers.
- [x] Reject sequential externalization defaults before writes.
- [x] Run full compilation, conformance, bindings and lint.

Implementation subchecks:

- [x] Remove the five optional-domain bounds from `StorageBackend`, retain root
  trait reexports and add the full-service `Limited` unsupported fixture.
- [x] Keep encryption/fault capability access on each decorator's own object;
  retain fault interception through opaque public/encoded flat sessions.
- [x] Move 936 actual native method bodies into direct trait implementations,
  retaining genuinely shared transaction and encoding helpers.
- [x] Reject unsupported atomic externalization/resource-batch/counter defaults
  before writes; fence ordinary flat/tree counters with the original claim.

### Task 12: Real simple-step round-trip target

- [x] Reproduce the current excess using a transparent PostgreSQL wire proxy,
  counting Sync/SimpleQuery, prepare, pool health, BEGIN/COMMIT and complete tick.
- [x] Fuse native simple-step admission and final persistence on the server,
  preserving runtime patching, tenant/claim/run fences, sentinels, events,
  guarded counters, cancellation and cooperative priority boundaries.
- [x] Keep arbitrary native effects, remote dispatch and feature-rich cases on
  existing guarded paths; do not classify user overrides as trusted pure code.
- [x] Verify actual native/encrypted wire budget, result parity and authority
  races, then complete final lint/standalone and regression checks.

Implementation subchecks:

- [x] Observe real wire RED: two/eight-step complete ticks used 308/656 exchanges,
  or 58 per added step, with pool and transaction overhead counted.
- [x] Observe warm native/encrypted GREEN: 197/221 exchanges, exactly four per
  added eligible step, with zero Parse/Prepare packets after warmup.
- [x] Add positive builtin/feature qualification, guarded server prepare/finish,
  replay identity, sealed payloads and nested fault-policy coverage.
- [x] Record 34 focused passing cases and the 11-case review rerun in the linked
  implementation reports; retain cold/failure/rich-feature measurement limits.

Final compilation, conformance, standalone bindings, migration immutability,
full lint and all review regressions passed. The closing release record supplies
the final evidence; earlier measurements remain historical.

### Task 13: Integrate strict authority with control-only operations

The first full continuation run exposed legitimate control operations that must
not use ordinary InstanceTx progress authority. Keep its new archival/nonlocal
protections strict.

- [x] Add atomic SQLite migration-source finalization: exact exported snapshot,
  fenced owner transfer, source pause, committed marker/event and replay receipt.
- [x] Add narrowly derived ownership parking with tenant/original claim/run and
  exact observed-owner fences; preserve context, outputs and waits. The original
  212 optional methods remain; this command adds one (continuity 121, total 213).
- [x] Reconcile permanently revoked/archived mobile terminal policies without
  dispatch; retain retry behavior for temporary source-cut/owner transitions.
- [x] Correct test-only lease timestamp and coalesced wake assumptions.
- [x] Reject historical parking after another namespace becomes the current
  owner; sorted touching-owner locks and 16 native/encrypted regressions.
- [x] Verify all corrections, then repeat workspace lint/tests, portability,
  generated contracts and final documentation/migration gates on frozen source.

### Full-scope closing record (2026-12-05)

All continuation tasks are complete. The clean workspace command passed 327
targets with 13,064 successful cases and no failures; two integration tests and
eight doctest examples retain their existing ignores. Final lint15, native and
encrypted four-exchange slope with the ceiling enabled, all five portability
gates, strict Rustdoc, generated clients, migration/SDK/documentation checks
passed. The isolated PostgreSQL server was stopped. No commit, publication or
production migration was performed. The authoritative evidence is in
[release-validation-report.md](release-validation-report.md).
