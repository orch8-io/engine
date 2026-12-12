# Storage capability layout (I-H06/I-H07)

Status: final source is frozen. Focused continuation, review/repair batches, the final parking/wire run, workspace lint15 and the clean full-workspace run passed. All five final portability gates, contracts and strict Rustdoc also passed. Final documentation-only lint15 and Markdown link checks passed; the private PostgreSQL test server was stopped. The current continuation in [release-validation-report.md](release-validation-report.md) owns the consolidated verification record.

## Implemented boundary

The five optional traits live in public `capabilities` modules with root reexports: `ResourceStore`, `MobileSyncStore`, `ContinuityStore`, `InvariantStore` and `EvaluationStore`. The original 212 signatures remain available (59 resource, 22 mobile sync, 120 continuity, 9 invariant and 2 evaluation). The later narrow `park_instance_for_ownership` command adds one continuity method: 121 continuity methods and 213 optional-domain methods in total. Structural fingerprints protect the definitions; the resource batch fallback hardening and this additive continuity command update their fixtures intentionally.

`CoreStorage` requires core workflow persistence and `OptionalCapabilities`. `StorageBackend` adds admin, telemetry, attention, AI, tenancy and push-outbox services, and no longer requires the five optional traits. A full-service `Limited` fixture implements that backend without implementing any optional domain trait. Missing `resources()`, `mobile_sync()`, `continuity()`, `invariants()` and `evaluation()` accessors return `StorageError::Unsupported`.

Consumers now obtain optional domains explicitly. Native SQLite/PostgreSQL providers expose supported domains; encryption and fault decorators check the inner capability and return their own trait object, preserving wrapper policy. The legacy boolean `artifacts_enabled()` deliberately reports false when resources are unsupported. Trait-aware delegation retains the independent core `InstanceStore::batch_save_externalized_state` method, and the seven execution-control UFCS calls retain their original claim fences through the appropriate accessor.

The native extraction moved **936 actual method bodies** from one-use forwarding helpers into direct backend trait implementations. Core/service implementation modules now contain their SQL and transaction bodies, alongside the optional domain implementations. Genuinely shared transaction, encoding and query helpers remain shared. This completes the requested thin-forwarding removal; it does not claim removal of useful internal helpers or the `StorageBackend` type.

## Atomic defaults and authority

Core externalized instance creation, batch creation and context update defaults reject nonempty payload writes before mutation. The optional resource batch default likewise rejects nonempty batches without an atomic override and accepts an empty batch. The unclaimed step-counter default now rejects before writes instead of performing a read/modify/write fallback. Native atomic overrides remain available.

The ordinary scheduler and tree evaluator use `increment_total_steps_claimed`, carrying tenant and original claim through native ownership guards. Its SQL patches only the runtime counter, preserves exact application-data ciphertext and saturates at `u32::MAX`. Current physical owners in `Owned` or `Completed` remain supported; stale claims and nonlocal/transferring authority reject.

The opaque flat-session API also retains decorator policy: all four prepare/finish entrypoints, including encoded variants, run through the existing fault interceptor. Session hooks have their own recognized names without changing the backend method inventory. Lost-response replay, failure-before-write and pause behavior remain observable through either encryption/fault wrapper order.

The subsequent review added new-command InstanceTx archive/ownership/quarantine guards using shared native authority helpers, while committed receipts remain replayable before authority rejection. PostgreSQL release activation now rechecks activation/protocol under a row lock after acquiring maintenance table locks, so concurrent activators cannot quarantine new post-cutover work twice. These review changes require the final regression pass described below.

## Narrow nonlocal deactivation adapters

Generic InstanceTx authority checks remain strict. The local SQLite CLI migration source uses `finalize_cloud_migration_source`, a narrow atomic adapter that checks the exact exported tenant/state/run/claim/timestamp, migration marker, closed signal cut and fenced owner. Target ownership/location, source pause, committed metadata, a routing-only event and a stable receipt commit together. Replay binds the same migration/target/owner epoch and exported snapshot while excluding a newly generated request timestamp. Context/runtime ciphertext is untouched.

The added continuity `OwnershipPark` command carries tenant, physical ID, original claim/run and the exact observed owner. Storage derives only a future Scheduled deferral, Paused compensation stop or Waiting superseded-source park. PostgreSQL locks the instance namespace and every touching/observed continuity row in stable order before the native row; SQLite uses its immediate write reservation with the same complete owner set. A different current namespace takes precedence over an unchanged historical observation. No context/output/wait progress can accompany parking, and read-only/quarantine/retirement/proxy/cut guards remain in force.

SQLite terminal reconciliation also reuses canonical mobile admission proof to classify permanent archive/withdrawal/ownership denials as ambiguous rather than retrying forever. Temporary same-physical ownership/cut transitions retain retry behavior. These are narrow stop/reconciliation paths, not generic nonlocal write exceptions.

## Recorded evidence

- Compile RED: `/tmp/orch8-capability-red.log` showed the five missing optional bounds on the limited full-service backend. That initial generated fixture also had argument-parser errors, subsequently corrected; this is not presented as a clean behavioral run.
- Runtime RED: `/tmp/orch8-resource-default-red.log` demonstrated the unsafe successful resource batch fallback; `/tmp/orch8-counter-default-red.log` demonstrated the counter fallback mutation. Production defaults were changed after those failures.
- Runtime RED: `/tmp/orch8-counter-claim-red.log` showed both flat and tree old ticks incrementing a replacement run. The six counter cases subsequently passed in the focused continuation run, including all four native/encrypted backend legs.
- Runtime RED: `/tmp/orch8-flat-fault-red.log` showed an unknown nested hook. Six flat-session fault tests subsequently passed, including native/encrypted replay and encoded interception.
- `/tmp/orch8-fullscope-focused.log`: **34 passed**, covering capability layout (6), claimed counters (6), native fused authority/replay/encryption (11), flat fault policy (6), handler/feature guards (4) and real wire accounting (1). The capability and counter matrices ran SQLite, encrypted SQLite, PostgreSQL and encrypted PostgreSQL.
- `/tmp/orch8-review-green1.log`: **11 passed** in the review rerun: six handler/feature guards, one wire regression and four release-activation cases, including concurrent activation. These overlap the focused run and are not 11 additional distinct tests.
- Corrected `/tmp/orch8-authority-red2.log` demonstrated all 12 archive/nonlocal InstanceTx regressions failing because new mutations were accepted. `/tmp/orch8-review-green2.log` subsequently passed those 12 cases and 36 existing InstanceTx cases; the storage repair batch reran all 12 authority cases successfully.

## Final-source repair checkpoint

- `/tmp/orch8-fullscope-repair-storage-control.log`: **86 passed** (capability layout 6, atomic CLI source finalizer 3, InstanceTx authority 12, ownership parking at its then-current 12-case revision, terminal intents 53).
- `/tmp/orch8-fullscope-repair-cli-migration.log`: **17 passed**; the atomic source finalizer preserves migration success and rejects an operator change before acknowledgement without advancing ownership.
- `/tmp/orch8-fullscope-repair-scheduler-control.log`: **106 passed**.
- `/tmp/orch8-fullscope-repair-terminal-recovery.log`: **5 passed**.
- `/tmp/orch8-fullscope-repair-mobile-scopes.log`: **236 passed**, covering the permanent mobile classification/retention repairs.
- `/tmp/orch8-parking-current-owner-red.log`: all four backend cases reproduced historical owner A incorrectly parking newly current Owned namespace B. The complete final 16-case parking suite then passed in `/tmp/orch8-fullscope-final-parking-wire.log`, alongside the wire test (**17 passed** in that run). Native and encrypted final-source wire totals are 238/262 for two/eight steps, zero Prepare after warmup, four exchanges per added step with the ceiling 1000 enabled.
- `/tmp/orch8-fullscope-lint14.log`: workspace `make lint` passed, including formatting and all-target Clippy with warnings denied.

The first broad run's 15 failures were corrected, including the upgrade fixture. Their targeted evidence remains above; the final core result is now complete.

## Clean final core verification

The clean full-workspace command exited **0** in `/tmp/orch8-fullscope-workspace-tests-final.log`. The parsed `/tmp/orch8-fullscope-test-summary.json` records **327 targets, 13,064 passed, zero failed and ten ignored**:

| Final core target kind | Targets | Passed | Failed | Ignored |
| --- | ---: | ---: | ---: | ---: |
| Unit/binary | 14 | 5,720 | 0 | 0 |
| Integration | 302 | 7,339 | 0 | 2 |
| Doctest | 11 | 5 | 0 | 8 |
| Total | 327 | 13,064 | 0 | 10 |

The ignored count is corrected from eight to ten: the initial parser missed two ignored cases in the engine's second doctest harness summary. Passed counts and target counts are unchanged; the final breakdown is two ignored integration cases and eight ignored doctest cases.

These are the clean final core-run totals. Earlier focused/review/repair batches overlap this run and are not added to them. The original broad run's 15 failures and the observed runtime REDs remain historical evidence; their corrections are now covered by this clean pass.

## Final portability, contracts and Rustdoc proof

All five final portability gates exited **0** in `/tmp/orch8-fullscope-portability-final-gate-results.json`: Node Clippy, Python Clippy, fuzz Clippy, minimal-feature storage and browser Wasm.

OpenAPI export, schema export, client fingerprint and generated Rust/JavaScript client checks exited **0**, recorded in `/tmp/orch8-fullscope-contracts-openapi-export.log`, `/tmp/orch8-fullscope-contracts-schema-export.log`, `/tmp/orch8-fullscope-contracts-client-fingerprint.log` and `/tmp/orch8-fullscope-contracts-generated-clients.log`. The fingerprint is unchanged: `3c617d27d0d3cf7ad990c6f8ba44b583483e4d709c52657b659ca1df9555edbf`.

Strict Rustdoc exited **0** in `/tmp/orch8-fullscope-rustdoc-final.log` after 13 stale helper links were corrected in five files. Those changes were documentation-only; functional source remains frozen.

Final `make lint` (lint15), Markdown link checks and private PostgreSQL shutdown passed after the documentation-only corrections. Logs: `/tmp/orch8-fullscope-lint15.log`, `/tmp/orch8-final-docs.log`, `/tmp/orch8-fullscope-pg-stop.log`. These reports do not substitute for the authoritative closing record in `release-validation-report.md`.
