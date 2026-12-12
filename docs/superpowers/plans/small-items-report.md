# Small-item implementation evidence

Working-tree evidence for D-07 through D-11 and server binary freshness.
Released migrations are unchanged.

| Gate | Implementation / tests | Result |
| --- | --- | --- |
| D-07 | Existing tenant-first permit ordering and inactive registry pruning retained. New real black-holed socket test saturates 16 tenant permits, admits another tenant, then verifies caller cancellation releases tenant/global permits. | Initial `cargo test -p orch8-engine --lib push::tests`: 6 passed. Expanded suite interrupted to avoid the shared Cargo build queue; central verification pending. |
| D-08 | Existing 50,000 transient cap, 10,000 deferred cap, owner identity, and retry generation fencing retained. New local-recorder tests exercise 50,001 transient entries, oldest eviction and exact eviction count; deferred age/capacity eviction and metrics. Existing deferred fault/recovery tests retained. | Focused suites interrupted; central verification pending. |
| D-09 | Removed success acknowledgement for unknown commands. Known malformed, unknown and undecodable frames all remain pending. Global once/minute diagnostic excludes arbitrary bodies/IDs and advises upgrade. Existing plain acknowledgement wire format unchanged. NODE_ROLES documents operator handling. | Managed-control focused suite interrupted; central verification pending. |
| D-10 | Added actual repeated panic tests, healthy-run restart count reset, prompt shutdown during backoff bookkeeping, and retired listener replacement fencing. Existing capped delay and sync-window tests retained. | Focused trigger suite interrupted; central verification pending. |
| D-11 | Added table-specific threshold equality/below-threshold and applied/pending migration decisions, without million-row fixtures. Runbook now includes nullable column preparation, both tenant indexes online, remaining 104/105 drop locks; corrected misleading claim that 105 only changes parameters. | Migration warning suite interrupted; central verification pending. |
| Server binary | Retained Cargo freshness ownership, explicit override, target/triple/debug/release/custom profile selection. Extracted testable resolver. Added fake Cargo invocation after dependency-file change despite an existing binary, explicit override bypass and failure propagation tests. | Binary helper focused suite interrupted; central verification pending. |

The fake Cargo test establishes unconditional build invocation and matching paths;
Cargo itself remains responsible for real dependency graph freshness. It does not
claim a full server rebuild was performed after touching real workspace sources.

Outstanding release evidence: expanded focused suites must finish (queued builds were cancelled at root request); dedicated push
timeout permit-release coverage is not yet separate from cancellation coverage.
PostgreSQL backend-required acceptance remains part of the root release gates;
these migration policy unit tests do not establish a live PostgreSQL migration.


Focused commands for central verification (use `--offline --locked`):

- `cargo test --offline --locked -p orch8-engine --lib push::tests`
- `cargo test --offline --locked -p orch8-engine --lib bounds_tests`
- `cargo test --offline --locked -p orch8-engine --lib triggers::tests`
- `cargo test --offline --locked -p orch8-engine --lib deferred_wake`
- `cargo test --offline --locked -p orch8-engine --lib transient_retry`
- `cargo test --offline --locked -p orch8-server --bin orch8-server managed_control::tests`
- `cargo test --offline --locked -p orch8-storage --lib heavy_migration`
- `cargo test --offline --locked -p orch8-e2e --lib server_binary_tests`
- `cargo test --offline --locked -p orch8-engine --lib deadline_tests`
- `cargo test --offline --locked -p orch8-engine --lib waiting_sweep`

I-H08 implementation: migration 176 / SQLite schema 93 add active timer rows,
indexed earliest due projection and state-exit cleanup triggers. New bounded due
queries support `(deadline_at,id)` keysets and decrypt through the wrapper. The
primary sweep selects due rows; one separate UUID-keyset page per tick reconciles
mixed writers and recovers joins without timeouts. Native lifecycle parking is
wired by the root's atomic transaction command. Tests cover >64 pages of unrelated
waiters, keysets, stale/foreign registration refusal, legacy state cleanup,
completed nodes and loop activation identity. Tests are pending central execution;
this report does not assert release acceptance or mixed-writer activation.
