# Compatibility instance event bridge

Migration 182 / SQLite schema 98 adds semantic events for newly committed writes
from compatibility storage adapters. There is no history backfill and legacy
audit rows are not reclassified as instance events.

The bridge is installed at the SQL boundary, in the same transaction/statement
as its originating write:

- Changes to `task_instances.state` or `next_fire_at` append `StateChanged`.
- Changes to `task_instances.context` append `ContextChanged`.
- Appended `block_outputs` rows append `OutputSaved`; semantic removals append
  `OutputRemoved`. Both invalidate the parent snapshot mutation version.

This covers API state PATCH, gRPC/control state updates, bulk state actions,
conditional/claimed state writes, scheduler claims, lifecycle compatibility
transactions, worker acceptance/integration state/context writes, and ordinary
output append/removal/iteration-reset/compaction helpers. Event payloads contain only fixed source metadata and
routing IDs/transition states, never context or output values. Encrypted storage
readers accept plaintext routing-only bridge events and continue opening sealed
explicit-command payloads.

Explicit `InstanceTx` commands insert/delete `instance_tx_active` inside their
existing parent-row transaction. The marker remains present through all snapshot,
output, head, event and receipt writes. It suppresses bridge events, so explicit
events and operation replay do not acquire duplicates. Failed commands roll back
the marker along with all changes. Parent locking serializes event sequences.
PostgreSQL output `BEFORE INSERT` locks the parent before its foreign-key lock;
SQLite's write serialization provides the corresponding statement boundary.
Failure while appending an event rolls back its snapshot/output write and sequence.

Covered source paths include `instances::{conditional_update_state_on,
write_lifecycle}`, claimed-write adapters, scheduler claim SQL, and
`worker_outcome` integration SQL on both native backends. No caller-side
best-effort event emission was added. Explicit engine state-transition validation
and compatibility CAS semantics remain separate contracts.

Added central checks (four-backend macros, PostgreSQL required for acceptance):

- `cargo test --offline --locked -p orch8-storage --test instance_event_bridge`
- `cargo test --offline --locked -p orch8-api --test instance_events`

The storage matrix covers legacy state/context/output/claim sequences, hidden
foreign tenants, plaintext-secret exclusion, explicit command suppression and
replay, marker cleanup on rollback, event-failure rollback, contiguous sequences,
and concurrent output/state serialization. The API regression PATCHes a real
state route and reads the resulting event through both page and SSE endpoints.

Completed local checks: Python sqlite3 executed the bundled schema plus bridge,
verified state/output events and head/snapshot versions, checked operation UUID
agreement between record and index columns, and confirmed output bodies are not
copied into events. `git diff --check` passed. New Rust tests await root-owned
central execution; no agent Cargo commands were started.

Standalone execution-node changes are not independently bridged. Explicit
`InstanceTx` node/output changes retain their declared command events. Semantic
output DELETEs now use parent-first transactions in every public single, batch,
all, sentinel, by-ID and compaction wrapper; claimed/private connection helpers
retain the same lock order in their caller's existing transaction. By-ID deletion
reads ownership without taking a child lock, locks the parent, then rechecks
ownership in DELETE. A failed removal event rolls back deletion/version/sequence.

Aggregate retention differs from semantic deletion. Parent cascades skip removal
events after their owner disappears. Sequence deletion already locks every native
parent before deleting outputs and uses the transaction marker to suppress
retention-only removal events; the parent cascade removes those markers. Explicit
`InstanceTx` resume removal remains represented once by its `Resumed` event.
Additional matrix regressions exercise all deletion wrappers, stale Version
rejection, claimed compaction/fences, concurrent append/delete, removal-event
rollback, resume suppression, and retention/cascade cleanup.

Pending/claimed terminal intents now retain their source instance and artifacts
through artifact/native candidate selection, locked/direct purge rechecks, and
sequence deletion. Done or ambiguous retained evidence remains in frozen snapshot
storage. A dedicated matrix test proves pending and leased policies block GC,
then acknowledged policies allow purge. Existing capsule/ordinary retention
fixtures explicitly acknowledge terminal policies through a test-only helper so
those older guards are independently exercised; this does not claim callbacks ran.

The downgrade retains event history and refuses removal after permanent writer
activation or with a retained active marker. Central execution remains required
for all newly added deletion and GC tests. Python sqlite3 verified OutputSaved /
OutputRemoved routing events and that a parent cascade adds no removal event.
`git diff --check` remains clean.
