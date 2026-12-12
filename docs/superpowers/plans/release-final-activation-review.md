# Final read-only activation/event-bridge review

Reviewed 2026-12-05. Scope: migration 180, migration 182 and SQLite compatibility bridge as present, connection/startup wiring, explicit InstanceTx marker, encryption of event data. No implementation edits or Cargo runs.

## Important: semantic output deletions remain invisible to events and Version expectations

References:

- `migrations/182_instance_event_bridge.sql:73`: output bridge is AFTER INSERT only.
- `orch8-storage/src/sqlite/instance_event_bridge.sql:37`: same INSERT-only coverage.
- `orch8-engine/src/evaluator.rs:2028`: production subtree reset deletes Loop/ForEach/Router and composite retry decision outputs.
- `orch8-engine/src/control.rs:387`: the execution wrapper routes these deletes through claimed storage operations.
- `orch8-storage/src/sqlite/claimed_writes.rs:249`, `orch8-storage/src/postgres/claimed_writes.rs:228`: claimed deletion locks/verifies the parent, deletes outputs and commits, without modifying its mutation version or appending an event.
- `orch8-storage/src/sqlite/outputs.rs:397`, `orch8-storage/src/postgres/outputs.rs:707`: compatibility output deletes themselves perform only DELETE.

A current writer can capture mutation Version N, then commit removal of a router/composite decision output under the same execution claim. The parent version remains N and the event sequence does not advance. A subsequent legitimate `InstanceTx` using Version N can therefore pass after the aggregate output view changed; the resumable event stream also has no event identifying that committed change. This concerns semantic decision outputs, independently of historical retention compaction or deletion of crash sentinels.

Explicit Resume cleanup is covered by its enclosing InstanceTx version/event and active marker, and is not this finding. The bridge author confirmed the compatibility DELETE omission was deliberate to avoid introducing child-to-parent lock inversion in an AFTER DELETE trigger. That is a valid reason to avoid an unsafe trigger, but leaves the complete mutation/event contract open. A safe fix needs parent-first deletion adapters that commit the output removal, parent mutation-version change and metadata event together (or an equivalent reviewed transactional primitive), with active-marker suppression for explicit InstanceTx and distinct treatment of full aggregate GC.

Required regression: save a composite decision output; capture the native version and last event sequence; commit a claimed decision-output deletion; assert the deletion advances the aggregate version and emits metadata; assert the previous Version expectation conflicts. Exercise both backends and encrypted decorators, plus a deletion-fault rollback case. Do not satisfy this with an AFTER DELETE parent-lock upgrade that can deadlock an InstanceTx writer.

## No additional Important activation defect established

- PostgreSQL migration connection computes fresh-schema status on the same detached physical connection used by `run_direct`; existing schemas remain inactive even when their task/node tables happen to be empty. Fresh schemas additionally require empty task/node populations before initial activation.
- PostgreSQL activation locks guarded tables before the activation row, checks explicitly stopped nodes and unmarked database sessions, and makes activation permanent. Trigger row locking makes a pre-activation repeatable-read writer serialize or fail rather than bypass the floor through an old snapshot.
- Current PostgreSQL pool connections install their protocol setting and application identity in `after_connect`. Trigger enforcement checks the protocol setting, rather than relying solely on the maintenance application-name check.
- SQLite installs connection-local writer collation proof on each physical connection, including the owned constructor's replacement `after_connect` callback. A populated unowned legacy schema is rejected before schema writes; owned upgrade requires stopped nodes and installs the irreversible guard. These are compatibility fences against old writers, not an authorization boundary against a database administrator deliberately changing schema/session proof.
- Explicit InstanceTx inserts and deletes its per-instance active marker inside the same SQL transaction. Its error path explicitly rolls back. Parent locking/SQLite writer serialization prevents a concurrent compatibility writer from borrowing another transaction's marker.
- Compatibility bridge events contain routing/change metadata, not raw context or output bodies. The encrypting event reader distinguishes these plaintext metadata envelopes from authenticated explicit-transaction payload ciphertext. Explicit payload encryption retains logical operation fingerprints and AAD tied to tenant/instance/operation.

## Verification limits

Source review only for PostgreSQL activation/bridge concurrency. A small Python SQLite smoke exercise loaded the actual bridge SQL and mutation-version trigger, ran 100 state/context updates plus an output insert, and confirmed 201 contiguous metadata events, matching operation IDs in the row and JSON envelope, and matching native/head versions (101). This is not a substitute for central Cargo tests, PostgreSQL physical-connection/mixed-version tests, or the four-backend matrix.

## Follow-up review of subsequent fixes

Read-only verification of the later ordered-report claim/accounting changes and OutputRemoved/terminal-retention changes found **no additional concrete Important bug** in the inspected scope. No implementation edits or Cargo runs.

The output-deletion finding above is addressed in the current source: routing-only OutputRemoved triggers advance version/sequence, public and borrowed deletion adapters lock the parent before child rows, by-id deletion discovers ownership without locking the child and rechecks the owner in DELETE, explicit Resume suppresses bridge events under its active marker, sequence cleanup inserts aggregate suppression markers, and native cascade cleanup skips an absent parent. Pending terminal policies now fence artifact/native candidate scans, locked purge eligibility and sequence deletion.

For worker accounting, claim selection permits one unaccounted generation per tenant/handler; an unexpired leased predecessor blocks a younger generation while unrelated keys remain eligible. The database accounting guard checks predecessors while holding the durable key-order row, including for claims issued before the new claim restriction. The registry precheck prevents premature projection for such a blocked claim. Recovery refills its page after acknowledging predecessors, bounded by the original call limit, allowing a same-key queue to drain in one bounded invocation without relying on younger generations being claimed together.

A Python SQLite smoke exercise executed the actual new claim query and verified: one unaccounted head per key, no overtaking of a leased predecessor, immediate next-generation eligibility after predecessor accounting/acknowledgement, and continued eligibility of another handler. PostgreSQL concurrency, all-backend execution and central workspace checks remain necessary evidence; this source review does not replace them.
