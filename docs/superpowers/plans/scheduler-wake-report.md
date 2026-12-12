# I-H09 scheduler wake implementation report

## Implemented source

- `orch8-engine::scheduler_wake` maintains one coalescing `Notify` per live
  backend allocation, using existing weak `BackendIdentity`. No backend or
  connection is retained by the registry; unused entries are pruned. Independent
  databases/wrappers do not share local wake handles.
- Public post-commit hooks: `notify(&Arc<dyn StorageBackend>)` and
  `notify_borrowed(&dyn StorageBackend)`. Borrowed hooks match existing live
  identities only and do not allocate registries for inactive schedulers.
- Scheduler selects wake hints alongside a 1..100ms polling fallback, scans
  immediately on startup, continues full claim batches when capacity exists,
  yields after eight consecutive full batches, and retains maintenance and
  cancellation between batches. Empty batches do not self-notify. Instance
  processing releases its semaphore before prompting the next pass.
- Optional `InstanceStore::subscribe_scheduler_wakes` defaults to `None`.
  PostgreSQL returns a dedicated `PgListener` subscription; encryption and fault
  injection decorators forward this capability.
- Listener supervisor rescans after every successful initial/re-subscription,
  reconnects with exponential delay capped at five seconds, resets failure
  streaks after a healthy 30-second connection, and cancels subscription,
  receive, and backoff promptly on shutdown. PostgreSQL `try_recv` surfaces
  disconnections instead of silently reconnecting past a lost hint.
- New migration 175 and matching down migration add statement triggers on
  `task_instances` INSERT/UPDATE and `signal_inbox` INSERT. Empty notifications
  are delivered only after commit, including writes from older/other writers.
  Channel hash scopes notifications to the current database/schema, allowing
  cooperating nodes on one backend while isolating other schemas.

## Tests and evidence

Added engine `scheduler_wake` unit tests for backend/clone isolation, coalescing,
weak ownership, bounded/nonzero polling, reconnect/rescan, exponential backoff,
and prompt cancellation. Added storage integration test
`tests/scheduler_wake.rs` using fresh real PostgreSQL schemas to verify no
pre-commit notification, rollback silence, post-commit delivery, signal hints,
and schema isolation. PostgreSQL tests follow the existing required-PG harness
(no silent skipping in CI or with `ORCH8_REQUIRE_PG=1`).

`rustfmt --edition 2024 --check` on the new wake modules/tests and
`git diff --check` passed. Focused Cargo execution was queued but terminated at
parent request so the central compile could run after source stabilized. These
new tests have not been claimed green; parent owns final execution. No runtime
RED result is claimed for wake tests because compilation was blocked by the
shared build lock and source work continued per parent direction.

Suggested central checks:

```sh
cargo test -p orch8-engine --lib scheduler_wake --no-default-features
ORCH8_REQUIRE_PG=1 cargo test -p orch8-storage --test scheduler_wake --features postgres,test-util
```

## Completed local wiring and nearest deadline timer

Post-commit hints now cover facade single/batch creation and signals; HTTP
single/batch creation, state changes, retries, fork, resume-from-block, bulk
rescheduling and signal enqueue; approval/embed callback settlement; job and
federation admission/cancellation; diagnostic and DLQ retries; equivalent gRPC
create/batch/state/retry/signal/bulk paths; engine trigger/cron admission,
correlation wake settlement, federation resume, worker acceptance and report
settlement, builtin signals and composite cancellation. Existing guarded
lifecycle, terminal reactor and scheduler rescheduling hints remain in place.
Hooks use the same outer backend allocation as the scheduler (including
encryption wrappers). Rejected operations do not emit success hints. A hint
never grants ownership; claim, tenant and capacity fences remain authoritative.

`InstanceStore::next_scheduler_deadline(now)` is an optional indexed hint with
PostgreSQL/SQLite implementations and encryption/fault decorator forwarding.
The continuous loop shortens its next poll to the nearest future waiting
projection, bounded by the existing fallback and a 1ms floor. Overdue rows stay
with the existing bounded sweep instead of forcing a zero-delay loop. Every
pass re-reads the projection; a local enqueue wakes an already sleeping loop.
Custom backends may return `None` and retain bounded polling correctness.
Arbitrary direct SQLite SQL writers do not emit local engine hints and retain
polling fallback; PostgreSQL statement notifications cover external writers.

New focused regressions, awaiting the parent's central execution:

- `orch8-storage --test scheduler_deadline`: four backend legs check future
  minimum, passage of time, projection clearing and overdue-row exclusion.
- `orch8-api --test scheduler_wake`: actual admitted HTTP creation/signal writes
  retain wake permits, unrelated backends remain isolated, rejected creation
  does not emit a success hint (four backend legs).
- `orch8 --lib committed_facade_create_batch_and_signal_emit_local_scheduler_wakes`:
  deterministic committed create/batch/signal permits and rejected-create silence.
- `orch8-engine --lib scheduler_wake`: includes deterministic shortened timer,
  fallback and nonzero floor regression alongside existing notifier tests.
- `orch8-storage --test capability_layout`: rerun after the new method. The
  signature inventory covers five moved optional traits, not `InstanceStore`,
  so this addition does not change its checked fingerprint.

No Cargo processes were launched for this final source batch, per parent
coordination. `git diff --check` passed after these edits. The parent owns final
formatting, lint, backend matrix and runtime results. No deployment or migration
activation has been performed by this agent.

## Central backend execution

The final wake/deadline integration run passed: HTTP create/signal local wakes
4/4 backend legs, capability layout 6/6, PostgreSQL transactional notification
1/1, and nearest future deadline hints 4/4 backend legs. PostgreSQL was required
and present. Logs: `/tmp/orch8-wake-batch-01.log` and
`/tmp/orch8-wake-batch-02.log`. Facade/engine unit checks remain part of the
closing central library run. The continuous loop adds one indexed hint query
per completed loop pass; it does not add a read to each evaluated step.
