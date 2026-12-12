# I-H03 durable human-input implementation report

## Source and integration

Added typed `AwaitRecord` routing identity: tenant, instance, run, block,
activation, monotonically increasing wait generation, status, deadline, and
resolution/signal IDs. Answers stay in existing encrypted output/context data;
the await table stores no answer payload.

New PostgreSQL migration178 and SQLite additive schema94 create history,
active-generation uniqueness, and due-pending indexes. PostgreSQL/SQLite
transaction helpers validate run and generation under the parent InstanceTx
instance lock. Terminal/run-change triggers also cancel pending waits written
by legacy state/context writers. Parent handles all shared InstanceTx dispatch,
receipt and encrypted MergeContextData folding; encrypted and fault decorators
forward current-wait queries. Unsupported custom backends fail explicitly.

Claimed scheduler runs register a typed wait before checking responses or
parking. Flat activation uses the stable step baseline; tree activation uses
actual node ID plus node start time. The flat dispatcher removes externally
supplied internal activation metadata, and the tree dispatcher supplies its own.
Earlier activation records are cancelled when the next generation registers.
Direct legacy unclaimed check helpers remain compatible; production claimed
runs use the durable path.

Acceptance resolves the exact Pending generation, saves a deterministic
output, merges one context key and marks the response signal delivered in one
InstanceTx. Operation/output IDs and timestamps derive from the response
signal, allowing identical retry receipts without duplicate output/application.
Already-resolved recovery observes the typed record rather than an old
`human_input:<block>` output heuristic.

Timeout resolves TimedOut and records deterministic diagnostic/escalation
output in the same InstanceTx. Flat escalation reschedules atomically;
non-escalated timeout fails atomically. Tree escalation completes its actual
node with the existing CompleteNode change in that transaction. Recovery reads
that output/node state before checking the gate again. No external escalation
callback runs in the transaction.

HTTP signal, embedded response, approval action, and gRPC SendSignal entry
points stamp untagged legacy replies with the current await ID/generation
before encryption/enqueue. Explicit tags are preserved. The familiar custom
signal transport stays supported. Old queued untagged replies are accepted
only if created no earlier than the activation baseline; event-wait identity
checks remain active. Approval tokens older than the current activation are
rejected rather than rebound to a later gate.

## Tests and verification status

Added `orch8-storage/tests/durable_await.rs` using the four-leg backend matrix:
identical register replay; concurrent identical resolution; stale-generation
rollback with no partial output/context/signal change; one output and signal
consumption; context-key preservation; tenant hiding; conflicting second
resolution; late input deadline rejection; and terminal-writer cancellation.

Added `orch8-engine/src/durable_await_tests.rs` exercising the real claimed
human-input helper: acceptance/recovery once, stale earlier activation reply,
atomic escalation+reschedule, and atomic diagnostic+terminal failure.

`rustfmt --edition 2024` on new/changed focused files and `git diff --check`
passed. Parent requested centralized Cargo runs; no runtime RED/GREEN is
claimed for these new tests. Tests were added during coordinated source work;
parent owns execution and integration failures. Suggested checks:

```sh
cargo test -p orch8-engine --lib durable_await --no-default-features
ORCH8_REQUIRE_PG=1 cargo test -p orch8-storage --test durable_await --features postgres,test-util
```

Pending integration evidence: real PostgreSQL/all encrypted legs; concurrent
human reply versus timeout/cancel/restart; loop/node activation round trips;
HTTP/gRPC compatibility suites; API stale-token behavior; crash injection and
N-1 writer activation gates. Await deadline projection is coordinated with the
existing deadline registration and scheduler work; broad indexed scheduling
acceptance is not established by these record tests alone. No migration has
been activated in production.
