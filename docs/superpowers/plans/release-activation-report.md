# Persisted writer protocol and maintenance activation

Migration180 adds permanent `engine_release_activation` protocol1 state.
Current pools declare protocol1 per physical PostgreSQL session; all regular,
owned, and memory SQLite pool paths install a private connection-local
collation. Shared PRAGMA values are never used as writer identity.

Fresh schemas autoactivate. Freshness is captured before the instance schema
exists, rather than inferred merely from an old empty table. Populated or empty
legacy schemas require the maintenance upgrade path. PostgreSQL server startup
applies migrations and calls `activate_release` before constructing the engine;
SQLite owned constructors reconcile/activate under the existing stable
`.orch8-owner` lock. New direct engines refuse startup/tick while inactive.
InstanceTx, terminal claiming, and indexed due selection also check persisted
activation. Encryption and fault decorators forward both activation methods.

PostgreSQL upgrade activation acquires bounded database write locks, rejects
**every** non-stopped cluster row (stale heartbeats are not drain evidence), and
rejects unmarked client sessions anywhere in that database. Administrative
sessions must close or explicitly identify themselves as maintenance-only
(`application_name=orch8-writer-v1`). This conservative check can reject an
otherwise idle database used by another application; use a maintenance window
or a dedicated database. It does not silently ignore unknown sessions.

Once active, row triggers reject sessions missing `orch8.writer_protocol=1`
on instance, output, tree, signal, worker, effect-receipt, and cluster mutations.
The trigger locks the activation row: a repeatable-read transaction with a
preactivation snapshot gets a serialization failure rather than observing an
old inactive flag and bypassing the floor. An absent/invisible activation row
also fails closed. Activation itself cannot be deleted or downgraded through
the supported protocol; rollback migration refuses an active database.

SQLite refuses an unowned legacy instance schema before changing its schema.
Use `file_server_owned`/`file_mobile_owned` after stopping the old executor;
legacy shared-memory databases cannot prove exclusive upgrade ownership and
must be exported/recreated. Its new trigger uses a connection-local collation
that N-1 physical connections do not possess, so already-open old connections
and newly opened old connections fail writes after the cutover. Raw read-only
administrative inspection remains possible. The collation is installed on
replacement pooled connections too, including memory's overridden callback.
SQLite trigger installation is part of the exclusive upgrade, not a promise
of a live mixed-version preparation period.

Preactivation terminal intents are retained as `ambiguous` at cutover because
N-1 may already have run their callbacks. They require operator reconciliation;
they are not relabelled as a complete historical stream and replayed. Polling
and indexed deadline reconciliation remain correctness fallbacks as before.

## Verification status and limits

A direct SQLite experiment passed: a connection without the protocol collation
received `no such collation sequence`; the same connection accepted a write
after the current collation was deliberately installed. This verifies the SQL
mechanism, not the full Rust pool integration.

New `orch8-storage/tests/release_activation.rs` tests an N-1 SQLite connection
opened before schema initialization, current writer success, permanent floor,
unowned legacy refusal before DDL, and an owned upgrade. A dedicated real
PostgreSQL test covers old cluster rows regardless of heartbeat age, unmarked
sessions, activation, and an old repeatable-read writer after activation.
New tests have not been executed here: parent requested centralized Cargo.
Formatting and `git diff --check` passed. `scripts/check-migration-immutability.sh` passed against v0.7.1: no released migration files modified/deleted. Parent owns matrix/lint/runtime runs.

This is a compatibility floor, not an authentication barrier against a database
owner deliberately disabling triggers or impersonating a protocol. Maintenance
operators must actually stop/drain unmanaged applications and external callbacks;
no database can revoke an already-started external side effect. The existing
stable SQLite owner protocol protects cooperating executors, and the added
writer floor protects subsequent engine mutations by N-1 connections. No claim
is made that arbitrary unregistered callbacks can be discovered by heartbeat.

Protocol checks add storage reads to transaction/reactor/deadline paths;
report that feature overhead separately from preload/query-count improvements.
No migration was applied to production.

## Approval validation race follow-up

The independent terminal/await review identified a second current-wait read
between token validation and signal tagging. `record_decision` now retains the
single validated record and stamps precisely its ID/generation. A request with
no registered wait preserves token issuance time rather than reading and
binding a future wait. The API regression pauses actual signal enqueue after
validation, resolves A/registers B, resumes the request, and asserts one wait
lookup, an A-tagged signal, B still Pending, and no output/context acceptance.
The stale-generation consumer contract remains covered by engine await tests.
This API regression is also pending central Cargo execution.
