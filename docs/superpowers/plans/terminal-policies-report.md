# Terminal policy implementation evidence

Migration 177 and SQLite schema 95 capture terminal transitions from native,
legacy and bulk SQL writers in the same transaction. Identity is the physical
terminal mutation generation (`OLD.mutation_version + 1`), deliberately distinct
from the event-log sequence because legacy writers do not append events. No old
history is synthesized.

The retained snapshot freezes stored instance context, sequence definition,
execution tree, outputs and KV. Encrypted fields remain encrypted at rest; native
PostgreSQL JSON-text context/output encodings are decoded before the encryption
wrapper decrypts them. Pending policies do not block resume.

Leased policies cover parent wake, interrupted saga compensation, failure/cancel
cleanup, and terminal webhooks. Compensation precedes cleanup. Per-step durable
receipts distinguish unstarted, completed and ambiguous dispatch. An expired
started callback is never replayed; untouched later steps may continue. Callback
execution is bounded to 30 seconds with a renewed 45-second active lease. Database
fences reject replacement state/run identity changes and deletion during active
callbacks. Output retention and receipt completion share a source-row transaction;
late expired callbacks cannot write outputs into a replacement run.

Native and legacy atomic webhook writers mark the matching terminal webhook
policy done in the same transaction. Other terminal writers enqueue deterministic
webhook delivery identities and acknowledge their intent atomically. Existing
webhook retry/ambiguity behavior remains authoritative for external delivery.

The reactor runs on the scheduler's existing bounded hook pool. Dropped/aborted
pool jobs retain their lease for restart recovery. Corrupt frozen records are
quarantined as ambiguous rather than starving every later policy.

Verification added, not yet executed centrally:

- `cargo test --offline --locked -p orch8-storage --test terminal_intents`
- `cargo test --offline --locked -p orch8-engine --lib terminal_policy_matrix`
- `cargo test --offline --locked -p orch8-engine --lib cancel_hooks_run_off_the_signal_sweep`

Both new matrices request SQLite, PostgreSQL, encrypted SQLite and encrypted
PostgreSQL. A skipped PostgreSQL leg does not establish release acceptance.
Python sqlite3 executed the bundled schema and terminal capture/fence SQL, and
confirmed each terminal transition creates all four policy kinds.

Outstanding integration evidence: full callback and parent-wake race/restart
matrix, terminal policy tests against direct API/bulk/HTTP/gRPC paths, and final
central compilation/lint/test results. Legacy parent-wake hints remain as the existing park/recheck safety path, now
using the same `Run` transaction expectation and checking current activation for
modern runs; null-run legacy rows retain legacy compatibility. New matrix tests
exercise same-run and cross-backend fencing, pending central execution. Scoped cancellation handlers still execute through their
existing evaluator/effect path. User callbacks may themselves detach work; that
existing external-effect ambiguity is not an exactly-once guarantee. Frozen
snapshot retention/compaction is not yet bounded by a cleanup policy and must
preserve unacknowledged/ambiguous dispatch evidence.


The PostgreSQL downgrade refuses any retained terminal snapshot, intent or
callback receipt. Dropping this evidence requires a separately reviewed archive /
retention operation; the migration does not silently discard acknowledged or
ambiguous execution history. Published migration files were not edited.

Source is ready for central validation. Exact completed local checks: original
push suite 6 passed; bundled SQLite schema and terminal capture/fence SQL executed
with Python sqlite3; `git diff --check` passed. All newly added Rust suites remain
pending central execution; no claim of feature/release completion is made here.

## Single-shot idle review correction

The three bounded terminal delivery passes now run after the final SLA sweep.
`TickOnceResult.has_pending_work` includes unfinished terminal policies and
unacknowledged worker reports, including claimed work recoverable after lease
expiry. `next_wake_at` gives the retry/lease boundary when no Scheduled instance
requires the usual cadence. Completed and operator-blocked ambiguous policies
are excluded. Cleanup blocked by compensation inherits that compensation's
activity boundary, avoiding an immediate retry loop against a future lease.

Mobile public UniFFI records are unchanged. A private activity-aware tick path
lets background execution continue due durable work even when workflow-step
counters stay zero; it yields future leases to the host's next opportunity.
Foreground delivery sleeps until the recovery boundary only when no active
workflow needs polling, and work notifications still interrupt that sleep.
Activity is rechecked after host maintenance, which can itself create terminal
intents.

Added regressions in `scheduler/terminal_activity_tests.rs` request all four
backends: batch size one with four saga/cleanup/webhook policies, restart with a
future claimed policy, expiry recovery and ambiguity exclusion, a concurrent
terminal commit while the final SLA alert sentinel is paused, and a leased worker
report that remains visible until acknowledged. The actual sequence SLA policy
is alert-only; the regression preserves that contract rather than inventing an
SLA-triggered terminal transition. The mobile zero-step regression distinguishes
due work from future retry boundaries.

Pending central validation:

- `cargo test --offline --locked -p orch8-engine --lib terminal_activity_tests`
- `cargo test --offline --locked -p orch8-mobile --lib background_zero_step_terminal_work`

`git diff --check` passed after the correction. No agent-local Cargo commands were
started; central validation owns Rust execution evidence.


Pending/claimed policies also fence artifact/native retention and sequence
removal, including final locked purge rechecks. Frozen snapshots survive hot
cleanup, but execution still requires the source run for its dispatch fence, so
retention must wait until policy acknowledgement/operator resolution. Added
`pending_terminal_policies_retain_native_rows_and_artifacts_until_acknowledged`
requests all four backend kinds. The fixture acknowledgement helper is used only
to isolate unrelated retention contracts in older tests, not as delivery evidence.

## Frozen externalized terminal values (follow-up)

Migration 183 and SQLite schema 99 atomically copy the instance's externalized
rows into each newly captured terminal snapshot. The evidence preserves the
stored JSON/encrypted envelope or compressed bytes and codec. It includes expired
rows still present at the transition, and cannot be changed by later live-row
rewrites, deletes or expiry cleanup. Historical snapshots are not backfilled from
mutable live data. The guarded PostgreSQL downgrade refuses retained evidence.

After native claim transactions commit, the encryption decorator opens required
AEAD/BYOK evidence using the original instance/ref identity. Vault objects use
immutable UUID object identities; access to those original objects and keys remains
required. Parent-wake and webhook claims do not open externalized payloads.
Compensation and cleanup hydrate context envelopes and output references exclusively
from frozen evidence. The logical output view retains the last eligible output per
block and preserves reserved error markers; retry/sentinel and interceptor/SLA
bookkeeping do not become payload references. Capture retains all historical
outputs and instance payload rows for now, so snapshot storage overhead can grow
with retained externalized history. No live-store fallback is used. Missing legacy
reference evidence or unavailable reference-only vault content prevents callback
dispatch and retains the affected policy as ambiguous for operator review.

Regression source: terminal_intents::terminal_payload_evidence_survives_live_rewrite_and_deletion
runs across four backend legs, including large/NUL codec data, nested/versioned and
legacy context markers, JSON null, output_ref, missing legacy proof, and encrypted
at-rest canaries. The existing four-backend engine terminal policy matrix now
asserts compensation and cleanup callbacks receive original externalized context
and templated output after live rewrite/deletion. These Rust regressions await the
central Cargo runner. A Python SQLite execution check passed raw JSON, compressed
hex bytes, JSON null, and capture followed by deletion. Migration immutability and
git diff whitespace checks passed. No local Cargo invocation was made.
