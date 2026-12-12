# Task 5: shared worker completion commands (I-C01)

Status: implementation present; centralized compilation/tests pending. Durable report-side-effect intents remain open (see below).

## Changes

- Added public `orch8_engine::worker_completion::{complete, fail}` commands with typed report scope, outcome/error and service configuration. Adapters authenticate recorded reporters and enforce browser/device session bindings before invoking them.
- Shared commands own scoped hot-task/instance reads, retained accepted/resolution replay, lease/continuity prechecks and rejected-attempt evidence, browser-output admission, exact projected-context limits, atomic storage acceptance/resolution, integration, worker logs, provenance and circuit-breaker policy.
- Acceptance continues through `complete_worker_task` (atomic effect/receipt acceptance) and `worker_lease::fail_worker_task_with_error` (atomic native/effect/report resolution). No sequential replacement transaction was added.
- Retained successes acknowledge original output even after a changed or malformed gRPC resend; output decode errors are held until after receipt lookup. Legacy completed hot rows retain HTTP's same-lease recovery path, now also available to gRPC.
- Replays skip logs, provenance and breaker changes; concurrent completion losers cannot append them. Failure logs now occur only after successful fenced resolution, fixing the prior HTTP path's log write before testing the resolution result.
- HTTP complete/fail are thin adapters retaining authentication, bindings, trace extraction and error mapping. The gRPC counterparts retain reporter authentication, protobuf/JSON handling and status mapping.
- Added configurable gRPC browser output cap and optional shared breaker registry via `with_worker_completion_services(browser_output_max_bytes, circuit_breakers)`. Root coordinates production server wiring. Stored browser runtime identity enforces the cap independently of transport.

## Regression coverage

- Engine backend matrix tests: accepted-output replay with malformed resent JSON; duplicate log/provenance prevention; tenant hiding; browser/context admission leaving the task unaccepted; invalid failure codes and failure replay; one-winner completion race; wrong claim and late completion after cancellation.
- API transport parity matrix: HTTP and gRPC use the same eight scenarios (success/replay, wrong lease, foreign tenant, browser cap, projected context cap, invalid failure code, failure/replay, cancelled instance), with final task/native state and output/context comparisons on all four storage matrix legs.
- Existing delegation publication HTTP/gRPC recovery tests remain unchanged and should be run alongside worker suites.
- Tests were authored before command types/functions. Centralized Cargo lock contention prevented observing their expected compile failure before implementation; do not count that as observed TDD red evidence.

## Verification

Formatting and owned-file `git diff --check` pass. Root centralizes Cargo tests and Clippy to avoid repeated expensive builds. Required focused commands include:

```sh
cargo test -p orch8-engine --lib worker_completion::tests --offline --locked
cargo test -p orch8-api --test worker_completion_parity --offline --locked
cargo test -p orch8-api --test workers --offline --locked
cargo test -p orch8-api --test delegation_publication --offline --locked
cargo test -p orch8-grpc --test e2e --offline --locked
```

Skipped PostgreSQL matrix legs do not constitute release evidence.

## Remaining release gap

Existing storage acceptance/resolution APIs commit no durable log/provenance/breaker intents. The new command emits these best-effort effects only for the acceptance winner, and replays do not multiply them. A crash between acceptance and these writes can still lose them; a failure integration error after committed resolution can likewise defer/lose its report-side effects. Satisfying the design's crash-recoverable once-per-accepted-attempt intent clause needs an acceptance/resolution transaction extension keyed by task/claim/effect identity, plus an acknowledged durable consumer. This requires backend/decorator changes beyond the command/adapters ownership and is explicitly **not complete** in this extraction.

## Durable report-intent follow-up (supersedes the earlier open gap)

Implemented immutable `worker_report_intents` in PostgreSQL migration 179 and SQLite schema 96. Existing success acceptance and failure resolution transactions now insert optional report metadata together with their accepted/resolution receipts. New report-aware storage APIs default to Unsupported for custom backends, so an older implementation cannot acknowledge a report while dropping its intent. Previous completion/resolution APIs keep their compatibility paths.

Sensitive report log/execution payloads are encrypted by `EncryptingStorage`; processing returns through the wrapper for log/audit encryption. Each intent has immutable routing identity, an expiring lease/token, an atomic report-applied receipt, a breaker-accounting receipt, and final acknowledgement. A pending provenance intent retains its continuity execution by FK until acknowledgement, then releases that retention reference.

Log rows, deterministic audit/provenance identities, provenance predecessor validation, and the report-applied marker commit in one backend transaction. An interrupted application rolls back every report write. Claimed/replayed reports skip an already-applied receipt. Leases fence stale consumers. `recover_reports` drains bounded pages both after commands/replays and from the scheduler hook wired by root. Callback completion now uses the same shared command path while preserving exact callback-token storage validation.

Breaker accounting follows the engineering ruling from root: preserve the existing contract where Open transitions persist and Closed below-threshold counters reset on restart. The registry now has an async worker-report event method with a bounded pending projection cache, per-process event dedupe, and its existing per-key persistence ordering. The Open upsert/success delete and uniquely keyed worker accounting receipt commit atomically before final report acknowledgement. Ambiguous commit retries inspect that durable receipt before touching live counters. Pending projections retain their ordered operation for retry; failed ordinary persistence no longer advances the applied-sequence boundary. A replay of an old success cannot clear a newer persisted Open. No production `flush()` is used; tracker shutdown semantics are unchanged.

When no breaker registry was configured at acceptance, the intent records no accounting action and initializes its breaker receipt as satisfied. A report accepted with accounting enabled stays pending on a recovery node that lacks that service. Private signing keys are never stored in intents; root exposes the configured signer to scheduler recovery through HandlerRegistry.

Additional backend matrix tests cover: intent-insert rollback for both successful and failed reports; log/audit application rollback and restart; lost application commit acknowledgement; lost breaker commit acknowledgement; old-success replay after a newer Open; encrypted report payloads; and replacement-lease rejection. These join the earlier command and transport parity matrices. Source is now stable for root's centralized compile, Clippy and four-backend checks; no Cargo runs were launched by this agent during the follow-up.

Remaining validation: all newly added tests and Clippy need the central run; PostgreSQL skips are not success. Below-threshold breaker counters deliberately retain their preexisting reset-on-restart behavior. Existing historical receipts without report intents cannot reconstruct worker logs that were never durably submitted.

## Independent review fixes (2026-12-05)

Addressed both Important findings from `worker-outcome-review.md`.

- Added PostgreSQL migration 181 and SQLite schema 97 for durable breaker key ordering. Each key has **allocated_generation** and **applied_generation**. Accepting reports reserves positions but does not supersede queued contributions. Ordinary breaker upsert/delete allocates and applies its position atomically with the persisted state. Report accounting compares its immutable reserved generation against the last committed generation and acknowledges superseded work without its change. The registry checks this fence before projecting and refreshes an unchanged pending projection if a concurrent durable writer wins. Closed counters remain ephemeral.
- Existing Open rows receive a conservative upgrade fence over pre-upgrade pending reports; historical transition ordering is not fabricated. The guarded down migration rejects active writer protocols and pending reports.
- Pending reports now retain native instances and their referenced/current continuity owner in both artifact/native GC candidate scans and locked purge eligibility. PostgreSQL sequence deletion reuses the namespace/owner/native GC fences before deleting dependent instances. SQLite sequence deletion checks the same report dependency under a writer fence, including its borrowed-transaction entry point.
- SQLite purge, both sequence delete/replace wrappers, ordinary breaker writes and the ordering upgrade explicitly finish/roll back transactions on errors rather than relying on deferred rollback when a transaction is dropped.
- Updated the worker test fixtures to submit real effect plans through the current admission contract; a separate no-continuity legacy fixture exercises that supported compatibility case.

Added four-backend regressions: pre-commit old success / newer ordinary Open / fresh-registry restart; three accepted failures queued before any accounting still trip their threshold; pending report application plus independent accepted-result integration prevents candidate selection, mixed-batch purge and sequence deletion, then recovers and purges cleanly without orphan logs/audit (both continuity and no-continuity cases). The previous post-commit acknowledgement-loss regression remains.

Verification in this agent: rustfmt and owned-file diff checks pass; `scripts/check-migration-immutability.sh` passes against v0.7.1; Python SQLite execution of the schema-97 backfill passes with and without an existing Open row. Cargo/regression execution remains centralized in root; no Cargo runs were launched here.
