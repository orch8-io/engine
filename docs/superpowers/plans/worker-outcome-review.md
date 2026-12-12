# Fresh worker outcome correctness review

Reviewed 2026-12-04 against `docs/superpowers/specs/2026-12-04-engine-next-release-design.md`, sections 2–3. Scope: shared worker completion commands, HTTP/gRPC/callback adapters, report acceptance/resolution insertion, leased report application, breaker accounting, and encryption wrapper. Read-only source review; no Cargo commands or production-code edits. Protocol activation 180 was excluded. Existing Closed breaker counters resetting on restart is preserved by these findings.

## Important: uncommitted old success can clear a newer persisted Open after restart

References: `orch8-engine/src/circuit_breaker.rs:484–501,520–540`; `orch8-storage/src/sqlite/worker_reports.rs:112–116`; `orch8-storage/src/postgres/worker_reports.rs:110–114`.

`worker_report_event` avoids reapplying a report only when its durable accounting receipt is already true. Otherwise a Completed report immediately closes the live breaker and creates an unconditional persisted Delete. Ordering is protected only by the registry's process-local `next_persist_seq`/`persist_applied` state.

Concrete failure sequence:

1. Success report A is accepted; its logs/audit application commits. Its breaker accounting call fails **before** commit, leaving `breaker_applied=false` and a pending in-process Delete.
2. A later failure B trips and persists Open through the existing ordinary breaker path. Its sequence correctly supersedes A in the current process.
3. Restart and load the persisted Open. After A's lease expires, recover A. Its receipt is false and all process-local ordering state has reset, so A gets a fresh sequence, closes the live breaker and deletes B's newer persisted Open.

Effect: restart admits work to a destination that should remain Open. This changes persisted Open behavior, independently of the allowed reset of below-threshold Closed counters. The same ordering weakness applies across independent registries because their sequence numbers are unrelated.

Fix: retain a durable per-key transition ordering/fence that covers both ordinary breaker transitions and report accounting, and acknowledge stale accounting intents without projecting their superseded change. A process-local counter cannot establish that ordering after restart. Keep Closed counters ephemeral as required.

Regression: extend `old_success_accounting_replay_cannot_clear_a_later_persisted_open` in `orch8-engine/src/worker_completion/tests.rs:271` with a failure **before** `commit_worker_report_accounting` commits; persist a newer Open, restart/load, expire A's lease, recover, and assert both live and persisted Open remain. The current test injects `fail_after_commit`, so it only covers the already-true receipt branch and misses this sequence. Run all four backend legs.

## Important: native cleanup is not fenced by pending report intents

References: `orch8-storage/src/sqlite/instances.rs:1533–1545,1601–1623,1632–1648`; `orch8-storage/src/postgres/instances.rs:1711` and its `purge_terminal_instances` at line 1781; `migrations/179_worker_report_intents.sql:3–24`; `orch8-storage/src/postgres/worker_reports.rs:75–88`; `migrations/016_audit_log.sql:4`; `orch8-storage/src/sqlite/worker_reports.rs:87–90`.

The report journal deliberately survives hot-instance deletion, but GC eligibility and locked purge checks only fence unintegrated accepted outcomes/effect evidence. They do not exclude pending `worker_report_intents`. Independent accepted-outcome recovery can complete integration while report application remains pending after a fault. Once the instance is terminal, existing cleanup can select it.

For a completion with a recorded runtime kind and no continuity, cleanup removes the instance while its unacknowledged report survives. PostgreSQL recovery then always fails inserting the required audit row because `audit_log.instance_id` references the deleted instance. The immutable pending report cannot finish, and each recovery attempt encounters the same permanent failure. SQLite instead inserts orphan logs/audit after purge because those tables have no instance FK. For a pending report with continuity, the new report-to-continuity FK causes cleanup's attempted continuity deletion to fail and roll back the entire purge batch rather than excluding the retained instance.

Effect: report recovery and cleanup disagree about retention, causing permanent recovery errors/orphans or a blocked GC batch. This is a new journal-retention dependency, not a request to retain all historical log data forever.

Fix: add pending-report retention to candidate selection and transactionally locked purge checks on both backends, and audit sequence deletion/other native cleanup for the same dependency. Release native/continuity retention only when the report has completed the stage that requires those records (using final acknowledgement is simplest).

Regression: accept a runtime-bound success, inject report-application failure, independently integrate the retained outcome, make the instance terminal, and attempt GC. Assert it is safely skipped while pending; recover the report; then assert purge succeeds without orphan logs/audit. Include continuity and no-continuity cases on all four backend legs, plus sequence deletion coverage.

## Other reviewed behavior and verification limits

The shared success path looks up the tenant/claim-bound retained outcome before decoding/admitting resent output. Report insertion is inside native success/resolution transactions. Report application checks the durable lease token and commits logs/audit/provenance with `report_applied`; wrapper payload/message/audit sealing is present. HTTP/gRPC retain recorded-reporter authentication, and callbacks still pass their exact storage binding into initial acceptance. No additional concrete Critical/Important defect was established in those paths during this review.

These are source-proven failure sequences, not executed regressions. Central compilation, focused tests, lint, and all four storage backend legs remain required; missing PostgreSQL configuration is not passing evidence.

## Rereview and overtaking fix, 2026-12-05

The original restart-ordering finding is addressed in source by migration 181's separate allocated/applied generations, ordinary persistence using the same durable key order, transactionally fenced report accounting, and superseded-projection refresh. The original GC finding is addressed by pending-report guards in candidate discovery, locked purge eligibility, and sequence deletion on both backends. The scheduler calls `recover_reports` with its configured breaker registry and provenance signer before native outcome recovery; pending reports also remain visible to scheduler activity checks. This is source review, not fresh execution evidence for those changes.

Rereview found an additional Important accounting failure: A can be accepted but deferred before projection, while later task B accounts immediately. B's below-threshold failure advances `applied_generation` even with no persisted breaker change. A then appears superseded and is acknowledged without being counted. With threshold two, two accepted failures leave the same live registry Closed. The existing queued-failures test deferred all three reports and recovered them in order, so it missed task-specific B overtaking A.

At the root agent's request, implemented the correction in both `worker_reports` backends:

- Claims for accounting-required reports wait for any lower-generation unaccounted report in the same tenant/handler, including a predecessor with an active lease. Other keys and reports whose accounting receipt is already satisfied remain eligible.
- Accounting rechecks predecessor absence while holding the durable breaker-order row lock (SQLite's immediate transaction), covering claims already issued before ordering was introduced. A current-generation precheck avoids projecting a blocked old claim into live registry state. Superseded reports still acknowledge without replacing a later ordinary Open.
- `recover_reports` refills its bounded page after predecessor acknowledgements, preserving same-pass queue draining within the existing requested limit. A task-specific/callback completion can still acknowledge accepted work while its durable side effects await the predecessor; scheduler recovery finishes those intents later.
- Added a partial expression index on `(tenant_id, scope.handler, breaker_generation)` for unsatisfied accounting receipts in unpublished migration 181 and the SQLite schema, with matching guarded rollback cleanup.

Added backend-matrix regressions `later_task_failure_cannot_overtake_a_deferred_failure`, `later_task_failure_cannot_overtake_a_leased_failure`, and `preexisting_out_of_order_claim_cannot_project_or_commit_accounting`. The last test verifies both registry and direct storage accounting rejection, then successful once-only threshold crossing after predecessor recovery.

Verification performed here: direct SQLite execution of the actual claim SQL confirms deferred/leased predecessor blocking and later claim availability; `EXPLAIN QUERY PLAN` confirms use of the predecessor index; owned files pass rustfmt and `git diff --check`. No Cargo commands were launched. Root owns compilation, focused regressions, Clippy, migration immutability checks, and all four backend legs.

Limits: per-key side-effect delivery waits until a leased predecessor completes or its lease expires; it does not block durable worker acceptance. Closed below-threshold counters retain their existing process-local/reset-on-restart contract, including independent registry counters. Durable Open ordering is shared across registries. No remaining concrete Important issue was established in the rechecked paths after this correction; test execution is still required.
