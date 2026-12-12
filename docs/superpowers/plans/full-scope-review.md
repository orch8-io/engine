# Full-scope release review and corrections

The independent, read-only whole-branch review on 2026-12-05 covered tracked and untracked release sources against the TODO, approved design and the user's full-scope instruction. All eight findings below now have implementation corrections. Targeted results, workspace lint15 and the clean full-workspace run passed. All five final portability gates, contracts and strict Rustdoc also passed. Final documentation-only lint15 and Markdown link checks passed; the private PostgreSQL test server was stopped. No additional independent review pass or release approval is claimed.

| Finding | Implemented correction | Recorded targeted evidence |
| --- | --- | --- |
| Critical: InstanceTx can mutate archived or nonlocal history | Serialize namespace/continuity ownership before the native row, then reject new commands against read-only history, nonlocal/transferring/compensating ownership, quarantined imports and native retirement/proxy/cut/mobile fences. Immutable receipts are checked before authority rejection and rechecked after lock waits, preserving committed replay. Native ownership helpers are shared with claimed counters. | Corrected authority RED demonstrated 12 accepted forbidden mutations. Green2 passed all 12 authority cases and 36 existing InstanceTx cases across native/encrypted SQLite/PostgreSQL. |
| Important: recovery can bypass the execution ceiling | Check the persisted step counter before skipping committed blocks or finalizing a recovered flat run. Ordinary flat/tree increments also retain tenant and original claim, patch only the runtime counter and preserve application ciphertext. | Green1 passed `recovered_over_budget_run_fails_before_skipping_committed_output`; Green2 passed six claimed-counter cases, including replacement-claim races and all four backend legs. |
| Important: breaker cooldown leaks sentinels | Perform tracked-breaker admission before fused preparation and any durable sentinel write. Open breakers return to the ordinary cooldown path; successful accounting uses the normal breaker-tracking filter. | Green1 passed `open_transform_breaker_does_not_create_sentinels` together with the handler/feature guard suite. |
| Important: LISTEN can consume the only application connection | Use an independent bounded PostgreSQL listener connection instead of indefinitely reserving the application pool's connection. | Green2 passed `production_loop_with_one_runtime_connection_advances_work_after_listen_is_established`, exercising native and encrypted production scheduling with an application pool of one. |
| Important: superseded terminal webhooks | Lock and revalidate the live terminal generation, exact lease and native authority in the same transaction as outbox insertion and acknowledgement. Stale generations and historical/nonlocal authority cannot authorize callbacks. | The 44-case terminal suite passed in Green2; the expanded 53-case terminal suite subsequently passed in the storage repair batch. Five terminal-recovery cases and 236 mobile-scope cases also passed in their repair batches. |
| Important: unbounded terminal snapshot values | Store frozen outputs, tree/KV and externalized payload evidence in generation-scoped rows, keeping the terminal header bounded. Load evidence according to callback policy and resolve only referenced payloads. Add upgrade handling for persisted SQLite capture definitions. | Green2 passed the then-current 44 terminal cases, including multirow evidence and selected-reference loading. A parent-run Python check passed with 1 MiB of total payload evidence and 512 KiB of total output evidence under a 128 KiB SQLite value limit. The expanded 53-case terminal target, including the persisted-schema upgrade fixture, subsequently passed in the storage repair batch. |
| Important: event-stream polling load | Share commit hints, subscribe before the initial replay read, close subscribe/read races and drain backlog immediately. Retain a five-second polling fallback for missed hints or unsupported notifications. | Green2 passed three SSE/instance-event-hint cases covering committed wake hints, backlog draining and subscription ordering. |
| Important: concurrent activators repeat quarantine | Acquire maintenance table locks first, then recheck activation and writer protocol under `FOR UPDATE`. Return if the matching activation is already complete; only the inactive-to-active actor quarantines old terminal work. | Runtime RED reproduced a new post-cutover intent becoming ambiguous. Green1 passed all four activation cases, including `concurrent_activation_does_not_quarantine_intents_created_after_cutover`. |

## Executed review batches

`/tmp/orch8-review-green2.log` passed **102 cases**:

- SSE/instance-event hints: 3.
- Production scheduler with a one-connection application pool: 1.
- Claim-bound counters: 6.
- Existing InstanceTx suite: 36.
- Archive/nonlocal InstanceTx authority regressions: 12.
- Terminal intents at that source revision: 44.

`/tmp/orch8-review-green1.log` passed **11 cases**: six breaker/feature/handler guards, the actual PostgreSQL wire regression and four release-activation cases. The wire test retains the measured native/encrypted four-exchange slope for each added eligible warm simple step, including complete-tick and pool overhead. Cold connections, failures and feature-rich paths remain outside that slope.

The initial authority test fixture omitted the version/update-time expectation required for context replacement: archived assertions passed for that unrelated validation error, and owner tests stopped during setup. That run is not evidence for the authority correction. After the fixture was corrected, `/tmp/orch8-authority-red2.log` showed all 12 intended assertion failures; Green2 then passed those same regressions.

## Subsequent terminal reconciliation

The post-review implementation adds `reconcile_terminal_claim` for claims that no longer authorize native callbacks. Reconciliation updates only the exact still-live claimed lease and does not invoke callbacks or mutate the source instance, outputs or another lease.

Obsolete terminal generations, read-only history and ownership that moved to another physical instance become `ambiguous` for archival reconciliation. Temporary authority loss while the same physical instance still owns the generation returns the intent to `pending` with a 30-second retry from the engine. It does not discard callbacks that can become valid again.

Three inline engine regressions were added in `orch8-engine/src/lifecycle/terminal.rs`:

- `obsolete_terminal_generations_are_reconciled_and_release_retention`.
- `nonlocal_terminal_intents_drain_without_callbacks`.
- `temporary_terminal_owner_loss_retries_without_losing_callbacks`.

These exercise obsolete-generation draining, no callbacks under nonlocal authority, temporary-owner recovery and GC/retention consequences. The later five-case terminal-recovery repair batch and expanded 53-case storage terminal suite passed. SQLite reconciliation now also uses the canonical mobile ownership-admission proof: permanent archive/withdrawal or missing/retired owner-proof denials become ambiguous, while temporary same-physical transitions remain retryable. The mobile-scope repair batch passed 236 cases.

## Broad-run repairs and final parking/wire checkpoint

The first broad run reported 15 failures. All have targeted corrections and passing repair evidence, including the upgrade fixture. Generic InstanceTx remains strict; the compatibility corrections add narrowly scoped deactivation rather than reopening nonlocal mutation:

- SQLite CLI source finalization now atomically validates exported tenant/state/run/claim/timestamp, migration marker, closed signal cut and fenced ownership before target-owner/location commit plus source pause/metadata/event/receipt. Context ciphertext is preserved; exact-scope receipt replay excludes a recomputed request timestamp.
- `ContinuityStore::park_instance_for_ownership` adds one method to the original 212 optional-domain signatures (213 total; continuity 121). Native storage derives only stop/deferral states under original tenant/claim/run and observed ownership, with physical/history/quarantine fences intact.
- A further four-backend RED in `/tmp/orch8-parking-current-owner-red.log` showed that unchanged historical owner A could park an instance newly owned locally by namespace B. Parking now locks all touching/observed continuity rows in stable order under the instance namespace lock and applies current-owner precedence before mutation.

| Repair batch | Passing cases |
| --- | ---: |
| `/tmp/orch8-fullscope-repair-storage-control.log` | 86 |
| `/tmp/orch8-fullscope-repair-cli-migration.log` | 17 |
| `/tmp/orch8-fullscope-repair-scheduler-control.log` | 106 |
| `/tmp/orch8-fullscope-repair-terminal-recovery.log` | 5 |
| `/tmp/orch8-fullscope-repair-mobile-scopes.log` | 236 |

The final frozen-source `/tmp/orch8-fullscope-final-parking-wire.log` passed **17 cases**: all 16 ownership-parking cases and the native/encrypted wire regression. With the execution ceiling **1000 enabled**, native and encrypted two/eight-step complete ticks used **238/262 exchanges**, zero Parse/Prepare packets after warmup and **24/6 = four** exchanges per added eligible successful step. All complete-tick/pool overhead remains counted. The earlier 197/221 totals are historical pre-review measurements. Cold, failure and richer-feature paths remain outside this steady-state slope.

Workspace `make lint` passed in `/tmp/orch8-fullscope-lint14.log`, including `cargo fmt --check` and workspace/all-target Clippy with warnings denied. Repair and review runs overlap and are not summed into a distinct-test total.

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

No additional independent review pass or release approval is claimed. Historical REDs and the corrected first broad-run failures remain in this report; the final core, portability, contracts and Rustdoc results above describe the observed repaired source.
