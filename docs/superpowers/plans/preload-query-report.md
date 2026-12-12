# I-H12/I-H13 preload and PostgreSQL wire evidence

Status: final source is frozen. Native/encrypted wire measurements, all 16 parking cases, workspace lint15 and the clean full-workspace run passed. All five final portability gates, contracts and strict Rustdoc also passed. Final documentation-only lint15 and Markdown link checks passed; the private PostgreSQL test server was stopped in the [release verification record](release-validation-report.md).

## Actual complete-tick wire measurement

`orch8-engine/tests/flat_step_roundtrips.rs` uses the transparent PostgreSQL frontend proxy in `tests/support/pg_wire.rs`. It measures complete production scheduler ticks for two and eight sequential literal `noop` steps. Fixture creation and result assertions occur outside the measurement; claim/prefetch, run initialization, completion, terminal policies, maintenance, pool health checks and transaction exchanges inside the tick remain counted.

The proxy reports frontend Sync and SimpleQuery packets as exchanges and separately counts Parse/Prepare packets. It therefore observes actual protocol traffic, including pool pings and client transaction boundaries. It does not count SQL statements executed internally by a server function as additional network exchanges.

| Executed case | Two-step complete tick | Eight-step complete tick | Added exchanges / six added steps |
| --- | ---: | ---: | ---: |
| Native before fusion, observed RED | 308 (272 Sync + 36 SimpleQuery) | 656 (572 + 84) | 348 / 6 = **58** |
| Earlier pre-review fused native/encrypted, historical | 197 (177 + 20) | 221 (201 + 20) | 24 / 6 = **4** |
| Final native fused, ceiling 1000 enabled | 238 (210 + 28) | 262 (234 + 28) | 24 / 6 = **4** |
| Final encrypted fused, ceiling 1000 enabled | 238 (210 + 28) | 262 (234 + 28) | 24 / 6 = **4** |

The actual RED is `/tmp/orch8-flat-wire-red2.log`: the four-exchange assertion failed at 58 exchanges per added step. The earlier 197/221 totals in `/tmp/orch8-fullscope-focused.log` and `/tmp/orch8-fused-validation2.log` belong to the pre-review source and are historical, not final totals.

The final frozen-source run `/tmp/orch8-fullscope-final-parking-wire.log` passed **17 cases**: one wire test covering native and encrypted storage plus all 16 ownership-parking cases. With the normal execution ceiling of **1000 enabled**, both measured wire cases used 238 exchanges for two steps and 262 for eight, with zero Parse/Prepare packets after warmup.

This establishes **four exchanges per added successful eligible step**, with complete-tick and pool overhead included in both totals. A complete final-source tick still costs 238 or 262 exchanges in these fixtures. The test warms the physical connection, statement cache and workflow path before measurement. Cold connections/preparation, startup failures, retries, unsupported features, remote/native effects and composite workflows are outside this four-exchange slope; their traffic is not silently omitted or described as four exchanges.

## Fused path and preserved authority

`InstanceStore::begin_flat_run` optionally returns an opaque native session. PostgreSQL server commands perform step preparation and completion atomically on the leased connection. No transaction or row lock spans handler execution. The scheduler retains a lease only for a bounded certified storage-free invocation and drops it before returning to ordinary storage-using execution or finalization.

Preparation rechecks tenant, Running state, original claim/run, metadata and placement policy, plus native ownership/history/import/retirement/proxy/cut exclusions. It records a replayable durable sentinel and returns fresh context. Completion repeats authority checks, writes the output, removes only the owned sentinel, increments the locked current runtime counter, records semantic events and a stable operation receipt, and evaluates the step limit/cooperative priority boundary atomically. Runtime-only SQL patches preserve sealed application data. Namespace and tenant-policy barriers serialize absent enrollment/policy changes with eligibility reads; committed receipts recover uncertain responses without duplicate progress.

Encryption opens prepared context and seals outputs and typed event payloads with tenant/instance/operation AAD. Logical fingerprints are computed before randomized sealing. Fault decorators wrap the returned session and intercept public and encoded prepare/finish calls, preserving counts, pause, pre-write failure and failure-after-commit semantics.

Eligibility is a positive whitelist for internally certified `noop`, `log` and `transform` handlers with literal input and supported simple-step fields. User registration/overrides, mocks and contextual resolvers invalidate that trust. Templates, credentials/state/output references, sub-tenants, budgets, placement/interceptors, externalization-sized results and richer step features retain the ordinary guarded path. Open-breaker admission precedes sentinel persistence. The ordinary flat/tree path now increments step counts under the original claim as well.

## Claim-scoped preload reuse

The scheduler passes its already merged block slice into `evaluate_preloaded_with_claim_token`, removing the tree evaluator's duplicate `get_injected_blocks` call. The public evaluator still loads its own blocks.

A fresh durable instance read remains mandatory. Already hydrated `context.data` is reused only when instance, tenant, sequence, Running state, update timestamp and original claim agree between the captured and durable snapshots. Fresh runtime and other fields stay authoritative. Mutation, claim, tenant or state changes invalidate reuse. Cached data never authorizes a write.

Guard and parameter preparation share the existing lazy `OutputsSnapshot` within an evaluation iteration. A new iteration refreshes the output view so newly committed outputs and composite markers become visible. No ownership/state read was removed to create a preload saving.

## API-count evidence is a separate measurement

The earlier rebuilt preload suite passed five tests in `/tmp/orch8-preload-profile2.log`. Its complete claim/evaluator comparison warms placement caches identically and asserts entire histogram equality except for one removed injection read:

| Two-step tree fixture | Executed source-before model | Preloaded path |
| --- | ---: | ---: |
| Linear, noop | 41 API calls | 40 |
| Parallel, noop | 42 | 41 |
| Linear, native effect | 59 | 58 |
| Parallel, native effect | 60 | 59 |

The earlier complete production-tick API profiles were 72/81 calls for linear/parallel noop and 90/99 for native effects. They include scheduler maintenance and terminal handling. These are historical guarded-path API counts, not current fused PostgreSQL wire counts or SQL statement totals. Native effect calls and authority checks were retained. The source-before comparison executes a controlled duplicate-fetch model, not an older engine binary.

The initial paired run failed because the placement cache was cold in only one case; the corrected suite warmed both cases before resetting counters and retained the exact-histogram assertion. Hydration tests separately verify that payload reads disappear only for unchanged claimed snapshots.

## Focused acceptance and remaining gates

`/tmp/orch8-fullscope-focused.log` passed **34 cases**: four handler/feature guards, one real wire test, six claimed-counter cases, six capability-layout cases, 11 native/encrypted fused authority/replay cases and six fault-policy cases. The subsequent `/tmp/orch8-review-green1.log` passed **11 review-rerun cases**: six feature/handler guards, the wire test and four release-activation tests. These runs overlap; they are not presented as 45 distinct tests.

Focused cases cover handler overrides that access storage with pool size one, mocks/contextual resolvers, templated transform fallback, open-breaker sentinel ordering, recovered step budgets, original/forged replacement claims, tenant/block identity, owner enrollment, tenant-policy changes while completion waits, replay after pause, ciphertext, counters and both fault/encryption wrapper orders.

The later current-owner race was reproduced on all four backends in `/tmp/orch8-parking-current-owner-red.log`: an unchanged historical owner could park a newly current Owned namespace. Parking now locks the complete touching/observed owner set in stable order under the instance namespace lock and gives current ownership precedence. The final 16-case parking suite passed in `/tmp/orch8-fullscope-final-parking-wire.log`.

Workspace `make lint` passed in `/tmp/orch8-fullscope-lint14.log` (`cargo fmt --check` and workspace/all-target Clippy with warnings denied). Targeted repair batches also passed: storage 86, CLI migration 17, scheduler control 106, terminal recovery 5 and mobile scopes 236. These runs overlap earlier evidence and are not combined into a distinct-test total.

The first broad run's 15 failures were corrected, including the upgrade fixture. The clean final core run now supplies full-run evidence rather than an inference from focused passes.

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
