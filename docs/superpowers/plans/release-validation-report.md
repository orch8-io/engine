# Next-release validation record

The user's full-scope instruction supersedes the earlier compatibility-facade
and query-budget exclusions in the [design](../specs/2026-12-04-engine-next-release-design.md).
Full-scope implementation and closing verification completed on 2026-12-05
in the selected engine checkout. All release TODOs are implemented and the
acceptance gates below passed.
No commit, push, deployment or production migration was performed.

## Implementation map

| TODO | Implemented behavior |
| --- | --- |
| I-C02 | Guarded native mutations, original execution claims, atomic resume surgery and ownership/history/quarantine fences. Pure unclaimed operator stops cannot carry context/output/node/wait mutations. |
| I-C01 | Shared HTTP/gRPC worker completion and failure, durable report leases/replay, ordered breaker receipts and retention. |
| I-H02 | Frozen terminal generations, leased parent wake/compensation/cleanup/webhook policies, atomic webhook generation checks, permanent callback dispatch receipts and obsolete-policy reconciliation. |
| I-H08 | Indexed earliest deadlines, activation registrations and bounded keyset reconciliation without OFFSET. |
| I-H09 | Post-commit local hints, transactional PostgreSQL notifications, supervised reconnect, bounded full-batch draining and nearest-deadline idle waits. LISTEN uses an independent pool. |
| I-H12/I-H13 | Claim-scoped hydrated preloads plus fused certified simple steps with actual native/encrypted wire accounting. |
| I-H01/I-H03 | Native/encrypted InstanceTx, stable operation receipts, semantic event bridge, tenant-scoped event JSON/SSE, shared commit hints and generation-fenced durable awaits. |
| I-H35 | Blind-state-write Clippy enforcement, dependency policy and repository mutation rules. |
| I-H16 | Shared branch-aware traversal used by evaluation and lint. |
| I-H06/I-H07 | Five explicit optional capabilities without StorageBackend supertrait requirements; 936 one-use native forwarding bodies replaced by direct implementations. Useful shared transaction helpers remain. |
| I-H32 | Shared harness/builders with real consumers. |
| I-H14 | 37 RPCs retained: 28 deprecated management methods and 9 supported worker/health/telemetry methods, with usage metrics. |
| D-07/D-08 | Tenant push-pool isolation, bounded transient retries/deferred wakes and eviction metrics. |
| D-09/D-10 | Undecodable commands remain unapplied; listener panic backoff and replacement fencing. |
| D-11 | Heavy-lock migration runbook and warnings, preserving released migration checksums. |
| server_binary | Cargo freshness, explicit overrides and target/profile handling. |

The original 212 optional method signatures remain; a narrowly fenced ownership-parking command adds one (continuity 121, total 213). Limited core/service
backends fail unsupported domains explicitly. Encryption/fault accessors return
the wrapper itself after checking inner availability. Atomic externalization
and unclaimed-counter defaults reject before writes; normal flat/tree counters
use the original claim. See [capability evidence](storage-capabilities-report.md).

Terminal evidence uses generation-scoped rows, preserving raw JSON/ciphertext
and compressed bytes instead of unbounded JSON/hex aggregation. Callback claims
load latest relevant outputs and only referenced payloads. Parent/webhook claims
avoid callback evidence materialization. Reconciliation marks obsolete/history/
moved-owner policies ambiguous and retries temporary same-physical ownership
loss after 30 seconds, without dispatching callbacks or retaining obsolete work
forever.

## Full-scope acceptance gates

| Gate | Result and evidence |
| --- | --- |
| Workspace formatting/Clippy | **Passed** `make lint`; `/tmp/orch8-fullscope-lint15.log`. Warnings remain denied; no blanket production suppression was added. |
| Full workspace tests | **Passed** `cargo test --offline --locked --workspace --no-fail-fast`: **13,064 passed, zero failed, ten existing ignores across 327 targets**. PostgreSQL required; full server trigger/Wasm features included. `/tmp/orch8-fullscope-workspace-tests-final.log`, `/tmp/orch8-fullscope-test-summary.json`. |
| Final wire measurement | **Passed**, native and encrypted, ceiling enabled: `/tmp/orch8-fullscope-final-parking-wire.log`. |
| Node/Python/fuzz | Passed all-target Clippy with warnings denied. `/tmp/orch8-fullscope-portability-final-{node,python,fuzz}-clippy.log`. |
| Minimal/browser builds | Passed storage `--no-default-features --all-targets` and browser `wasm32-unknown-unknown`. `/tmp/orch8-fullscope-portability-final-{storage-minimal,browser-wasm}.log`. |
| Dependency policy | Passed offline all-feature cargo-deny advisory, ban, license and source checks using the cached advisory database. `/tmp/orch8-fullscope-deny.log`. No online advisory freshness claim. |
| Migrations | Released files byte-identical to v0.7.1; new migration destructive-DDL checks passed through 185. PostgreSQL schema 185 / SQLite 100. |
| Value-limit regression | Passed `python3 scripts/test-terminal-snapshot-limit.py`: cancellation freezes 1 MiB payload bytes and 512 KiB outputs under a 128 KiB SQLite single-value limit. |
| Docs/SDK | Documentation links/examples and SDK packaging/version contracts passed. `/tmp/orch8-final-docs.log`, `/tmp/orch8-final-sdk-{versions,packaging}.log`. |
| Strict Rustdoc | **Passed** public/private documentation with `-D warnings`. `/tmp/orch8-fullscope-rustdoc-final.log`. Thirteen stale helper links were corrected after extraction; no runtime logic changed. |
| Generated contracts | OpenAPI/schema export and representative Rust/JavaScript consumers **passed**. Fingerprint unchanged: `3c617d27d0d3cf7ad990c6f8ba44b583483e4d709c52657b659ca1df9555edbf`. `/tmp/orch8-fullscope-contracts-{openapi-export,schema-export,client-fingerprint,generated-clients}.log`. |

Earlier lint runs found declaration placement, redundant accessor closures,
unused imports and function-length inflation after capability migration. These
were corrected by moving declarations, binding capability views and extracting
shared validation, preserving assertions/error mappings and keeping lint rules.

## Quantitative query evidence

A transparent frontend proxy counts actual PostgreSQL Sync and SimpleQuery
exchanges, including pool pings, transaction boundaries and complete tick
traffic. It also records Parse/Prepare packets. The production tick executes
real registered builtins, validates outputs/state and tests both native and
encrypted PostgreSQL with a one-connection application pool.

| Recorded run | Two-step full tick | Eight-step full tick | Exchanges per added step |
| --- | ---: | ---: | ---: |
| Before fusion, observed RED |308|656|58|
| Fused native, focused GREEN |197|221|4|
| Fused encrypted, focused GREEN |197|221|4|
| Final native, ceiling enabled |238|262|4|
| Final encrypted, ceiling enabled |238|262|4|

The initial GREEN fixture warmed connections/statements and reported zero
Prepare packets. The 197/221 totals are historical pre-review measurements. Final-source totals
are 238 (210 Sync +28 SimpleQuery) and 262 (234 Sync +28 SimpleQuery), with zero Prepare packets
for both backends and the execution ceiling enabled at 1,000. The asserted target is
four exchanges per added successful eligible step, rather than four exchanges
for an entire tick. Cold setup, retries/failures and feature-rich paths retain
separate overhead.

The fast path admits only internally certified literal noop/log/transform steps
within explicit structural/input limits. User overrides, mocks, contextual
resolvers, templates, credentials, budgets, placement/interceptors, externalized
results and richer features use ordinary guarded execution. No transaction or
row lock spans invocation. Preparation/completion retain tenant/claim/run,
policy and native ownership fences, replay fingerprints, owned sentinels,
semantic events and encrypted payloads. Breaker admission precedes preparation.
The durable ceiling is checked before recovery can skip committed blocks or
finalize; limit precedence prevents cooperative yielding from bypassing failure.
See [query evidence](preload-query-report.md).

## Review corrections and focused evidence

The fresh [whole-branch review](full-scope-review.md) found one critical and
seven important issues. All have corrections and targeted coverage: archived/
nonlocal InstanceTx writes, recovered execution ceilings, breaker sentinel
ordering, pool-one listener starvation, superseded webhooks, aggregate terminal
values, idle SSE polling and concurrent activation quarantine. No additional
independent approval pass is claimed after the corrections.

Observed RED logs include `/tmp/orch8-authority-red2.log` (12 real authority
failures after correcting the initial fixture), `/tmp/orch8-activation-red.log`
(concurrent quarantine), `/tmp/orch8-review-red.log` (breaker/recovery),
`/tmp/orch8-counter-claim-red.log`, `/tmp/orch8-resource-default-red.log`,
`/tmp/orch8-counter-default-red.log` and `/tmp/orch8-flat-wire-red2.log`.

Executed focused GREEN runs: 34 cases in `/tmp/orch8-fullscope-focused.log`,
11 in `/tmp/orch8-review-green1.log` and 102 in
`/tmp/orch8-review-green2.log`. These overlap and are not summed as distinct
cases. The last run included InstanceTx 36, authority 12, terminal 44, counter 6,
SSE 3 and scheduler pool-one 1. Later terminal authority/upgrade and reconciliation
cases are included in the successful full-source workspace acceptance above.

The first full continuation run additionally exposed legitimate control-only
source migration and ownership parking being rejected by the strict progress
guard. Their narrow atomic adapters preserve the generic guard; migration
finalization checks the exported snapshot and moves ownership/pauses the source
in one transaction. Parking checks the original claim/run and observed owner
and derives only deactivation. Permanent on-device revocation/archive evidence
is classified for terminal reconciliation without permitting callback dispatch.
All 15 first-pass failures now pass focused and clean full-workspace acceptance. The repair gates passed
storage control 86, CLI migration 17, scheduler 106, terminal recovery 5 and mobile
scopes 236; these overlap other runs. A further four-backend RED showed an old
historical owner could park a newly owned namespace. Parking now locks all
touching/current/observed owners in stable order and gives the current namespace
precedence; all 16 parking cases and the final wire case passed. The clean final
workspace command exited successfully with no failed targets. Historical failures remain in the first full log.

The first-phase bounded validation logs remain historical evidence in `/tmp`
and area reports; the new full-scope gates supersede their completion claims.
Cargo runs are offline/locked with per-command `opt-level=0`/`codegen-units=16` and
CARGO_INCREMENTAL=0. Saved Cargo configuration is unchanged. PostgreSQL uses
only the isolated Unix-socket server under `/tmp/orch8-release-pg.2fhae4q9`;
the server was stopped successfully (`/tmp/orch8-fullscope-pg-stop.log`).
Two existing live-service integrations (Pub/Sub emulator and SQS) and eight
doctest examples retain their ignore markers and are not counted as executed
successes. Rustdoc emitted two harness summaries for engine examples; the final
count includes both. The passing count remains 13,064.

Final totals: 14 unit/binary targets with 5,720 passed; 302 integration targets
with 7,339 passed and 2 ignored; 11 doctest targets with 5 passed and 8 ignored.
Only documentation-link comments changed after the clean runtime suite; final
Clippy and Rustdoc verified those corrections. macOS debug test links emitted
large-unwind-section notices under the per-command opt-level=0 flags; source
lint warnings remained denied.
