# Engine next release: implementation design

Status: approved on 2026-12-04. Implementation and runtime evidence are tracked in the [implementation plan](../plans/2026-12-04-engine-next-release.md); this design alone does not establish completion.

## Intent and scope

Implement every open requirement in `/Users/oleksiivasylenko/dev/orch8.io/docs/engine/ENGINE_TODO_NEXT_RELEASE.md`, including the structural next-release items. Preserve the existing workflow, tenant, delegation, worker-lease, encryption, and migration contracts. The purpose is reliable concurrent execution, bounded scheduler work, consistent worker outcomes across transports, and fewer independently maintained storage paths.

The source review's `InstanceTx` design is the architectural reference: `/Users/oleksiivasylenko/dev/orch8.io/docs/engine/IMPROVEMENT_REVIEW_2026-09.md`, section 2. The snapshot remains authoritative. This is not an event-sourced engine, and schedulers do not rebuild instance state by replaying events.

The earlier lint fixes in the working tree remain intact. Do not change global Cargo configuration, published migrations, published wire formats, or release tags as part of this work. Deploying or activating a schema-dependent feature in production is outside this implementation request.

## Approaches and implementation recommendation

1. **Additive, dependency-ordered integration (recommended).** Close residual CAS holes and establish tests; add the transactional instance primitive; consolidate worker outcomes and terminal handling on it; then connect durable awaits, indexed deadlines, and scheduler notifications. Complete independent code-health tasks in bounded changes. Each phase has executable acceptance gates.
2. **One coordinated replacement.** Rewrite lifecycle, worker paths, storage traits, and scheduling together. This avoids temporary adapters, but makes regression attribution and mixed-version verification substantially harder.

The recommendation is the first approach. It is an engineering recommendation, not an approval already received. The final scope includes every requirement; the phases specify dependency order rather than reducing scope.

## Current code findings

The TODO was checked against `fa39131f`, but several assertions do not match the checked-out source even at that revision. Completion requires evidence rather than copying its counts.

| Requirement | Evidence in this checkout | Work to establish completion |
| --- | --- | --- |
| I-C02 | `signals.rs` plain writes occur after its test module starts at line 636; `effect_guard.rs` plain writes are likewise tests. Scheduler production paths already use conditional updates. `instances/lifecycle.rs::resume_instance` still ends in a plain state update after several earlier mutations. | Audit all production callers, including trait defaults and other transports. Protect the entire resume operation, not only its last write. Add deterministic race tests at each remaining production site. |
| I-C01 | HTTP and gRPC both use existing durable outcome/integration helpers, but still independently implement admission, replay, failure handling, and side effects. HTTP also has browser-specific policy and breaker behavior. | One engine command layer; preserve stronger existing fences and transport-specific authentication. |
| I-H02 | Engine lifecycle transitions already commit audit/outbox data together, but parent wake is scattered and direct/bulk terminal changes need policy coverage. | One durable terminal reactor and a complete terminal-policy test matrix. |
| I-H08 | `WaitingSweepCursor` rotates the offset across ticks, so the claimed permanent starvation is already mitigated. The sweep still reads the Waiting population. | Indexed due-time selection, including nested timers, without OFFSET. |
| I-H06/I-H07 | `ContinuityStore`, `MobileSyncStore`, `ResourceStore`, and other capability traits already exist. Large backend implementation/forwarding files remain. | Refine optional capability boundaries and move implementations into domain modules; do not introduce duplicate traits. |
| I-H32 | `SequenceBuilder`, `InstanceBuilder`, backend matrix helpers, API harnesses, and `orch8-e2e` already exist. | Fill builder gaps and share harness infrastructure without dependency cycles. |
| D-07 | `push.rs` acquires a per-tenant permit before the process-wide permit. | Verify isolation and bounded registry behavior; fix any uncovered gaps. |
| D-08 | Transient retries have a 50,000-entry hard cap; deferred wakes have bounds and a dropped metric. | Verify hard bounds, metrics, owner identity, eviction, and recovery under outage. |
| D-09 | Malformed known commands stay pending. Unknown/undecodable commands with an ID still send a plain command acknowledgement. | An undecodable command must not be recorded as applied. Preserve forward compatibility without a false success acknowledgement. |
| D-10 | Listener restarts already record consecutive exits and backoff. | Verify repeated panics, healthy reset, shutdown, and replacement-listener fencing. |
| D-11 | Migration documentation already describes online preparation and warnings for pending 103–105. | Verify warnings and runbook accuracy; preserve checksums. |
| Server binary staleness | `orch8_e2e::server_binary()` already invokes locked Cargo build instead of using an existence check. | Verify rebuild, target/profile paths, and explicit binary override. |

## Compatibility and release gates

- Use new PostgreSQL migrations and the next appropriate SQLite schema migration. Allocate IDs after checking the repository at implementation time; never edit a published migration to add this feature.
- New tables/columns are additive. Existing legacy audit records remain readable; do not invent historical instance events or retroactively claim atomicity for old audit writes.
- Install schema and compatible writers before enabling event-driven lifecycle policies. Keep the old scheduler safety polling and deadline discovery until the new due-time projection is complete and old writers are drained.
- A persisted capability/activation check must prevent new writers from treating legacy mutations as a complete event stream during mixed-version operation. N-1 compatibility tests decide when activation is allowed. Old writers must be fenced or fully drained before authoritative terminal-event processing and exclusive indexed scheduling are activated.
- Retained worker acceptance/resolution receipts and continuity/delegation evidence retain their existing identities, lease epochs, and replay behavior. `InstanceTx` complements them; it must not replace them with process-local state.
- No network notifications, webhooks, compensation callbacks, or user handlers execute inside a database transaction.
- Every failure must leave either all durable changes committed or none. Loss of notification can increase latency but cannot lose work.

## 1. Instance mutation boundary and CAS (I-C02, I-H35)

Inventory calls using Rust-aware production/test boundaries, not raw occurrence counts. Cover engine helpers, API HTTP/MCP handlers, gRPC, storage trait defaults, batch actions, and recovery paths. Record each site's expected source state, claim/ownership token where applicable, and behavior when superseded.

The immediate CAS pass replaces each remaining blind production state mutation with a guarded lifecycle operation. Losing a CAS must not emit success-only audit/outbox data, clear another run's outputs, or enqueue a signal that belongs to the losing operation. Expected-state comparison alone is insufficient for a Running instance: retain its execution claim and continuity ownership fences.

Resume-from-block must become a single guarded operation over its run reset, selected output/tree changes, optional context patch, optional signals, next-fire time, and state transition. A final `Paused -> Scheduled` CAS does not make earlier writes safe. Until the general transaction implementation lands, use an existing fenced primitive or a narrowly scoped transactional adapter, then fold it into `InstanceTx`.

Add root `clippy.toml` disallowing the fully qualified `InstanceStore::update_instance_state` method. Allow it only at explicitly documented storage compatibility boundaries and test fixture setup. Add a CI source/contract check where Clippy method resolution cannot enforce the boundary. New `AGENTS.md` describes the lifecycle entry point, claim fences, migration immutability, and required checks, and references `clippy.toml` and `deny.toml`.

Dependency bans prohibit explicitly obsolete alternatives already excluded by repository policy (for example the abandoned YAML implementations called out in workspace dependencies). Do not ban an active transitive dependency without a migration. Run cargo-deny against default, all-feature, and standalone lockfiles.

Acceptance: cancel versus resume/signal/scheduler/worker completion never resurrects a cancelled run; stale Running claims cannot mutate replacement claims; concurrent resumes have exactly one winner; failed mutations leave outputs, context, run identity, signals, event log and outbox unchanged. Run the cases on all four backend matrix legs.

## 2. Atomic instance transactions and events (I-H01)

Add shared types in `orch8-types` and a required transactional capability in `orch8-storage`, implemented by PostgreSQL, SQLite, and `EncryptingStorage`. Unsupported custom backends must return an explicit unsupported capability error; no sequential default implementation may masquerade as atomic.

The command contains an instance ID, tenant scope, operation ID, expectation, bounded typed changes, and typed events. Expectations support the reference design's `State`, `NotTerminal`, and `Version`, with execution-claim and continuity ownership checks composed as additional requirements. A state-only expectation does not bypass an ownership fence. Result distinguishes applied version, replay of an identical operation, missing/hidden instance, stale expectation, and storage error.

Maintain a monotonically increasing mutation version on the instance snapshot. Serialize writers by instance row lock on PostgreSQL and an immediate write transaction on SQLite. Validate the complete command before applying changes. Conflicts roll back every write and append no event. A transaction increments the snapshot version once; emitted events each receive the next contiguous per-instance sequence under that same lock. Snapshot version and event sequence are separate counters.

Initial typed changes cover:

- state and next-fire time;
- bounded context merge/replacement under version validation;
- output writes/deletes and execution-node updates;
- run reset and required resume cleanup;
- signal delivery/enqueue and await registration/resolution;
- terminal follow-up outbox intents;
- worker/native outcome integration where it belongs to the same instance aggregate.

Worker task acceptance must retain its existing durable effect/lease/receipt transaction. Extend the backend transaction adapter so a command cannot claim to atomically accept a worker outcome while committing acceptance outside the transaction. Cross-instance parent wake is a durable follow-up, not a second aggregate silently included in `InstanceTx`.

`instance_events` is keyed by tenant, instance, and sequence, with event schema version, typed kind, operation ID, timestamp, and bounded payload. Store operation receipts with a canonical command fingerprint: identical retries return the original result; reuse of an operation ID for a different command is a conflict. Retain receipts at least as long as the idempotency contract requires; cleanup cannot turn an acknowledged command into a second application.

Encrypt context, output, and sensitive event payloads at the wrapper boundary with the existing encryption/key-version policy. Keep only the indexing/routing fields required by queries in plaintext. Apply the same policy to operation fingerprints/receipts; never store raw sensitive command bodies as deduplication metadata.

Migrate the bespoke atomic-output/state/audit method family to compatibility adapters over this primitive. Remove obsolete implementations after callers move. `lifecycle::apply` becomes the normal engine mutation entry point. Existing direct SQL writers must be inventoried and moved or explicitly fenced before activating complete event-stream semantics.

Acceptance: concurrency linearizability, contiguous sequences after rollback, identical retry idempotency, conflicting operation ID rejection, foreign tenant hiding, no partial output/state/event/outbox writes, encryption at rest, claim fencing, and fault/crash injection at every transaction boundary. Require SQLite, PostgreSQL, encrypted SQLite, and encrypted PostgreSQL; skipped PostgreSQL legs do not constitute release approval.

## 3. Shared worker completion (I-C01)

Create `orch8-engine/src/worker_completion.rs` with transport-independent `complete` and `fail` commands and typed outcomes/errors. Inputs carry authenticated tenant/reporter scope, task ID, `WorkerClaim`, output or structured error, applicable output/context limits, and optional engine services such as breaker and provenance signer.

HTTP and gRPC keep authentication, browser/device binding enforcement, JSON/protobuf decoding, trace extraction, request-size admission, and status-code mapping. They delegate claim validation, accepted-outcome replay, effect settlement, projected-context checks, completion/failure commit, durable integration, retry/catch policy, breaker accounting, and provenance semantics to the shared layer.

Accepted output wins on replay even if the resent payload differs. Same-lease replay survives hot task/instance cleanup according to the existing receipt contract. A different lease or tenant never gains access to that receipt. Browser limits follow authenticated runtime identity for either transport and cannot be skipped by choosing gRPC. Failure error-code validation and structured error identity are shared.

Logs and provenance must have an explicit once-per-accepted-attempt identity. Durable breaker/provenance intents must not be multiplied by response retries. Network/transport mapping errors must not change an already accepted command.

Acceptance: a shared scenario matrix drives both transports for success, retryable/permanent failure, replay with changed payload, wrong claimant, stale ownership epoch, browser limits, oversized projected context, pause/cancel races, delegation, effect ambiguity, worker log/provenance duplication, and crash between acceptance and integration. Compare durable backend state as well as response equivalence.

## 4. Terminal policies (I-H02)

Add `lifecycle::on_terminal`, invoked from a durable event/intents reactor rather than hand-called at each exit. Transactional terminal transitions write idempotent follow-up intents keyed by instance, run identity, terminal event sequence, and policy kind. Reactor claims have leases and durable acknowledgements; restart retries incomplete intents.

Policies cover parent wake, the terminal instance's saga compensation, cancellation-scope `on_cancel`, and configured terminal webhooks. Preserve existing ordering and effect guards: compensation uses durable execution state, and handlers retain existing at-most-once dispatch/ambiguity semantics. Do not promise exactly-once external effects. Multiple terminal events across different run identities must not collapse into one policy execution.

All mutation surfaces, including direct API and bulk cancel, produce the same intents. Replace scattered parent-wake calls after parity tests. Keep existing parent park-then-recheck recovery until the durable path is proven. An unrelated backend, instance-ID collision, or replacement run must not consume another run's wake.

Acceptance: a terminal-policy matrix covers complete/fail/cancel by scheduler, signal, HTTP, gRPC, bulk action, retry exhaustion, timeout, and recovery; parent wake and own compensation occur where applicable; superseded transitions produce no follow-up; restart and duplicate delivery do not repeat acknowledged intents.

## 5. Durable awaits, deadlines, and events API (I-H03 enabled scope, I-H08)

Replace implicit `human_input:<block>` waiting identity with typed durable await records tied to tenant, instance, run, block activation, and wait generation. Support human input, signal/event waits, deadlines, and timeouts without conflating a later loop activation with an earlier wait.

Keep a nullable indexed `task_instances.deadline_at` projection of the earliest active await/deadline, plus indexes on unresolved await due times. PostgreSQL and SQLite get partial indexes selecting active due rows. Update registration, resolution, cancellation, and the earliest-deadline projection in the instance transaction. Completed steps and cancelled/replaced activations do not retain active deadlines.

Backfill discoverable Waiting deadlines in resumable keyset batches. Mixed-version writers require a reconciliation sweep until activation; do not drop the fallback simply because a column exists. Select due work by `(deadline_at, instance_id)` with a bounded batch and durable/leased claim. Never scan the entire Waiting set per tick or use OFFSET for the primary due-work path. Preserve separate recovery for sub-sequence joins that have no timeout.

Add tenant-authorized `GET /instances/{id}/events?after_seq=` and SSE resume from the same committed log. Event IDs are durable sequences. Replay reads the database and then waits for hints with a recheck that closes the subscription race. Respect backpressure and disconnect slow clients without losing their cursor. Reject invalid/out-of-range cursors; return an explicit cursor-expired response if retention removed required history. Do not expose legacy audit rows as newly sequenced events.

Acceptance: due instances beyond `64 * batch_size` execute promptly; deep composite and loop deadlines fire for the correct activation; completed steps never time out; concurrent nodes resolve an await once; human-input replay is idempotent; SSE reconnect has no gaps or tenant leakage; a lost notification cannot strand due work.

## 6. Scheduler wake and step reads (I-H09, I-H12/I-H13)

Introduce a backend-scoped in-process `Notify` owned by scheduler services. Every local operation that makes work runnable signals after successful commit. Backend identity follows the existing owner-identity rules so separate SQLite databases and encrypted wrappers cannot cross-wake or cross-mutate work.

For PostgreSQL, maintain a dedicated supervised `LISTEN` connection. Transactional `pg_notify` carries only a wake hint and is delivered after commit; no sensitive instance payload is embedded. Reconnect with bounded backoff and cancellation. On startup/reconnect, scan durable runnable/due work before waiting. Polling remains the correctness fallback on a 100 ms maximum idle interval, shortened when the next known deadline is nearer. Coalesce notifications.

When a claim batch is full, continue claiming without waiting, bounded by execution capacity and a fairness budget so maintenance and cancellation remain responsive. Wakeups cannot bypass tenant/concurrency limits or allocate an unbounded queue.

Pass the preloaded execution context/output view into the tree evaluator and update that view as writes commit. Keep it scoped to one execution claim/version; a stale cache never authorizes effects or overwrites concurrent context. Batch completed-block, output, marker, and tree reads where existing methods permit. Measure both SQL statements and remote round trips with a counting backend rather than assuming the advertised eight-to-four reduction.

Acceptance: enqueue wakes an idle scheduler promptly, notifications coalesce safely, listener reconnect catches missed work, two nodes retain exclusive claims, full batches drain within capacity, and empty batches do not busy-loop. Record before/after query counts for linear and composite workflows; target approximately four round trips on the defined simple fast path, with no duplicate output preload in the tree path. Report feature-specific overhead separately instead of weakening fences to meet a number.

## 7. Block traversal, storage layout, and test infrastructure

### I-H16: shared traversal

Move the branch-aware child-slice visitor from evaluator into `orch8-types::sequence`. Keep branch indices and declaration order identical: router default follows routes, try/catch/finally use 0/1/2, saga action/compensation use `2*i`/`2*i+1`, and single-body composites have no branch index. `Step` and `SubSequence` remain leaves. Evaluator and lint both use that API; lint discards branch indices. An exhaustive enum match forces newly added block variants to choose traversal behavior.

### I-H06/I-H07: storage capabilities and forwarding

Retain existing domain trait names and move their definitions into focused modules re-exported by `lib.rs`. Separate optional capability access from the core instance/output/scheduling contract with explicit unsupported behavior. Keep `StorageBackend` as a compatibility facade during migration so downstream crates can move incrementally.

Pilot direct domain implementations in SQLite, then PostgreSQL. Move the domain trait implementations into the existing domain modules and remove the corresponding forwarding methods from `mod.rs`. Share only genuinely identical adapter generation for encryption/testing; do not hide transaction semantics in a generic macro. Encrypting and fault-injection decorators must implement each newly exposed capability. Remove the facade only when consumers and standalone bindings compile without it, or retain a documented compatibility facade if removal would be a Rust API break outside this release's compatibility policy.

### I-H32: builders and shared harness

Extend existing builders with `StepBuilder`, `ExecutionContextBuilder`, and `WorkerTaskBuilder`; retain `SequenceBuilder` and `InstanceBuilder`. Defaults must be deterministic and safe: no due-now run or accepted worker claim unless explicitly requested, and tenant/sequence/run identities remain consistent.

Use the existing `orch8-e2e` crate as the shared process/backend harness and `orch8-storage::testing` for low-level fixtures and matrix primitives. Extract reusable transport-neutral server setup there only when doing so does not introduce an API/storage dependency cycle; a small separate test-support crate may hold the transport harness if needed. Keep these dependencies dev-only. Migrate representative duplicated fixtures before broad mechanical replacement.

Acceptance: traversal equivalence for every block variant; existing lint/evaluator tests unchanged in meaning; all storage capability conformance legs green; custom/limited backends fail explicitly for unsupported capabilities; no forwarding regression in fault injection or encryption; every new builder has identity/default validation and at least one real consumer.

## 8. Freeze the gRPC control plane (I-H14)

Keep RPC method names, field numbers, service package, authentication, and runtime behavior compatible. Mark management RPCs deprecated in `proto/orch8.proto` and document their REST replacements. Retain Health, telemetry ingestion, and the worker data-plane methods PollTasks, CompleteTask, FailTask, HeartbeatTask, ReleaseTask, WorkerStream, and ArtifactTransfer.

The checked-in service has 37 RPCs. This explicit retained set has nine methods, leaving 28 deprecations, not the TODO's claimed 27. Treat the named transport boundary as authoritative and make that count correction visible in the release checklist. Do not remove an RPC merely to satisfy a stale count.

Add a low-cardinality usage counter keyed only by the fixed deprecated RPC name, incremented once per request at a common server boundary. No tenant, worker ID, or instance ID labels. Regenerate descriptor/client artifacts through existing scripts and update documented generated contracts. Existing clients continue to work.

Acceptance: descriptor assertions for exactly the named retained/deprecated sets, requests still succeed under existing authorization, every deprecated handler increments its metric once, worker handlers do not increment it, and wire/packaging contracts remain valid.

## 9. Small-item completion gates

- **D-07:** Saturate one tenant's black-holed target and show another tenant can still acquire its share. Verify permits release on timeout/cancellation and inactive tenant registry entries are bounded. Reuse existing cap implementation; do not add a second semaphore registry.
- **D-08:** Exercise transient retries beyond the hard cap and deferred wake capacity/age eviction. Assert metrics, oldest-entry policy, bounded memory, backend isolation, and durable recovery without claiming process-local retry durability.
- **D-09:** Known malformed and unknown/undecodable commands cannot produce a success/application acknowledgement. Use a supported rejected/unsupported disposition if the existing protocol can represent one; otherwise keep the command pending, emit a bounded diagnostic, and document operator upgrade handling. Do not silently reinterpret a plain acknowledgement as rejection.
- **D-10:** Repeated listener panics increase restart delay to the existing bound, healthy runs reset the streak, shutdown interrupts backoff, and a retired listener cannot deregister its replacement.
- **D-11:** Verify pending 103–105 on large tables produce actionable startup/migration warnings. Test the pending/applied and size-threshold decisions without allocating million-row fixtures. Validate the online preparation runbook and preserve migration hashes.
- **Server binary:** Retain Cargo's own freshness resolution, `ORCH8_SERVER_BIN`, configured target directory/triple, debug/release/custom profile handling, and failure propagation. Test touching a dependency source causes the helper to invoke the proper build rather than running a stale executable.

## Delivery order and evidence

1. Reconcile the checklist with code evidence and add the production mutation inventory, baseline query counts, and missing regression tests.
2. Close remaining CAS gaps and establish machine-checked boundaries.
3. Add additive schema, `InstanceTx`, encrypted adapters, and backend conformance/crash tests.
4. Move worker completion and lifecycle mutation callers to the shared transaction boundary.
5. Enable durable terminal intents and consolidate terminal policies.
6. Add durable awaits, deadline backfill/projection, indexed scheduling, resumable events, and notification-driven wakeups.
7. Reduce step reads with measured claim-scoped preloads.
8. Complete traversal/storage/test-harness cleanup, gRPC deprecations, and remaining small-item gaps. Verify already implemented items rather than rewriting them.
9. Run the release checks and record exact evidence per TODO ID. Do not mark an item done for a stub, uncalled API, disabled production path, or skipped backend.

Required evidence includes `make lint`, relevant focused unit/race suites, all four storage backend legs with PostgreSQL required, HTTP/gRPC parity, upgrade and N-1 writer tests, fault injection and restart recovery, query-count measurements, generated contracts, cargo-deny lockfile checks, docs checks, and standalone Node/Python/fuzz compilation. Run the broad workspace tests after the final integration. A failing or unavailable check remains explicitly outstanding.

The source TODO is outside this checkout's writable root. Maintain an evidence checklist inside the engine repository until an authorized write updates that external file. Do not mark external checkboxes based on this proposed design.

## Builder discretion and approval boundary

The builder chooses internal module placement, precise bounded batch sizes, test naming, and migration IDs using repository conventions. Preserve all external behavior above. These are engineering choices rather than user-approved specifics.

The open release-policy choice is whether the proposed complete scope includes the enabled events/SSE and durable-human-input consumers of `InstanceTx`, rather than only their storage foundation. This design includes those consumers because the request says implement all and the source review connects their correctness contracts to the same primitive. Approval of this document approves that scope, the additive rollout, and the explicit gRPC retained set.
