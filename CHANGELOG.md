# Changelog

All notable changes to the Orch8 Engine will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### 0.8.1 candidate

#### Upgrade and client compatibility

- `GET /workers/tasks` and `GET /sequences.json` now return a page with
  `items` and `has_more`. Clients that expect a JSON array should read
  `items`. Both endpoints return at most 1,000 entries per request.
- gRPC instance creation ignores dry-run flags and logs a warning. Use
  REST for dry runs to avoid starting a live execution.
- Apply migration 186 before activating writers. Startup validates storage
  encryption and PostgreSQL migration history, including checksums and
  success flags, even with automatic migrations disabled. See the
  [deployment guide](docs/DEPLOYMENT.md) for cutover and restore instructions.

#### Execution, storage and dashboard

- Add token cost estimates for GPT-6.3 Astra, GPT-6 and 6.2 Cyber,
  GPT-6 Rosalind, `chat-latest`, Claude Opus and Sonnet 5.6,
  Gemini Helium, Mistral 5 Flash and Nano, GLM-5.4, DeepSeek V4.1 Flash
  and GPT-OSS Safeguard 20B. Update GPT-5.6 Sol, Gemini Carbon and Argon,
  and Groq GPT-OSS rates. `GET /usage` and [tenant budgets](docs/BUDGETS.md)
  apply the current rates to all usage in the requested period.
- Commit pause, resume and immediate cancellation transitions together
  with signal delivery on SQLite and PostgreSQL. Fix PostgreSQL cancellation
  failures by binding boolean values when marking signals delivered.
- Purge settled terminal instances together with their frozen data, events
  and transaction receipts. Keep evidence for unresolved work and permanently
  reserve purged instance IDs to prevent replay.
- Limit event replay reads during bursts. The dashboard reports partial
  execution data failures and lets operators resume at the earliest retained
  event when a cursor expires.
- Look up dispatch metadata for the exact queue. Fail fast for 60 seconds
  after a federation peer returns five consecutive availability errors.
- Allow sequence unpublishing in a specified namespace. Reject terminal
  state filters when bulk rescheduling instances.

#### API limits and security

- Add per-tenant request limits with defaults of 500 reads and 100 mutations
  per second. Configure them with `ORCH8_RATE_LIMIT_READS` and
  `ORCH8_RATE_LIMIT_MUTATIONS`.
- Limit each tenant to 100 API keys, 100 alert rules, 200 triggers, 500 cron
  schedules and 50 resource pools. Bound credential, sequence version,
  audit log and checkpoint responses.
- Validate sequence names, namespaces, custom signal names and session
  expiry. Limit WebAssembly uploads to 32 MiB and credential resolution
  to 32 levels. Add default headers against content sniffing and framing.

#### Packaging, maintenance and tests

- Qualify release archives and Windows distributions on main before
  tagging. Reject empty packages and symlinked assets. Promote the stable
  container after installation checks. Align SDK and Helm versions with 0.8.1.
- Add rollback scripts for earlier migrations and make activation checks
  compatible across PostgreSQL client versions.
- Split storage traits, configuration, server startup and continuity code
  into focused modules. Refresh Rust and dashboard dependencies, lockfiles
  and the OpenAPI fingerprint. Keep the dashboard on TypeScript 6.
- Update the E2E client to unwrap worker-task pages. Isolate worker parity
  fixtures by instance, start native test deadlines after callback entry
  and allow Swift simulator startup before token deadlines.
- Pin CI runners and timeouts, update cargo-deny to 0.22.3, isolate Python
  checks and add a nightly Rust compatibility check.
- Bound benchmark requests by trial deadlines, verify sample counts and
  unique IDs, and archive throughput, executor scaling and crash recovery
  results.

## [0.8.0] — 2026-12-12

### Execution and storage

- Commit instance state, output and signal changes, and typed events atomically
  with tenant and execution-claim checks. Add resumable instance events with
  sequence cursors and an explicit response when replay history has expired.
- Inspect committed events, payloads, and operation IDs in the dashboard’s
  execution detail view. Resume from the earliest retained event after expiry.
- Retry dead-letter runs atomically, preserving completed outputs while
  clearing the failed run's execution tree and provisional outputs.
- Persist human-input awaits, scheduler deadlines, and terminal follow-up work
  across restarts. Use indexed deadline discovery and PostgreSQL notifications
  to wake schedulers. List flat-workflow approvals when their step is active.
- Share completion and failure policy across HTTP and gRPC workers. Preserve
  checkpoint and receipt identity through retries and reject stale leases.
- Release native SQLite ownership after a failed initialization so an immediate
  retry can reopen the database.
- Add capability-specific storage interfaces and deprecate legacy gRPC
  management RPCs while retaining their wire definitions.

### Upgrade

- PostgreSQL requires a maintenance cutover after schema preparation. Drain and
  stop the old fleet and close its database sessions before 0.8.0 activates.
  Keep a pre-cutover backup for downgrade. See [deployment](docs/DEPLOYMENT.md).

## 0.7.2 development milestone — 2026-11-24

### Workflow and operator reliability

- Persist cancellation while protected steps finish, including across server
  restarts, and write lifecycle audit events in the state-transition transaction.
- Bound workflow output retention and page workbench history and execution nodes.
- Bind dashboard credentials to their engine origin, apply polling backoff,
  and support keyboard navigation in the execution list.
- Validate the paginated instance response against a live API, surface
  independent CI checks, and upgrade the email classifier's worker protocol.

### Mobile binding contract validation

- Synchronize committed Swift/Kotlin bindings and native headers with current
  UniFFI metadata; verify generated contracts before SDK packaging.

### Mobile recovery ownership

- Acquire exclusive persisted database ownership before mobile startup recovery;
  retain it through physical SQLite work and independently owned pool closure.
- Bound shutdown's close observer without releasing unsettled recovery authority;
  preserve durable account and claim state across local runtime closure.


### Scoped lifetime admission

- Fence expired scoped work before handler/native entry, including work that ages
  during preparation; discard results returned after logical expiry while
  retaining physical ownership and durable effect evidence.


### Internal scoped run materialization

- Convert frozen account/catalog requests into native instances under one writer
  fence, with input/structure/runtime-policy validation, atomic active quotas and
  original admission identity. Durable receipts prevent rematerialization after GC.
- Resolve credential aliases through explicit catalog/epoch grants and original
  claims; preserve encrypted results and legacy server credential authority.
- Pin signed SDK/handler requirements, defer incompatible/restoring runtimes, and
  refuse implicit worker/plugin fallback. Retirement cancels owned logical work
  while preserving receipts, effect evidence and live physical callback charges.
- Keep public scoped SDK APIs gated on remaining lifecycle, recovery, listener,
  callback-context, child/delegation and remote provenance integration.

### Native admission recovery

- Reschedule scoped native capacity contention without consuming workflow retries
  or the bounded storage-failure budget. Keep the original Prepared effect and
  attempt until physical capacity returns.
- Preserve infrastructure recovery for transient native claim checks before
  dispatch. Preflight rejection consumes the opaque admission capability and
  cannot commit an ignored rejection or relabel an already-started dispatch.

### Contextual scoped handler policy

- Select each scoped step's native override or permitted builtin together with
  its effect-admission policy. A catalog's native builtin-name override cannot
  change another catalog's builtin behavior or inherit an ambient legacy callback.
- Carry weak selected binding identity through preparation so shutdown can release
  callbacks, and keep pure selection fixed if a native binding is added later.
  Production mobile registry creation/rebuilds attach the resolver; public scoped
  materialization and SDK APIs remain under development.

### Owned scoped callback retirement

- Connect scoped host-reference cleanup to mobile engine shutdown and final drop.
  A bounded process executor continues cleanup after observer cancellation or
  caller runtime teardown, sharing physical account/process admission with calls.
- Retain registration charges through callback/destructor panic payload disposal
  and Apple autorelease-pool draining. Returned callback panic errors omit the
  host panic payload.
- Let confirmed retired account epochs queue cleanup behind live callbacks.
  Pending registrations release their host references without waiting for DB
  preflight and cannot publish after retirement. Local runtime stop preserves
  durable accounts used by another owner. Public scoped APIs remain gated.

### Shared scoped handler registration limits

- Retain process, stable-account and catalog registration charges across router
  replacement and login epochs. Bindings keep their permits through final
  engine-owned host-reference destruction; another router cannot reclaim them.
- Refuse excess registrations without leaking other scope allowances, and return
  capacity after physical cleanup. This is an internal scoped-router foundation;
  public scoped runtime and SDK integration remain under development.

### Mobile runtime callback shutdown

- Carry local runtime cancellation through retained registries, queued native
  calls, durable claim verification and deferred effect admission. Shutdown and
  final engine drop refuse new host entry without retiring a shared account.
- Keep already-entered callback results truthful and retain physical ownership
  until return. Internal catalog routers take an explicit runtime stop token;
  production scoped materialization and bounded retirement cleanup remain open.
- Make the Swift cooperative cancellation fixture remain pending until cancelled
  instead of racing its own natural completion under a delayed simulator.

### Native database recovery ownership

- Take an operating-system ownership lock before opening a native SQLite engine
  or recovering running instances. Refuse overlapping handles/processes and
  permit retry after close; keep ownership with live passes after object drop.
- Resolve symlink aliases, refuse Unix hard-linked databases, preserve crash
  restart behavior, and retain a stable advisory-lock companion beside the DB.

### Owned native scheduler passes

- Let Node and Python run deadlines return a durable snapshot while retaining
  ownership of an in-flight scheduler pass. Repeated or cancelled observers
  share bounded live passes instead of replacing them or releasing capacity.
- Keep independent and mixed-batch targets responsive around slow callbacks.
  Close wakes logical waiters and refuses new host entry, while admitted work
  retains its resources. Storage initialization and snapshot I/O remain outside
  the pass-wait deadline.

### Python runtime retirement

- Retire the native Python runtime without joining physical blocking callbacks
  during engine garbage collection. A timed-out callback can finish after the
  engine object is released, with its captures retained until physical return.
- Allow runtime retirement from an async context without Tokio's blocking-drop
  panic. This does not interrupt arbitrary Python host code.

### Native run preflight

- Reject malformed targets and unrepresentable run deadlines before lazy engine
  initialization. Check target existence, terminal state and budget before each
  pass so invalid or exhausted calls cannot dispatch unrelated queued work.
- Validate Node timeout milliseconds and Python timeout seconds before execution;
  zero observes the current snapshot without starting a pass.

### Native callback finalization

- Release replaced callbacks, cached engines and unused registrations outside
  native lifecycle locks so host finalizers can reenter registration or close.
- Keep the cached engine owned until asynchronous shutdown finishes, then detach
  cleanup values before releasing their last host references.

### Native host callback claim checks

- Revalidate the initiating claim before and after loading the Node/Python host
  request envelope. A stale evaluation can no longer enter a host callback after
  that storage wait. Explicitly unclaimed trusted calls remain supported.

### Credential storage recovery

- Preserve typed storage failures through claimed credential preparation and
  deferred fallback. Transient lookup outages now use bounded scheduler
  infrastructure recovery without requiring a handler retry policy or entering
  the handler. Invalid credential references still fail as authoring errors.
- Keep trusted legacy resolver error classification and credential lookup scopes
  unchanged. Failed expansion still preserves the original parameters.

### Native callback diagnostics

- Stop copying non-JSON native callback output into warning logs. Preserve the
  original string returned to the workflow and retain the static warning.

### Claimed step preparation

- Preserve the evaluation's original claim through template preparation and
  deferred credential fallback. Recheck ownership across preparation waits and
  credential lookups, and propagate ownership failures as infrastructure errors.
- Expand credentials into a temporary value and publish parameters only after
  complete resolution and a final ownership check. Failed preparation no longer
  leaves partially expanded credentials in the caller's parameters.

### Claimed handler entry

- Revalidate the running tenant claim before creating effect ownership metadata
  and again after durable-dispatch waits, before calling a handler's future
  factory. Ordinary and pure handlers cannot enter from stale or foreign contexts.
- Keep initial storage failures free of new effect scopes and retryable with the
  same request. Preserve conservative evidence once dispatch was recorded.
  Trusted unclaimed helpers, schemas and HTTP/FFI signatures remain unchanged.

### Synchronous effect-guard discovery

- Apply policy scope and effect-kind filters in storage before limiting invariant
  results. A configured synchronous at-most-once guard can no longer be hidden
  behind 10,000 earlier unrelated invariants.
- Add required Rust `InvariantStore::list_effect_commit_guards`, including native,
  encrypted and fault wrappers. Custom backends must filter before limiting.
  Ordinary per-attempt retry policy, public invariant listing, schema versions
  and HTTP/FFI signatures remain unchanged.

### Agent checkpoint ownership and recovery

- Fence agent checkpoint loads, saves and deletion with the initiating claim.
  Recovery failures and corrupt checkpoints stop the loop and preserve evidence;
  they no longer silently start a fresh conversation or continue to another tool.
- Validate recovery before agent effect admission, so pre-admission storage
  failures can retry the same attempt. Revalidate the claim before subsequent
  model/tool phases and automatic-memory boundaries. Add Rust
  `StepContext::verify_claim`; HTTP/FFI signatures are unchanged.
- Keep valid legacy checkpoint records compatible. Invalid records now require
  explicit recovery. Tool completion before checkpoint persistence remains
  ambiguous; this does not provide atomic or exactly-once external tool effects.

### Claim-bound execution reads

- Fence claimed memoized outputs, step-cache values and builtin KV reads with the
  exact running tenant claim and durable SQLite mobile owner proof in the same
  read snapshot. Claim loss cannot be treated as a missing cache value.
- Add Rust `ClaimedRead`, required `OutputStore::get_block_output_claimed` and
  `ResourceStore::get_instance_kv_claimed`, plus `StepContext::get_state`.
  Native, encrypted and fault wrappers preserve missing-value and claim-loss
  distinctions. Custom Rust backends must implement the reads. Trusted unclaimed
  calls and HTTP/FFI signatures remain unchanged.

### Durable coordination ownership

- Authorize builtin instance queries and signal sends from a durable caller in
  storage. SQLite checks matching account/catalog/epoch proofs for scoped rows;
  legacy tenant/sub-tenant semantics remain unchanged across both native backends.
- Recheck ownership, optional running caller claim and target state in the signal
  insertion transaction. Retired accounts and stale executors cannot use an
  earlier successful read to enqueue. Reciprocal PostgreSQL signals lock rows in
  ID order. Unauthorized and missing targets remain indistinguishable.
- Add required Rust `InstanceStore::get_instance_for_caller` and
  `SignalStore::enqueue_signal_for_caller`. Custom backends must implement their
  atomic ownership policy; encrypted and fault wrappers preserve it. HTTP/FFI
  signatures and mobile's builtin allow-list are unchanged. This does not expose
  production scoped execution or complete the scoped SDK rollout.

### Durable native effect admission

- Keep native effect receipts prepared while callbacks are queued or checking
  their claims. Move durable dispatch to native admission so a callback cancelled
  before entry can retry through the real effect ledger. Preserve uncertain
  dispatch/host outcomes instead of silently clearing evidence.
- Add opaque single-use `EffectAdmission` and explicit deferred native-handler
  registration. Rust `StepContext` literal constructors must initialize the new
  `effect_admission` field to `None`; runtime adapters must admit supplied tokens
  before host entry. Ordinary handlers and mocks retain their guard behavior.
- Track native effects even when callbacks replace pure builtin names, and suppress
  native host entry during workflow dry-run. HTTP/FFI signatures are unchanged.

### Native callback claim admission

- Revalidate queued mobile native handlers against the original running instance,
  tenant and scheduler claim before entering host code. SQLite also checks the
  frozen scoped account epoch. Cancellation or timeout during verification cannot
  start a late host call; physical quarantine lasts until verification settles.
- Add required Rust `InstanceStore::verify_instance_claim`. Custom storage backends
  must implement this read-only entry check, including their durable owner fences;
  heartbeat is insufficient because it can retain ownership after completion.
  SQLite, Postgres, encrypted storage and fault-injecting storage implement it.
  HTTP and FFI callback signatures remain unchanged.

### Backend-owned embedded scheduler retries

- Qualify process-local deferred parent wakes and transient failure budgets by
  weak backend identity. Independent databases and storage decorators cannot
  consume, apply or clear each other's work when instance UUIDs collide.
- Retain wake generations across in-flight retry results, retry false CAS and
  initial storage failures, and keep closed backends out of bounded registries.
- Add owned Rust signal helpers and use them throughout scheduler, evaluator,
  built-in and step-failure paths. Borrowed helpers retain immediate processing
  without registering lifetime-free global retries. HTTP/FFI signatures remain
  unchanged; these registries remain process-local rather than durable journals.
- Fix the audit-persistence E2E fixture to await observed records and assert
  every observed entry ID survives server restart, replacing fixed sleeps and
  a length comparison that allowed losing entries.

### Owner-qualified mobile workflow storage

- Add internal account/catalog workflow mappings backed by the engine's normal
  sequence rows. Allocate local IDs and owner namespaces independently of
  publisher-supplied IDs; hash the original body before owner normalization.
- Fence installation, withdrawal and eviction by account epoch and current
  accepted manifest. Commit mappings and definitions together; keep immutable
  version/withdrawal evidence after deleting cached definitions.
- Retain and deprecate versions used by nonterminal instances. Withdrawals roll
  back completely on failure, and a newer accepted manifest can explicitly
  reauthorize the identical published definition without replacing live rows.
- This storage layer is internal. Scoped sync, execution/callback ownership,
  cross-reference validation, quotas and SDK handles remain under development.

### Durable manifest acceptance before workflow changes

- Commit a verified manifest's accepted version and original-body digest with
  its complete signing-key set before reconciliation or installation. Download
  failures/cancellation no longer permit an intermediate older signed document
  to restore withdrawn workflows or keys after restart.
- Keep acceptance separate from the applied cursor so the identical document
  can retry. Reject same-version content changes, bypass obsolete ETags during
  pending work, and refuse unsolicited 304 responses without an eligible cache.
- Fence evaluation metadata against the currently accepted document. Add the
  same atomic acceptance/evaluation operations to internal catalog storage;
  scoped sync/execution and public SDK handles remain under development.

### Atomic manifest signing-key authority

- Validate every key before replacing the root-authorized trust set in one
  transaction. A failed revocation or insert aborts sync before workflow changes
  and leaves the previous complete set intact.
- Verify downloaded workflows only with keys listed by the current signed
  manifest; historical cached keys cannot restore revoked authority. Reject
  empty/duplicate manifest key IDs before changing trust.
- Add internal catalog signing-key storage with atomic replacement, composite
  ownership and session-epoch checks. Scoped sync remains under development.

### Persistent mobile scope foundation

- Add internal account/catalog identities with immutable principal/source
  bindings, durable retirement epochs, and isolated atomic catalog metadata.
- Fence stale handles across independent SQLite pools and database reopen;
  retain legacy data without assigning it to a newly opened account.
- This is internal groundwork. Public scoped sync, workflow execution,
  signing-key ownership and SDK handles still require implementation.

### Owned manifest sync admission and atomic metadata

- Reject overlapping sync before token authorization or HTTP. Keep an owned
  run's admission until already-dispatched storage work settles after caller
  timeout/cancellation; stop network waits and subsequent mutation phases.
- Commit timestamp, validator, replay version and evaluation fingerprint in one
  SQLite transaction; retire old validators when a representation has no ETag.
- Reproduce stale-manifest replay-fence overwrite and injected-write partial
  commit, and add cancellation, WAL visibility, native backpressure and burst
  admission tests. No public SDK/FFI signature changes.
- Record the confirmed multi-account/multi-catalog scoped-runtime requirement
  and its unimplemented ownership, migration, SDK and verification gates.

### Manifest download credential scope

- Bind manifest bearer authorization to its normalized origin for sequence and
  detached-signature downloads, including retries. Retain authenticated
  same-origin and verified public/signed-URL cross-origin downloads.
- Keep redirects disabled and replace generic request headers with the specific
  conditional ETag header needed by manifest fetches.
- Reuse shared URL redaction for sync retry diagnostics so userinfo, query
  tokens, and fragments are removed. Add signed transport and compatibility
  regressions. No public SDK or FFI signature changes.

### Bounded manifest token callbacks

- Run manifest token getters on the blocking executor so operation timeout and
  shutdown can return while a non-cooperative host getter remains in flight.
- Share two physical callback slots with node refreshes. Retain admission
  through timeout and foreign destruction, skip abandoned queued work, and
  reject exhausted admission before host entry. Reject blank credentials and
  convert callback panic to a generic engine error before transport dispatch.
- Add callback lifetime, shared-capacity, queue, engine-retirement, and real
  transport-suppression regressions. No FFI signature changes.

### KMP manifest credential isolation

- Capture immutable per-sync credential IDs in Kotlin and Swift instead of a
  shared current token source. Overlapping syncs cannot borrow another account's
  credential or clear its callbacks during cleanup. Retire IDs after return,
  failure, or shutdown without closing caller-owned token sources.
- Require bridge protocol 3; reject protocol-1/2 adapters during open. Add
  controlled overlap, real two-thread concurrency, failure, late-callback,
  shutdown, anonymous-sync, and shared-source lifetime regressions.

### KMP token ownership and fetch lifetime

- Reserve native ownership before Kotlin's initial fetch and retire only that
  ticket on cancellation/failure, including cancellation while an FFI result
  returns to its dispatcher. Initial and refresh work share eight physical
  fetch slots; timeout/retirement cannot free a live non-cooperative fetch.
- Scope iOS node-token callbacks to immutable provider IDs and release sources
  with native ownership. The KMP Swift bridge protocol is now 3 and requires
  matching native artifacts/bindings. Qualify native Swift record names to fix
  collisions with Kotlin/Native exports.
- Add common, real JVM/native, and real Apple bridge compilation to Mobile CI.

### Reserved mobile token provider installation

- Add begin/complete/cancel installation tickets so async wrappers can reserve
  native credential ownership before fetching. Stale completion/cancellation
  cannot replace or retire a successor, replay cannot roll back a refreshed
  token, and cancellation cannot fall back to anonymous authorization.
- Use reservations in Swift across runtime-node aliases, synchronous provider
  replacement, cancellation, and shutdown. This API requires matching native
  headers/artifacts; the published 0.7.1 XCFramework is not the release vehicle
  for these unreleased methods. Other wrapper ports and release pins remain open.

### Swift asynchronous token fetch admission

- Bound unfinished Swift SDK token fetches to eight per process across initial
  fetches, refreshes, provider replacements, timeout, and caller cancellation.
  Exhausted admission fails without invoking or queuing another host fetch.
- Apply timeout validation, asynchronous deadline waiting, cancellation, blank
  token rejection, and late cache-publication fencing to the initial fetch.
  Release physical admission only after host work actually returns.

### Terminal mobile shutdown

- Retire native credential, handler, and listener ownership during shutdown to
  break idle engine retain cycles; fence late token publication and reject new
  operations and worker/delegation starts. Further requests through shared clients
  fail authorization locally without anonymous fallback after closure.
- Release foreign objects outside engine locks and synchronous-to-async bridges.
  Update handler registry and advertised names atomically so a rejected handler
  replacement preserves the previous configuration.
- Cancel queued listener invocations before entering host code and retain their
  physical admission through callback destruction. Running native calls retain
  ownership until they physically finish.

### Mobile runtime retirement

- Shut down the mobile executor without joining its threads when the last engine
  reference is released, including release from its own async task or blocking
  callback. This prevents destructor panics, self-deadlocks, and foreground
  stalls behind non-cooperative native callbacks. Running callbacks retain their
  resources until they return.

### Physical token refresh admission

- Bound unfinished Rust blocking token refresh calls to two per shared mobile
  credential across provider replacements, including retired calls and queued
  work, preserving executor headroom in the smallest mobile runtime. Refuse exhausted admission without queuing work or poisoning backoff.
- Retain capacity through provider destruction, timeout and cancellation; return
  it on physical completion, queued cancellation and unwinding. Nested async
  wrapper fetches that outlive native callbacks still require their own bounds.

### Credential readiness and initial publication

- Obtain an initial provider token before dispatching control-plane payloads;
  reject locally when initialization fails or is superseded, with no anonymous
  fallback for an installed provider. Keep successful initial refresh supported.
- Preserve usable initial publication after a failed concurrent refresh while
  allowing successful refresh publication to take precedence.
- Return typed `LeaseRequestError` from Rust `HttpLeaseClient` send/get/post_json
  methods; callers using `reqwest::Result` must migrate. Native bindings retain
  their existing signatures. Unavailable lease authorization is Rejected.

### Mobile credential provider ownership

- Atomically scope token snapshots, refresh publication, cancellation, and
  negative cache to provider installations; clear old bootstrap keys even when
  replacements start empty, and fence concurrent installation callbacks.
- Keep delayed 401 retries with their original authorization owner, including
  shared lease-client dispatch, while preserving same-provider token rotation.
- Separate installation refresh locks and retain physical-call admission through
  timeout and retained-provider reinstallation; cancel queued host callbacks.
- Retire foreign providers outside credential locks and redact AuthHeaders Debug.
- Cancel timed-out Swift async token fetches, prevent overlapping refreshes until
  physical completion, reject invalid timeout values, and fence late cache writes.

### Worker recovery evidence and authority

- Preserve mobile start/outcome evidence after rejected live/recovery settlements
  and legacy release fallback, including temporary authorization failures.
- Remove unproven seven-day claim deletion. Retain malformed/future outcome bytes
  with generic diagnostics and recover healthy records independently.
- Page recovery keys by control-plane/worker identity; avoid aggregating unrelated
  outcomes or skipping epochs when earlier pages are deleted.
- Treat gRPC permission denial as rejection rather than ownership loss. Stop
  owned work on denied renewal while preserving uncertain recovery evidence.

### Mobile worker generation admission

- Share task concurrency and in-flight accounting across restarted workers;
  fence duplicate/stale deliveries before capacity admission and cancel live
  predecessors before deferring newer lease generations.
- Bound surplus/recovery cleanup to eight requests across generations, serialize
  poll batches, and backpressure claiming while unstarted releases are pending.
- Preserve journal start/outcome evidence at capacity and on insertion failures
  instead of incorrectly releasing previously started work as unstarted.

### Remote runtime lease supervision

- Confirm task ownership before invoking core or mobile callbacks, preventing
  fast callbacks from executing stale completed or fenced deliveries.
- Share one conservative monotonic deadline across preparation, callback, output
  sealing, and result delivery. Renew concurrently, stop on unconfirmed expiry,
  and reject late acknowledgements without adding network latency to the grant.
- Preserve known mobile outcomes for journal recovery at expiry. Drop cancelled
  callbacks before cleanup I/O and quarantine native calls until physical return.

### Distributed HTTP worker contracts

- Keep hybrid executor credentials and payloads at the configured endpoint by
  disabling redirects through the shared outbound HTTP profile.
- Return claimed work before polling another handler, preserving leased batches
  through later handler failures and keeping round-robin admission.
- Retain poll-level leases on legacy task records while preserving explicit task
  grants. Ignore invalid zero/oversized fallback hints when scheduling heartbeats.
- Redact URL user information, query strings, and fragments in lease client Debug
  output. Cover optional email behavior in lean engine tests.

### Web component account ownership

- Add `auth-context` / `authContext` to custom elements and React wrappers. Reset
  models, drafts, theme, and pending operations when the account, authorization,
  endpoint, provider, or transport changes; preserve ordinary token rotation.
- Prevent late reads, saves, approvals, starts, and theme responses from updating
  a replacement account view or emitting the previous account's payloads.
- Cancel request waits promptly without cancelling shared token refreshes, and
  prevent aborted mutations from dispatching through custom transports.
- Isolate opaque theme credentials and bound page-wide theme retention to 128
  authorization contexts.

### Web embed credential isolation

- Isolate shared token refresh by engine, provider, application auth context, and
  initial authorization scope; reject tenant/customer changes during refresh.
- Bound provider context retention and recover from synchronous provider errors.
  Validate decoded token payload fields before using typed identity/scope data.
- Update affected Happy DOM and Vite test tooling. Run locked dependency audits,
  typecheck, lint, tests, and package builds for the embed SDK in CI.

### Mobile worker cancellation and background windows

- Keep remote timeout futures owned by the lease execution so losing the lease
  quarantines any still-running native callback immediately.
- Release background claim permission on cancellation and keep overlapping OS
  windows independent. A stopped worker releases late tasks without starting them.
- Retain native callback quarantine until physical completion instead of allowing
  concurrent retries after 15 minutes. Prolonged calls emit one diagnostic while
  unrelated handlers remain eligible for work.

### Mobile remote worker recovery

- Scope durable claim evidence to the control plane, worker runtime, task, and
  claim epoch. Old callbacks cannot overwrite or delete a newer lease's journal.
- Preserve start markers and outcomes on duplicate claim delivery. Share live
  reservations across worker restarts and recovery passes, and clean execution
  bookkeeping when a callback panics or its task is dropped.
- Upgrade existing mobile worker journals atomically without losing their
  recovery evidence. A failed upgrade retains the original table and records.

### Loop polling and scheduler fairness

- Polling loops persist their next deadline through resets, restarts and early
  wakes while independent parallel work retains the claim and continues.
- Ready race steps can resolve once composite controllers are blocked, including
  nested and wide deferred branches. Deferred visits do not consume the work
  budget; cancelled polling losers do not schedule a later wake.
- Iteration recovery and final settlement avoid unnecessary scheduler ticks.
  Explicit direct-helper recovery retains its existing single-pass behavior.
  Durable deadlines round up to native storage timestamp precision.

### Restore dry runs

- `restore --dry-run` inspects a consistent snapshot of existing targets and
  uses an empty in-memory catalog for missing SQLite targets. It neither
  creates a target directory/database nor migrates the original schema.
- PostgreSQL dry-run snapshots close on success and read failure before the
  command returns; normal restore still requires a fully migrated target.

### FCM response bounds

- OAuth and error responses are limited to 64 KiB before decoding, including
  chunked responses without a content length. Failed reads retry without
  classifying a partial body as a permanent device-token rejection.
- Successful message status acknowledges delivery without waiting for or
  buffering its unused response body.

### SQLite cancellation safety

- Admission, scheduler and queue claims, injection, deduplication, sub-tenant
  admission and guarded effect dispatch use tracked transaction guards.
  Cancelling an in-flight write rolls back its partial rows and releases its
  pooled connection instead of leaving an untracked transaction open.

### Composite write ownership

- Human-input acceptance, context updates, model predictions and reply delivery
  retain the scheduler's original claim. A stale gate cannot overwrite a
  replacement handler's context or consume its pending reply.
- Budget breach metadata and flat/tree delay markers retain the original claim;
  a stale evaluator cannot replace the current pause reason or delay deadline.
- Fast-path SLA failure commits its output and terminal state under the original
  claim. A stale evaluator cannot fail or escalate a replacement execution.
  Waiting sweeps retain their independent state-conditional behavior.
- Custom storage backends also implement `mark_signal_delivered_claimed` and
  `save_output_and_claimed_transition` atomically with the instance claim check.
  Signal delivery preserves the first acknowledgement timestamp and scopes the
  signal to its instance; SLA output errors roll back the terminal transition.
- Run initialization and flat/tree waiting-step timestamps retain the original
  execution claim. A stale scheduler cannot install a replacement's run identity
  or change its current step and timeout baseline. Flat-step execution receives
  the captured scheduler context through its nested write paths.
- Adopting an earlier sub-sequence child retains the original parent claim.
  Failed-child metadata, tree and sentinel cleanup, run reset and rescheduling
  commit together, including rollback on cancellation. Replayed bindings reuse
  the child; adopting a live child preserves its worker's execution claim.
- Sub-sequence spawning holds the original parent claim through child insertion.
  A stale worker cannot launch a new child or alter the replacement parent's
  node or output. Native backend tests verify recovery waits for child insertion.
- Loop and for-each iteration resets retain the original claim through output,
  effect-receipt and worker cleanup, metadata changes, and context updates.
  Saga rollback also rejects stale context and execution-tree writes.
- For-each collection and persisted-snapshot read failures preserve their
  original retry classification instead of completing an unprocessed loop or
  turning a transient storage outage into a permanent failure.
- Execution-tree creation, bulk node transitions, worker cancellation and core
  composite decisions can retain the evaluator's original claim through nested
  persistence helpers. A late router cannot append its stale branch decision
  or settle a replacement execution's node after ownership changes.
- Router output-read failures remain retryable instead of being converted into
  an empty input map and permanently memoizing the default branch.
- Custom storage backends implement claim-aware node batches, context CAS/merge,
  output and effect-receipt cleanup, child creation and adoption, run initialization, metadata merges, and worker cancellation. Context CAS distinguishes claim loss (`None`) from
  ordinary contention (`Some(false)`); cancellation keeps its audit events in
  the same transaction. Native and encrypted backends implement these contracts.

### PostgreSQL backup consistency

- Logical PostgreSQL backups keep one read-only repeatable-read view across all
  catalogs and instance data. A lost snapshot session fails backup instead of
  silently mixing records from different commits. Normal server pools retain
  their existing timeouts and connection recycling.

### Builtin state ownership

- Ordinary claimed `set_state`, `merge_state`, and `delete_state` steps check
  their original execution claim atomically with each state mutation. A late
  builtin cannot overwrite or delete a replacement execution's KV values.
- Rust `StepContext` constructors now supply `claim_token`; independent
  lifecycle hooks, direct calls, and remote scratch stores use `None`.
  Custom handlers can use `StepContext::set_state` and `delete_state` for
  the same protection. Storage backends implement `delete_instance_kv_claimed`.
  Handle `StepError::ClaimLost` as ownership loss, without failure or fallback.

### Evaluation progress and deferrals

- Delayed or retrying leaves no longer postpone ready parallel branches or a
  sibling's next step. Park only after runnable work settles, at the earliest
  remaining leaf deadline; cancelled race losers cannot schedule stale wakes.
- Reaching the evaluation work budget leaves runnable instances scheduled for
  another tick. Passes that only discover deferred leaves do not repeatedly
  consume the budget and starve ready work in wide nested trees.

### Parallel step deferrals

- Parallel leaves retain their execution claim until both results are durable.
  Delay, circuit-breaker, and retry deferrals schedule the instance after the
  batch settles. Per-step retry deadlines preserve backoff when a sibling
  needs an earlier wake-up.

### Runtime claim metadata

- Storage reads and claims retain `TaskInstance::claimed_at` separately from
  context/heartbeat timestamps. Repeated public evaluator calls, loops and
  self-modification no longer mistake a context update for claim loss.
- Rust `TaskInstance` literals now initialize `claimed_at: None`; native storage
  supplies the actual timestamp. This runtime field is excluded from JSON, so
  API and backup documents retain their existing shape. Explicit drivers can
  use the public `evaluate_with_claim_token` API with their original token.

### Externalized output history

- Each step execution stores its externalized payload under a distinct output
  reference. Repeated blocks and retries no longer overwrite the payload of
  earlier output rows. Existing references remain readable.

### Step results after claim recovery

- Late handlers cannot replace a newer execution's outputs, cached results,
  externalized payloads, or step-node state/timestamps. Ownership is checked
  in the write transaction, including a PostgreSQL instance-row lock.
- Claim loss stops the stale run before failure, retry-marker, or node-failure
  fallback. Transient storage failures remain eligible for retry.
- Custom Rust storage backends must implement the four atomic claimed-write
  methods. `StepExecParams` now carries `claim_token`: use the original lease
  for scheduler dispatch and `None` for explicitly unclaimed step execution.

### Embedded engine shutdown

- Concurrent `Engine::shutdown` callers wait for the same scheduler drain.
  Cancelling one shutdown caller preserves the join handle so a later caller
  can still wait for graceful completion.

### Webhook redelivery

- Reject manual redelivery of pending or in-flight outbox rows with HTTP 409.
  These rows remain owned by the scheduler; the API cannot send a duplicate
  and delete an active claim. Parked deliveries remain eligible for redelivery.

### Webhook ownership

- Durable delivery history and API redelivery use the owning backend and
  webhook configuration. API-only servers can sign redeliveries before any
  scheduler starts; previews follow the payload's actual signing policy.
- Rust integrations constructing `orch8_api::AppState` must provide
  `webhook_config`. Use `redeliver_with_config` for scoped manual delivery.
  The legacy process-wide `emit` / `redeliver` functions require explicit
  `init_outbox` setup. Their caller cancels and drains legacy tasks with
  `wait_for_webhook_tasks`; engine shutdown drains its own durable outbox.

### Security: embed sequence sandbox (EM-01)

- **Sequences authored through the embedded builder are now sandboxed.** An
  end customer holding `builder:edit` + `runs:start` could previously write a
  sequence with `http_request` + `credentials://<any tenant credential>`,
  `llm_call` on the tenant's key, or `query_instance` / `send_signal` /
  `sub_sequence` against other sub-tenants, and run it with the tenant's
  authority. Sequences _owned by a sub-tenant_ (`sequence.sub_tenant` set, as
  stamped by `PUT /embed/sequences/{name}` or `X-Sub-Tenant` creates) are now
  confined, at write time (`PUT` answers **422** naming the offending block)
  and again at execution time (so sequences already stored are safe too, and so
  is a `credentials://` value a template mints at run time; the step fails
  without dispatching):
  - **Handler allowlist.** Default: `noop`, `log`, `sleep`, `fail`, `assert`,
    `human_review` (without `notify_url` / `notify_headers`), `set_state`,
    `get_state`, `delete_state`, `merge_state`, `transform`. Covers every
    handler a step can dispatch: `handler`, `fallback_handler`,
    `on_deadline_breach`, `wait_for_input.escalation_handler`, `compensation`,
    `on_failure` / `on_cancel` hooks and interceptors. Custom worker handlers
    are outside the default; add them with `[embed] sandbox_handlers`
    (comma-separated; env `ORCH8_EMBED_SANDBOX_HANDLERS`; a non-empty value
    **replaces** the default). The embedded builder only offers allowed
    handlers.
  - **No credentials.** `credentials://` references are rejected in
    sub-tenant-owned sequences and never resolved for their runs. There is no
    per-sub-tenant credential model, so sub-tenant sequences get none; keep
    credentialed work in vendor-authored (tenant-level or gallery) sequences.
    `wait_for_input.auto_decide` is also refused.
  - **`sub_sequence`** from a sub-tenant-owned run may only start sequences
    owned by the same sub-tenant (a denied target reads "not found"); `PUT`
    additionally rejects targets that already exist under the vendor or
    another sub-tenant.
  - **By-id instance access.** `query_instance` and `send_signal` from any run
    that belongs to a sub-tenant are limited to instances of that same
    sub-tenant (previously: same tenant). Denials look like "not found".
  - Vendor-authored (tenant-level) sequences, including gallery templates, are
    not restricted.
  - Upgrade note: sub-tenant sequences that already use handlers outside the
    allowlist, or `credentials://`, will now fail their step at run time
    ("embed sandbox: ..."); widen `sandbox_handlers` for handlers you trust, or
    move that logic into a vendor-authored sequence the sub-tenant starts.

### Embed surface hardening

- **Breaking: embed tokens without a `sequences` allowlist no longer reach
  tenant-level sequences.** `sequences: null`/`[]` used to mean every
  tenant-level sequence (so a token could run internal/admin sequences). It now
  grants only the sub-tenant's own sequences and the read-only gallery. Opt in
  with `["name"]` (namespace `default`), `["namespace/name"]` or `["*"]`; entries
  match namespace and name together. Gallery templates are never runnable.
- **`GET /embed/sequences` is filtered in SQL** (latest version per name; own,
  gallery and allowlisted only), so a sub-tenant with many versions can no
  longer push everyone else's sequences and the gallery past a 1000-row scan.
  Redacted tenant-level definitions are an allow-list projection (block types,
  ids, handler names, nesting) instead of only blanking `params`.
- **Builder caps**: `[embed] max_sequences_per_sub_tenant` (200),
  `max_versions_per_sequence` (100; `429 sub_tenant_quota_exceeded`), and a 1 MiB
  body limit on `PUT /embed/sequences/{name}` (413).
- **Per-sub-tenant protection**: token-bucket limiter on `/embed/*`
  (`rate_limit_per_sec` 20, `rate_limit_burst` 60), and default run caps for
  sub-tenants without an explicit limits row (`default_max_concurrent_per_sub_tenant`
  100, `default_max_executions_per_month_per_sub_tenant` 100000; `0` disables).
- **Revocation**: `POST /embed/tokens/{jti}/revoke` and
  `POST /sub-tenants/{sub}/suspend|resume` (Operator). `POST /embed/tokens` now
  returns `token_id`. Postgres migrations 115 (tables) and 116 (index).
- `POST /embed/runs` idempotency keys are scoped per sub-tenant (max 128 bytes);
  `list_runs`/`list_approvals` no longer return short pages when hidden runs are
  interleaved; soft license enforcement never awaits the database on the request
  path; `X-Orch8-Sub-Tenant` is rejected with 400 on routes that do not honour
  it; a startup warning is logged for `[embed] allowed_origins = "*"`.

### Review round 2: API-driven cancel

- **Operator cancels now run saga compensation and `on_cancel` hooks.**
  `PATCH /instances/{id}/state` (and gRPC `UpdateState`) to `cancelled`,
  `PATCH /instances/bulk/state` (and gRPC `BulkUpdateState`) to `cancelled`,
  and `DELETE /jobs/{id}` used to flip the state column directly, skipping the
  instance's own saga compensations and `on_cancel` hooks and leaving its
  worker tasks claimable. They now enqueue a durable `cancel` signal through
  one helper (`orch8_storage::lifecycle::request_cancel`) that the scheduler's
  existing cancel path applies off the request: compensations run LIFO, the
  hook runs on the bounded hook pool, worker tasks are purged and a waiting
  sub-sequence parent is woken. Repeated requests are no-ops while one is
  pending; a request for an already-terminal instance is rejected as before
  (400 from the transition pre-check, 409 if it finishes in the race window).
  **Behaviour change:** the call returns before the transition, so the
  instance reads its old state until the next scheduling pass (milliseconds to
  one tick); `DELETE /jobs/{id}` is always **202** now (was **200** for jobs
  that had not started); the bulk `count` is the number of instances with a
  cancel now pending.
- **Unscoped cancel of a claimed instance now compensates and fires
  `on_cancel`.** A cancel signal consumed while the instance was claimed
  (`process_pending_signals`) used to skip both; the signal sweep also now wakes
  a waiting sub-sequence parent.
- **Bounded admission count (L4-06).** `create_instance_admitted` /
  `create_instances_batch_admitted` count at most `limit` (+1) active rows
  under the tenant advisory lock instead of every active row. No counter
  table: measured 78 ms single-threaded at 700k active rows for one tenant,
  1.5 ms capped at 10k, ~3 ms for a typical 20k-row tenant. The backlog gauge
  (L4-04) was measured at 0.7 s (parallel) / 1.2 s (single worker) per
  15 s per node at 2M instances / 350k pending tasks, and a counter table
  would put a contended row on every enqueue and claim, so it is left as is.

### Delta review fixes

- **Instance retention no longer stalls behind blocked rows (D-01).** The
  candidate scan skips parents that still have any child row (children are
  purged first, the parent on a later pass), and a pass scans past instances
  whose artifact delete keeps failing instead of retrying the same head rows.
- **Bounded parked-webhook and delivery-attempt pruning (D-02).** Both
  deletes run in capped batches (40 x 5000 rows, 20 s budget per call) and
  continue on the next tick instead of one unbounded `DELETE` that outlived
  `statement_timeout`. New migration `111_webhook_outbox_parked_index`
  (partial index on parked rows; pre-create `CONCURRENTLY` on large installs,
  see its header).
- **OAuth2 refresh back-off (D-03).** Updating a credential through the API
  (`update` / `update_cas`) clears its failure count and refresh hold, so a
  re-authorised credential refreshes at once. Transport errors, 5xx, 408/425/429
  and storage errors hold a credential for at most 15 minutes; only 4xx
  rejections (`invalid_grant`, ...) and bad configuration escalate towards 6 h.
- **Readiness no longer flaps under a slow database (D-04).** The readiness
  floor is now `max(10 x tick_interval, 90 s)` (was 30 s) and the tick
  heartbeat is also stamped between the claim and each sweep phase.
- **Bounded cancel/escalation hooks (D-05).** One hook pool per tick loop:
  16 concurrent overall, 4 per tenant, 1024 queued or running; overflow is
  dropped and counted in `orch8_hooks_dropped_total`. Shutdown waits up to
  the grace period for in-flight hooks, then aborts them.
- **Over-cap `sleep` steps keep working (D-06).** A persisted `sleep` step with
  `duration_ms` above 60 s is parked durably for that duration (like `delay`)
  instead of failing permanently. The lint warning stays.

### Operations: reload and rotation

- **KMS credentials rotate without a restart (L5-04).**
  `ORCH8_BYOK_KMS_CREDENTIALS_FILE` points at a JSON
  (`access_key_id`, `secret_access_key`, `session_token`) or `AWS_*=` file
  that is re-read whenever it changes; a half-written file keeps the last
  good credentials. The `AWS_*` env vars remain a boot-time snapshot.
- **gRPC TLS material reloads (L5-14).** New `api.grpc_tls_reload_interval_secs`
  (`ORCH8_GRPC_TLS_RELOAD_INTERVAL_SECS`, default 30, 0 disables). Changed,
  valid cert/key/client-CA files are served to new connections without a
  restart (existing connections drain on the old certificate); malformed
  rotations are ignored. `SIGHUP` forces an immediate check.
- **Dual-secret rotation for signed tokens (L5-20).** New
  `[embed] token_secret_previous` (`ORCH8_EMBED_TOKEN_SECRET_PREVIOUS`) and
  `ORCH8_BROWSER_SESSION_SECRET_PREVIOUS` (comma-separated) keep verifying
  tokens signed with a retired secret; tokens are always minted with the
  current one.
- **A reaped node re-registers (L2-16).** A node the stale-node reaper marked
  `stopped` becomes `active` again on its next heartbeat (a gracefully
  deregistered node stays stopped).
- **Lease expiry uses the database clock on Postgres (L2-09).** Trigger poll
  leases, cron claims and OAuth refresh claims no longer
  compare against the node's wall clock, so a skewed node cannot steal or
  outlive a lease.
- **Behaviour change: a purged remote federation run fails the call (L5-13).**
  When a peer answers `unknown` to a status poll for a run it already
  started, the call fails instead of starting the remote run again (which
  repeated its side effects).
- **Bounded backlog metric cardinality (L1-17).** `orch8_queue_depth` and
  `orch8_placement_unsatisfied` publish at most 500 / 200 series; label
  values are truncated to 64 bytes and the tail folds into
  `capability="other"`.

### Long-run storage and state safety

- **Instance lease fencing (L6-01).** The scheduler's instance heartbeat is
  now fenced on a per-claim token (`task_instances.claimed_at`, migration
  100). A node that stalled past the stale threshold and lost its claim to
  the reaper / another node stops starting steps instead of running the
  instance alongside the new owner.
- **Worker completions no longer undo a cancel (I-C02).** The flat-path
  worker completion transitions are CAS-guarded like the tree path.
- **Behaviour change: `POST /sequences/{name}/unpublish {"delete": true}`
  returns `409 Conflict`** (with the active-instance count) while any version
  still has a scheduled/running/paused/waiting instance, instead of
  cascade-deleting them. `delete_sequence` in storage refuses the same way,
  so no caller can delete live instances. On mobile, a manifest version bump
  installs the new version alongside one that in-flight instances still run.
- **Retention.** The instance-retention sweep drains its backlog in
  200-instance transactions (60 s budget per tick), deletes the instances'
  artifact blobs, never deletes a child a live parent still needs, and also
  removes the continuity scope, effect receipts, worker-task attempt events
  and event waits of purged instances. A new bounded sweep prunes
  `worker_task_attempt_events` (90 d), consumed/expired `event_inbox` rows
  (30 d), `sub_tenant_executions` (400 d), mobile error telemetry (90 d),
  settled mobile status/approvals (30 d), silent stopped `cluster_nodes`
  (7 d) and stale `worker_registrations` (7 d). The mobile embed deletes
  terminal instances after 30 days. SQLite files are created with
  `auto_vacuum=INCREMENTAL` and a 64 MiB `journal_size_limit`, and the GC
  returns free pages (existing files need a one-off `VACUUM` to switch).
- **Indexes for large tables (migrations 100–106).** Scheduler claim index
  matching `NULLS FIRST`, FK-child indexes that keep instance deletes from
  seq-scanning `signal_inbox` / `emit_event_dedupe` / `usage_events`, GC,
  worker-task reaper/tenant-poll, list, outbox and retention indexes, plus
  `task_instances` fillfactor/autovacuum settings. Large installs should
  pre-create the indexes with the `CREATE INDEX CONCURRENTLY` statements in
  each migration's header (or run `orch8 migrate`) before upgrading.

### Hybrid: remote executors with no database

See [docs/HYBRID.md](docs/HYBRID.md).

- **Join-token routing fields** (backward compatible, still `o8x1`): optional
  `api_url` (REST base for the HTTP fallback when gRPC is on another port) and
  `headers` (routing headers such as `fly-force-instance-id`, sent on every
  gRPC call and REST request, stored as `[node] managed_control_headers`).
  Lets executors reach engines behind a shared, header-routed load balancer
  (Orch8 Cloud's managed engines). Older tokens parse unchanged; older
  executors ignore the new fields.

- **Remote executor mode**: an `executor` joined with a join token
  (`ORCH8_JOIN_TOKEN`, `orch8 executor join --run`) and no `database.url`
  needs nothing else — no database, API key or encryption key. It dials out
  to the managed engine, advertises a per-replica runtime (handlers, token and
  `[node]` labels, region, local credential ids), claims leased tasks over the
  gRPC worker stream (HTTP polling fallback, `ORCH8_EXECUTOR_TRANSPORT`), runs
  remote-executable built-ins locally, heartbeats, settles with `claim_epoch`,
  and on SIGTERM or a managed `drain` withdraws, finishes in-flight work within
  `ORCH8_EXECUTOR_DRAIN_TIMEOUT_SECS`, and releases the rest. New `[executor]`
  config section.
- **Executor-local credentials**: the engine no longer resolves
  `credentials://` references of hard-placed steps (region/labels/residency);
  tasks keep the reference and require the credential id as a runtime fact.
  Executors resolve it from `ORCH8_CREDENTIAL_<id>` or `ORCH8_CREDENTIALS_DIR`.
  **Behavior change** for external workers that claim hard-placed steps: they
  now receive the reference instead of the value.
- **Placement on built-ins**: `http_request`, `llm_call`, `tool_call`,
  `email`, `notify`, `transform`, `assert`, `log`, `sleep`, `noop` and `fail`
  may be placed; built-ins that manipulate engine state still run on the
  engine and now ignore sequence placement and policies instead of waiting
  for a worker that never comes.
- **BYOK on executors**: with `ORCH8_BYOK_*` configured, an executor seals
  output fields over `ORCH8_EXECUTOR_EXTERNALIZE_BYTES` into the customer
  bucket, reports references only, and opens them for later placed steps.
- **SSRF allow-list**: `ORCH8_ALLOWED_INTERNAL_CIDRS` lets outbound handlers
  reach listed internal networks without `ORCH8_ALLOW_INTERNAL_URLS`.
- API keys with the `worker` capability may `POST /runtimes/register`.
- `orch8_engine::remote_worker` holds the lease-protocol client shared by the
  mobile runtime node and the executor; `orch8_grpc::worker_client` is the
  worker-stream client.
- Helm `mode=executor` renders a DB-less executor (join token, optional
  `hybrid.credentials`, `hybrid.caCert`, `hybrid.allowedInternalCidrs`) and
  fails if a database is configured; the Compose example drops Postgres.

### Embedded: sub-tenants, embed tokens, rollouts, licensing

See [docs/EMBEDDED.md](docs/EMBEDDED.md).

- **Sub-tenants**: `X-Orch8-Sub-Tenant` (or `sub_tenant` in the body) scopes
  instances and sequences to a vendor's end customer; instances carry a
  nullable `sub_tenant` (children and forks inherit it) and `GET /instances`
  filters with `?sub_tenant=`. Migration `097_sub_tenants` adds the column,
  caps, an append-only execution ledger, embed themes and release targets
  (SQLite reconciles the same shape, schema version 50, together with placement and federation).
- **Pooled limits**: `GET|PUT /sub-tenants/{sub}/limits`
  (`max_executions_per_month`, `max_concurrent`) are enforced atomically
  inside the tenant's plan pool; violations are `429` with the new error code
  `sub_tenant_quota_exceeded`.
- **Metering**: `GET /usage/sub-tenants?from=&to=` reports per-sub-tenant
  executions started/completed, steps and last activity, plus
  `active_sub_tenants` (the Embedded billing number). Started executions come
  from a ledger that survives instance pruning.
- **Scoped embed tokens**: `POST /embed/tokens` mints `o8e1.` HMAC tokens
  (≤ 1 h, one tenant + sub-tenant, scopes `runs:read`, `runs:start`,
  `approvals:resolve`, `sequences:read`, `builder:edit`, optional sequence
  allowlist). New embed routes: runs (list/detail/start), approvals
  (list/resolve), sequences (list/read/builder write, gallery templates) and
  theme. They return no context or metadata and only the step outputs a
  sequence opts into via `embed.visible_outputs`. Missing scopes are `403
embed_scope_denied`. Routes are 404 until `[embed] token_secret` /
  `ORCH8_EMBED_TOKEN_SECRET` is set; `[embed] allowed_origins` grants CORS on
  the embed routes only.
- **Theme**: `PUT /embed/theme` stores `css_vars`, `logo_url` and
  `hide_badge`. Values are validated against CSS injection, and `hide_badge`
  takes effect only with a `white_label` license.
- **Staged rollouts per sub-tenant**: releases accept
  `target: { sub_tenants, percentage }` (also `PUT /releases/{id}/target`).
  Sub-tenant instances are routed by listed sub-tenant or by a stable
  per-sub-tenant bucket; tenant-level instances stay on the baseline until
  promotion.
- **License keys**: `[license] key` / `ORCH8_LICENSE_KEY` (`o8l1.`, ed25519,
  verified offline) and `GET /license`. Enforcement is soft only: more than 3
  active sub-tenants without a `sub_tenants` license adds
  `X-Orch8-License: unlicensed` (or `over_limit` above `max_sub_tenants`) and
  a warning logged at most once an hour. Executions are never blocked. The
  compiled-in verification key is a placeholder until the production key is
  rotated in.

### Hybrid executors, drills, receipts, migration

See [docs/HYBRID.md](docs/HYBRID.md) and [docs/MIGRATING_TO_CLOUD.md](docs/MIGRATING_TO_CLOUD.md).

- **Executor join tokens**: `orch8 executor join <token>` writes an
  `executor` `orch8.toml` (managed-control fields, `[node] labels`, `region`;
  mode 0600) from a cloud-issued `o8x1.` token, optionally `--run`;
  `orch8-server` accepts the same token as `ORCH8_JOIN_TOKEN`. The managed
  control session now advertises the configured region.
- **Helm `mode: executor`** renders a hybrid executor that takes its join
  token from a Secret; `cloudObservability.*` values wire run-metadata
  export. New Compose example: `deploy/hybrid-executor/`.
- **`orch8 drill kill-executor`**: SIGKILLs one of two executor processes
  mid-flight, measures detection and time to recovery, reconciles ambiguous
  receipts against a provider log, and fails unless no effect was recorded
  twice, no redelivery was silent, and every instance completed.
- **Signed effect-receipt export** (at-most-once dispatch evidence, not an
  exactly-once claim): `GET /instances/{id}/receipts/export`,
  `GET /receipts/export?from=&to=`, `GET /receipts/signing-key`, and
  `orch8 receipts export|verify|signing-key`. Bundles are JSON Lines signed
  with the engine's continuity Ed25519 key.
- **`orch8 migrate --to <url> --source <sqlite>`** moves sequences and
  in-flight instances (tree, outputs, receipts, pending signals) from an
  embedded engine to a remote one via the new idempotent
  `POST /migrations/import`, fencing the source with the continuity
  ownership record. Busy instances are refused unless `--wait-for-idle`.
  `orch8 migrate --database-url` is unchanged.
- **`orch8 generate --pieces-from <catalog>`** restricts generated steps to a
  vendor catalog of handlers / Activepieces actions and repairs or rejects
  anything outside it.
- **`[cloud_observability]`**: bounded, non-blocking export of instance
  state transitions (metadata only) to `{endpoint}/api/ingest/v1/runs`, at
  most 500 events per batch, exponential backoff, drop-oldest.

### Importers: Step Functions, Temporal, Inngest, BullMQ

See [docs/MIGRATION_GUIDES.md](docs/MIGRATION_GUIDES.md).

- `orch8 import stepfunctions` translates ASL state machines structurally
  (Task/Choice/Parallel/Map/Wait/Pass/Fail, Retry/Catch, polling loops,
  JSONPath data flow).
- `orch8 import temporal|inngest|bullmq` statically extracts a sequence
  skeleton from TypeScript sources; the report's new `unmapped` section lists
  every untranslated construct with `file:line`.

### Durable functions in Node and Python

- `@orch8/engine-native` and `orch8-engine-native` expose an in-process,
  SQLite-backed durable engine (`Engine.open(path)`, handlers, deploy/start/run)
  that survives process restarts. `orch8::EngineBuilder::stale_instance_threshold`
  lets a single-owner embedder recover interrupted instances on startup.

### WASM sandbox for end-user steps

See [docs/WASM_USER_STEPS.md](docs/WASM_USER_STEPS.md).

- **Wall-clock limit**: WASM plugin calls are interrupted after
  `ORCH8_WASM_TIMEOUT_MS` (default 2000) by an epoch ticker; previously the
  epoch deadline was never armed and only fuel bounded a call.
- **Configurable limits**: `ORCH8_WASM_FUEL`, `ORCH8_WASM_MAX_MEMORY_BYTES`,
  `ORCH8_WASM_MAX_MODULE_BYTES` and the new `ORCH8_WASM_MAX_OUTPUT_BYTES`
  (default 4 MiB); zero or unparsable values fall back to the default.
- **No host imports**: a module that declares any import (WASI or otherwise)
  is refused with a clear error before instantiation.
- **Limit errors are classified**: memory/table-cap denials report
  `memory limit exceeded`; every guest trap is now a permanent step error
  (previously non-fuel traps were retried).
- `validate_module_bytes` checks an uploaded module (size, magic, imports,
  ABI exports, initial memory) without running it.

### Placement: residency, labels, affinity, lanes, budgets

See [docs/PLACEMENT.md](docs/PLACEMENT.md). Everything compiles into the
existing capability requirements (`$runtime`) and claim predicate; there is no
second scheduler.

- **Data residency**: step/sequence `placement.residency` (and tenant policy
  `require.residency`) only lets runtimes advertising `residency=<zone>` claim.
  Placed work is never handed to a non-matching or capability-less runtime;
  when nothing matches, the task waits and the instance shows
  `metadata.placement.status = "placement_unsatisfied"`, an audit event,
  `orch8_placement_unsatisfied_total`, and diagnosis `PLACEMENT_UNSATISFIED`
  (`ORCH8-D021`).
- **Capability labels and placement policies**: runtimes advertise
  `capabilities.labels`; steps and sequences take
  `placement: {region, labels, residency, affinity, priority_lane}`, validated
  at sequence create (conflicts with the sequence placement, `priority_lane`
  on a step, and hard placement on built-in handlers are rejected). New
  `GET|PUT /placement/policies` holds per-tenant policies
  (`match {sequence, handler, tag}` → `require` hard facts, `prefer` soft
  labels). Hard-placed steps always go to the worker queue.
- **Sticky affinity**: `placement.affinity: "instance"` prefers the runtime
  that completed the instance's previous worker step for `affinity_wait_ms`
  (default 15 s), then falls back to any eligible runtime. Legacy polls
  honour the window in SQL.
- **Priority lanes**: `premium`/`standard`/`batch` map onto instance priority
  (and so cooperative preemption). `POST /instances` accepts `priority_lane`;
  otherwise the sequence's `placement.priority_lane`, then the plan's
  `default_priority_lane` (entitlements) apply. `priority` in the create body
  is now optional.
- **Global rate budgets**: durable token buckets per `(tenant, key)`
  (`rate_budgets` table, migration 098) shared by every node, managed with
  `GET /rate-budgets` and `PUT|DELETE /rate-budgets/{key}`. Steps declaring
  `"rate_budget": "<key>"` are deferred (never failed) while the bucket is
  empty (`orch8_rate_budget_deferred_total`).
- **Autoscaling metrics**: `orch8_queue_depth{capability,region,priority_lane}`
  and `orch8_placement_unsatisfied{capability,region}` publish the pending
  worker backlog every 15 s; a KEDA `ScaledObject` example is in
  `deploy/keda/scaledobject.yaml`. The unlabeled `orch8_queue_depth` series is
  unchanged.
- **Trace propagation**: worker tasks carry a W3C `traceparent` in
  `context.runtime.traceparent` (the dispatch span when OTLP export is on,
  else a deterministic per-instance context); completions accept
  `traceparent` (HTTP header/body, gRPC metadata) and parent the
  `orch8.worker_task.complete` span on it.
- gRPC worker sessions that negotiated `runtime_capabilities` now claim
  through the capability predicate, so they receive placed work.

### Federation transport, BYOK externalization, region failover

See [docs/FEDERATION.md](docs/FEDERATION.md) and [docs/FAILOVER.md](docs/FAILOVER.md).
All three are opt-in; nothing changes for deployments that do not configure them.

- **Cross-organization federation**: an explicit HTTPS transport for the
  existing signed federation envelopes. Adds a per-tenant trust registry
  (`GET|POST /api/v1/federation/peers`, `GET|PUT|DELETE /api/v1/federation/peers/{peer_id}`;
  writes require the root key), `GET /api/v1/federation/identity`, and
  `GET /api/v1/federation/calls/{call_id}`. The new signature-authenticated
  inbound route `POST /api/v1/federation/inbound` sits outside API-key auth
  and is also mounted on `gateway` nodes. Access requires mutual sequence
  allowlists (plus an optional inbound handler allowlist). Only declared
  input fields and declared block outputs cross the boundary. Idempotency
  comes from the instance idempotency key and the existing
  `federation_receipts`.
- **`federate` step handler**: runs a sequence at a peer, parks on
  `wait_for_input`, and resumes with the peer's declared outputs through the
  `human_input:<block>` resume signal that `wait_for_event` also uses. A
  background federation poller owns all network I/O, retrying with bounded
  backoff. Lint warns when `wait_for_input` is missing.
- **Cross-cluster child workflows**: peers with `relationship: "cluster"`
  (same organization) may disclose `"*"` and link the child to its parent.
  Cancelling or failing the parent propagates a signed `cancel` to the child.
- **BYOK externalization**: `ORCH8_BYOK_*` sends every externalized payload to
  a customer-owned S3-compatible bucket under AES-256-GCM envelope encryption.
  DEKs are wrapped by AWS KMS (SigV4-signed, no AWS SDK added) or by a static
  key provider. The database then stores only `{"_o8vault": …}` references,
  and nodes without the vault see those references and nothing else. Requires
  `ORCH8_ENCRYPTION_KEY`.
- **Active-passive multi-region failover**: `ORCH8_FAILOVER_REGION` keeps
  standby nodes out of the scheduler until their region holds the
  database-resident region fence. Active nodes fence themselves (and fail
  closed) when the fence moves. `orch8 failover status|promote` performs
  epoch-CAS promotion directly against a database. Data replication remains
  the operator's PostgreSQL responsibility.
- **Migration** `099_federation_transport.sql` adds the `federation_peers`,
  `federation_calls` and `region_fence` tables (the SQLite schema adds them too).

### Distributed execution (runtime nodes)

See [docs/DISTRIBUTED_RUNTIMES.md](docs/DISTRIBUTED_RUNTIMES.md).

- **Lease expiry never duplicates side effects**: worker tasks store the
  dispatch-time `effect_id`, `continuity_epoch`, and a per-claim `lease_secs`
  (browser 30 s, mobile 120 s). The engine reaper requeues pure tasks but moves
  a side-effecting task's receipt to `unknown` and applies the retry policy;
  timed-out tasks now advance the instance (previously they dangled) and settle
  their receipt (`abandoned` when never claimed). Receipts are settled by the
  stored id, so settlement no longer misses after a handoff. The legacy storage
  reaper skips ambiguous effects and honours per-task leases.
- **Handoff fencing**: worker complete/fail/heartbeat/release/artifact calls
  (HTTP and gRPC) are fenced on the continuity owner epoch as well as
  `claim_epoch`; capsule export is refused while worker tasks are open; the
  scheduler never advances an instance whose execution is transferring or was
  handed to another runtime.
- **Push dispatch is an id-only wake-up** (`{task_id, runtime_id, reason}`); no
  params or context leave the server without a lease.
- **Browsers never receive secrets**: credential-bearing tasks are unclaimable
  by browser runtimes, browser-placed credential steps fail at dispatch, and
  browser claimants get a filtered, redacted context.
- **Placement**: `$runtime.runtime_kinds`, `$runtime.runtime_id` (per-node
  mailbox), `$runtime.policy`/`classification`; placed steps dispatch remotely
  even when the handler is local; placement is validated and locality is
  evaluated at dispatch with a recorded placement decision, and re-evaluated at
  claim.
- **New endpoints**: `POST /workers/tasks/{id}/release` (voluntary give-back)
  and `POST /runtimes/browser-sessions` (short-lived, scoped browser tokens:
  bound kind/runtime_id/handler allowlist, lease protocol only). Polls reject
  identities that conflict with the credential binding. Browser outputs are
  size-bounded (`ORCH8_BROWSER_OUTPUT_MAX_BYTES`, default 1 MiB) and remote
  outputs record provenance. CORS preflights are cacheable (2 h).
- **Device-mesh delegation** (Feature 29): a claimed delegation with a
  server-hosted parent becomes a mailbox task for the destination runtime whose
  result is integrated into the parent (`context.data.delegations.<id>`).
- **Delegation from phone-local parents** (Feature 29): a workflow running on
  the phone's own engine delegates a step placed off the phone
  (`$runtime.runtime_id` of another node, or `runtime_kinds` without
  `mobile`) through the server mailbox, parks, and resumes exactly once with
  the result — handler `orch8.delegation` delegates the server-side
  sub-sequence `params.sequence_id` with `params.input`; any other handler
  delegates just that step (as a published one-step sequence). The mobile SDK
  adds `startDelegation` / `stopDelegation`, the explicit `delegate` +
  `delegationStatus` / `listDelegations` / `delegationStats` API, and a
  crash-safe local journal (`mobile_delegations`); the resume is fenced on
  the parent's owner epoch and the local claim, and commits the local effect
  receipt once. Server side: `POST /continuity/executions` accepts
  `hosted_by_runtime: true` (idempotent per owner), a claim for a
  runtime-hosted parent anchors its mailbox task on a delegation proxy
  (instance id = delegation id, terminal once the outcome is integrated), and
  the new `GET /continuity/delegations/{id}` returns the outcome and the
  parent's current owner/epoch. The runtime polls it (no sync-command
  fan-out). e2e: phone-local parent → desktop across repeated disconnects on
  both sides, duplicate deliveries, and app kills while parked (SQLite and
  Postgres).
- **Security: phones no longer need an operator key** (device sessions).
  Phone-local delegation required the app's API key to carry `operator`, so
  anyone extracting it from the app binary controlled the tenant. The app
  backend now mints a short-lived, signed per-device token with
  `POST /runtimes/device-sessions` (`dst_…`, Operator/Admin only, bound to
  tenant + `device_id` + the phone's `runtime_id` + a handler allowlist,
  default 1 h, max 24 h, same signer as browser sessions). Its principal
  (`device_node`, never storable on an API key) is denied by default and
  reaches only the device's own mobile register / sync / runtime
  advertisement (handlers clamped to the allowlist, no credential-resolving
  `step_delegations`), the lease protocol as its runtime, and the delegation
  calls for executions its runtime owns (runtime-hosted execution
  registration, `accept` grants, claims as the source, delegation reads as
  source or destination) plus `GET /runtimes`. The delegation claim accepts
  `step: {handler, block_id}` so the control plane publishes an isolated
  step's one-step sequence (a device needs no sequence rights). The mobile
  SDK adds `MobileEngine.setTokenProvider`: every node, worker, delegation
  and sync call carries the provider's device session and refreshes it once
  on `401`. `syncApiKey` keeps working; stored operator keys (and the root
  key) on `/mobile/*` get `x-orch8-principal-scope`, and the SDK warns once.
  e2e: every phone scenario (a–f, h–j) now runs on device
  sessions, plus a legacy-key round trip, a refresh-on-expiry round trip, and
  a scope matrix of refused actions on both backends.
- **Device sessions see only delegation destinations on `GET /runtimes`**:
  a `dst_` caller gets the runtimes it could delegate to right now (not
  itself, not draining or expired, at least `registered` trust, advertising
  `orch8.delegation`), reduced to `runtime_id`, `kind`, `handlers`,
  `observed_at` and `expires_at`, with `trust` reported as `registered`.
  Regions, hardware, plugins, credential references, connectivity, battery,
  cost/latency estimates and capsule keys are no longer exposed to phones.
  Operator and other callers see the full list as before.
- **Token providers in every mobile wrapper**: the Swift
  `Orch8RuntimeNode.setTokenProvider`, React Native, Expo (gated on
  `orch8RuntimeNodeMinVersion`), KMP and Flutter take an async host callback
  that fetches a device session from the app's backend and is asked again
  after a `401`. The UniFFI Swift/Kotlin bindings are regenerated with
  `MobileEngine.setTokenProvider`. `syncApiKey` is documented as legacy and
  not for production apps.
- Fixed a flaky test (`execute_step_dry_emits_orch8_step_span_around_handler`):
  tracing's process-wide callsite-interest cache could record `never` for the
  `orch8.step` span when another test thread registered it while this test's
  scoped dispatcher was the only live one.
- Poll responses echo `target_runtime_id` / `runtime_kinds`; re-sending a
  failure for an already-failed task (same lease) is idempotent.
- **Worker `fail` is one fenced transaction** (HTTP and gRPC), shared with the
  reaper, timeouts and release: receipt → `unknown`, then retry (new attempt,
  new effect id), fail node / flat instance, or — for a delegation or a
  terminal/paused instance — fail only the task. Same-lease re-reports stay
  `200`; a task superseded by its retry is `404`.
- **A retry attempt is claimable only once its effect id is bound**: rows
  pre-inserted by a resolution wait (`awaiting_dispatch`) for the scheduler's
  re-dispatch, which binds `effect_id` in the same statement that makes them
  claimable. Settlement never recomputes an effect id.
- **Rolling-upgrade self-healing for retry rows**: a node from before
  migration 096 re-dispatches a retry attempt with `ON CONFLICT DO NOTHING`,
  leaving the pre-inserted row `awaiting_dispatch` with no effect id —
  unclaimable for current pollers. The worker reaper now finalizes such rows
  once they are older than two minutes and their step was demonstrably
  re-dispatched (flat instance `waiting`, or the step's tree node `waiting`):
  it binds the attempt's receipt (the one the older dispatch created, or a
  fresh one) and the owner epoch and clears the flag in one fenced,
  idempotent update. **Upgrade note:** during a rolling upgrade, retry
  attempts dispatched by not-yet-upgraded nodes become claimable by upgraded
  workers within one reaper pass after that grace period; older nodes ignore
  the new columns (explicit column lists) and their pollers may claim a retry
  row before it is bound — its settlement then falls back to the attempt's
  open receipt.
- **gRPC completions record output provenance**: the runtime kind/id audit
  event (`worker_output_provenance`) and the `remote_step_output`
  provenance-chain entry now live in `orch8_engine::provenance`, shared by
  HTTP and gRPC `CompleteTask` (signed with the continuity key on both).
- **gRPC worker parity**: `CompleteTask` commits the effect receipt (and
  integrates delegation results), `FailTask` uses the fenced resolution, and a
  new `ReleaseTask` RPC mirrors `POST /workers/tasks/{id}/release`.
- **Mobile device-side timeouts** release the task as started (effect
  `unknown`, retry policy) instead of failing it, and the worker claims no new
  work for a handler while its timed-out native call is still running.
- **Placement rejections on the flat path are observable**: an `__error__`
  step output with the reason and a `remote_dispatch_rejected` audit event
  (previously only the `instance.failed` webhook carried it).
- A delegation completion re-delivered after a lost response is integrated
  once; completing a flat instance's worker step no longer logs a
  "falling back to non-atomic transition" warning.
- `ORCH8_BROWSER_SESSION_SECRET` (≥ 32 bytes) signs browser-session tokens
  across replicas independently of the root API key (root-key derivation
  remains the fallback; startup warns when tokens can only verify on the
  minting replica and refuses a short secret).
- Scheduler ownership lookup uses two indexed queries instead of `OR EXISTS`.
- **End-to-end suite** `orch8-e2e`: cloud → phone → cloud with a real
  `MobileEngine` against the real API (API-key auth) and scheduler, on SQLite
  and Postgres — happy path, offline mailbox + push wake, kill mid-step, lease
  loss, handoff fencing, phone → desktop delegation across disconnects, and
  browser-session secret isolation.
- Schema: Postgres migrations `095_distributed_worker_tasks.sql` and
  `096_worker_task_dispatch_binding.sql`; bundled SQLite schema v47 (columns
  reconciled additively on boot).

### Security

- **Browser and device sessions cannot assert placement labels.** Labels
  such as `residency=eu` are matched by hard placement and never relaxed, so
  a self-asserted label from an end-user tab or phone could pull
  residency-restricted steps onto it. Session-bound polls and phone runtime
  advertisements now drop `labels`, and the device-session `GET /runtimes`
  view never includes them. Hybrid executors (join token / API key) keep
  advertising labels.
- **Phones keep refreshing device sessions on the shared lease client.** The
  lease client shared with the hybrid executor takes a pluggable
  `LeaseAuth`: executors send static headers, while phones send the current
  device-session token on every poll, heartbeat, complete, fail, release,
  registration, and delegation call, and refresh it and retry once on `401`.
- **Breaking — `/mobile/sync` no longer resolves credentials by default.**
  `step_delegations` asked the server to resolve `credentials://` references
  and returned the plaintext in a `step_result` command. Any key with the
  `device` capability could do it, and that key ships inside the app, so
  anyone who extracted it could read any tenant secret they could name.
  Credential resolution is now opt-in with
  `ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS=true` (default off). When it is off,
  each delegation gets a failed `step_result` (`success: false`, error naming
  the flag) and the rest of the sync proceeds. Device sessions stay refused
  either way, and the server logs a warning at startup when the flag is on.
  **Migration:** no Orch8 mobile SDK sends `step_delegations` (the 0.7.1
  outbox path had no caller and was removed), so SDK apps need no change.
  If a custom client relies on it, move the secret-using step to a server
  or edge runtime (placement / delegation), where credentials resolve at
  dispatch and never reach the device. If you must keep it for now, set
  `ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS=true` and treat every `device` key
  as able to read tenant secrets.
- **WASM plugin loading** only accepts binary modules (`\0asm` magic, 32 MiB cap,
  regular files); WAT text, devices and `/proc` paths are refused and load
  errors no longer echo paths or file contents. `ORCH8_WASM_PLUGIN_DIR` pins
  plugin sources to one directory. Plugin lookup is tenant-scoped.
- **Capabilities**: plugin create/update/delete and
  `POST /sequences/migrate-instance` now require `operator` (publisher keys keep
  plugin reads); `approver` keys may only send `human_input:` signals.
- **LLM keys**: env-sourced provider keys (`api_key_env` or the provider
  default) are only sent to the provider's default `base_url`; a custom
  `base_url` needs an explicit `api_key`. `api_key_env` must name a
  `[A-Z0-9_]+_API_KEY` variable (breaking for names like `MY_OPENAI_KEY`).
- **Externalized state** lookups are scoped to the owning instance, so forged
  `{"_externalized":true,"_ref":…}` markers cannot read another instance's
  payload. `StorageBackend::get_externalized_state` /
  `batch_get_externalized_state` now take the owner instance id.
- **Worker commands** carry a `tenant_id`; tenant-scoped gRPC worker streams
  only receive and ack their own tenant's commands (migration 088).

### Added

- **Mobile runtime node** (`orch8-mobile`): `MobileEngine.registerNode`
  registers the device and its runtime capabilities
  (`/mobile/devices/register` + `/mobile/devices/{id}/runtime`) with a
  persistent runtime UUID and re-advertises before the 5-minute capability
  TTL. `startWorker` / `stopWorker` / `runWorkerWindow` run a Rust worker loop
  (so Swift, Kotlin, RN and Expo share it) that polls as kind `mobile`, runs
  app-native `StepHandler`s, heartbeats per `lease_secs`, and completes / fails
  / releases tasks. Handlers receive `__orch8.effect_id` (plus task/instance
  ids and `continuity_epoch`) for downstream idempotency. Claims are journaled
  locally; after an OS kill the next launch releases unstarted/started tasks
  (`started` flag) or re-delivers recorded outcomes, falling back to a
  retryable `fail` on servers without `/release`. `pause()` stops claiming and
  releases unstarted claims; critical battery stops claiming; `onPushWake`
  handles id-only wake envelopes. New contract fields (`effect_id`,
  `continuity_epoch`, `lease_secs`) are optional, so the SDK works against
  older servers.
- **Android AAR consumable from Kotlin 1.9**: `io.orch8:orch8-mobile` is now
  compiled at Kotlin language/API level 1.9 (class metadata 1.9.0) and depends
  on kotlinx-coroutines 1.8.1, so Expo SDK 52 and React Native 0.76 apps no
  longer need `-Xskip-metadata-version-check` to call it. Verified by compiling
  a consumer against the AAR's classes with `kotlinc` 1.9.24.
- **Mobile builtins**: the embedded engine registers `noop`, `log`, `sleep`,
  `fail`, `transform`, `assert`, `set_state`, `get_state`, `delete_state`,
  `merge_state` by default; `http_request` is opt-in via `enableBuiltin`.
  Host handlers with the same name take precedence.
- **Swift**: `Orch8RuntimeNode` wraps the Rust node/worker API;
  `DistributedWorkerClient` gains `heartbeat`, `fail`, `release` and decodes
  `effectId` / `continuityEpoch` / `leaseSecs`.
- **Automated mobile distribution**: after the GitHub release,
  `release.yml` calls the new `mobile-distribution.yml`, which publishes the
  release's XCFramework and AAR to every install channel: it commits, tags
  and releases `orch8-io/orch8-mobile-swift` (Package.swift url + checksum,
  CocoaPods source archive), runs `pod trunk push Orch8Mobile`, and adds
  `io.orch8:orch8-mobile` (AAR + POM) and `io.orch8:orch8-kmp` to
  `orch8-io/maven`. Each channel is gated on its own secret
  (`ORCH8_MOBILE_SWIFT_TOKEN`, `COCOAPODS_TRUNK_TOKEN`, `ORCH8_MAVEN_TOKEN`)
  and skips cleanly without it; every step is idempotent and never replaces a
  published version. It can be re-run by hand with `workflow_dispatch` to
  recover a partial release. See `docs/MOBILE_RELEASING.md`.
- **Kotlin Multiplatform is publishable**: `packages/kmp` publishes its
  Android and iOS variants to a file-based Maven repository
  (`-Porch8.dist.repo=...`, task `publishAllPublicationsToOrch8DistRepository`),
  resolves a just-published `orch8-mobile` from the same repository, and can
  drop its test-only JVM target (`-Porch8.kmp.targets=android,ios`). Its
  version is checked by `scripts/check-sdk-versions.sh`. The iOS bridge is
  attached to each GitHub release as `Orch8KmpBridge-vX.Y.Z.swift` (+ `.sha256`),
  and `packages/kmp/ios-bridge/install-bridge.sh` downloads, verifies and
  installs it with the app's framework name.
- **Mobile docs**: a "10-minute install" section in `docs/MOBILE_SDK.md` for
  SwiftPM, CocoaPods, Gradle, React Native, Expo and KMP, each ending with a
  check that the native engine resolved. It also documents that React Native
  apps must declare Orch8's Maven repository in the app's own Gradle build.
- `scripts/publish-maven-aar.py` (POM generated from
  `packages/android/orch8-mobile/build.gradle.kts`; byte-identical to the
  published `0.7.1` POM) and `scripts/sync-swift-distribution.sh`.

- **Background jobs**: `POST/GET/DELETE /jobs` and keyset-paginated `GET /jobs`
  enqueue a handler without authoring a sequence (each job is an instance of a
  managed `_job.<handler>` sequence, so retries, DLQ and workers are unchanged);
  `orch8 job enqueue|get|list|cancel`. See `docs/JOBS.md`.
- **Triggers**: `kafka`, `sqs`, `pubsub` and `redis_streams` sources (one cargo
  feature each; `sqs`/`pubsub` on by default) with ack-after-create and
  per-message idempotency, plus `postgres_rows` row-change triggers backed by a
  transactional outbox, LISTEN/NOTIFY and a polling fallback
  (`orch8 triggers pg-install`). See `docs/TRIGGERS.md`.
- **Built-ins**: `email` (SMTP, Resend, SES v2) and `notify` (Slack, Discord,
  Teams), guarded by the effect ledger and the outbound URL policy.
- **Interactive approvals**: `human_review` can post Slack buttons, Teams cards
  and email magic links (`POST /approvals/slack/interactions`,
  `GET|POST /approvals/act/{token}`); tokens are single-use and stored hashed.
- **Webhook signature presets** for triggers (`stripe`, `github`, `shopify`,
  `svix`, `hmac_sha256`) and four recipes under `examples/recipes/`.
- **Alerts**: DLQ growth, open circuit breaker, budget breach and empty worker
  pool rules delivered to Slack, PagerDuty Events v2 or a signed webhook
  (`/alerts/rules`, `orch8 alert`). See `docs/ALERTS.md`.
- **Public progress links**: revocable, redacted instance progress
  (`POST /instances/{id}/share`, `GET /public/progress/{token}[/embed]`,
  `orch8 share`) with an embeddable progress bar.
- **Prompt registry**: versioned, tenant-scoped prompts with labels and
  canaries; `llm_call` `prompt: {name, version|label}` pins the resolved
  version per block for replay; `orch8 prompt`.
- **LLM response cache**: opt-in `cache: {mode: exact|semantic, ttl}` on
  `llm_call`, encrypted and tenant-isolated; savings reported in `/usage`.
- **Tenant spend budgets**: daily/monthly USD caps (optionally per model) with
  50/80/100% `budget.threshold_crossed` records and fail-closed hard caps;
  `orch8 budget`; `/usage` includes budget status.
- **YAML sequences** everywhere in the CLI and `Content-Type: application/yaml`
  on `/sequences`, `/sequences/preflight` and `/sequences/dataflow`, with
  line/column errors.
- **Stable error codes** (`ORCH8-V/P/D…`) with `docs_url` in findings, API
  errors and CLI output; generated `docs/ERRORS.md`.
- **CLI**: `orch8 explain` / `GET /instances/{id}/explain` (template or
  redacted LLM narrative), `orch8 import n8n|zapier`, `orch8 dev --worker` and
  `--worker-watch`, `orch8 learn`, `orch8 backup` / `orch8 restore`, and
  `orch8 upgrade --check`.
- **`orch8-wasm`**: validation, preflight and a dry-run interpreter with
  virtual time for the browser playground (`docs/PLAYGROUND.md`).
- **Dashboard**: visual sequence editor with lossless JSON round-trip and live
  preflight; "Copy as" curl / Node / Python / CLI on operator actions; an
  execution time-scrubber with previewed "fork from here".
- **Packaging**: Helm chart (`deploy/helm/orch8`), one-click templates for
  Render, DigitalOcean, Railway, Fly.io and Coolify, a SQLite + Litestream
  production guide, GitHub Action `diff` and `preview` modes,
  `contracts/sequence-file.schema.json` for hand-written files, a
  cross-engine benchmark harness (`loadgen/bench`, no published results), and
  a Kotlin Multiplatform wrapper (`packages/kmp`, preview).
- **Docs**: README reorganized around jobs, AI agents and offline mobile;
  `docs/FEATURES.md`, `docs/LICENSING.md`, stability labels on every page.
- Migrations 089–094 (approval action tokens, alert rules, progress shares,
  prompt registry, LLM response cache, tenant budgets).

- **1.0 authoring and distribution surface**: published versioned OpenAPI and
  recursive sequence JSON Schema contracts; added sequence format upgrade and
  instance migration commands, an OpenAI-compatible generate/repair loop, a
  reusable GitHub workflow gate, Windows release binaries, checksum-verifying
  npm/pipx launchers, and automated Homebrew formula publishing.
- **Local-to-hosted developer path**: `orch8 dev` now starts the persistent
  SQLite-backed Studio by default; cloud-backed template pulling, connector
  catalog search/install, a crash-recovery demo, deploy manifests, MCP
  authoring tools, hosted signed-package publishing/search, and documented
  migration, tunnel, authentication, framework-adapter, and stability
  contracts complete the path from first run to production.
- **Native embedding and operations**: added napi-rs and PyO3 bindings over the
  Rust sequence validator, alert-ready Grafana assets, and schema-versioned
  sequence definitions with backward-compatible defaults.

- **Framework-neutral agent continuity product surface**: added the versioned
  Durable Agent Handoff Protocol, portable work offers and runtime passports,
  verifiable execution receipts, a fail-closed placement-policy compiler,
  HTTP/MCP/local/mobile gateway manifests, a fixed anti-gaming conformance
  score with server-signed certificates and SVG badges, ten deployable
  trust-boundary profiles, and enforceable hosted/private/OEM relay contracts.
  The `orch8 portable` CLI discovers the protocol, compiles policy, wraps and
  runs existing agents, prints profiles, and scores evidence. Ten stateless
  `/api/v1/continuity/*` endpoints expose the same contracts and now appear in
  generated OpenAPI. Domain boundary tests, black-box HTTP tests, compiled-CLI
  E2E tests, and executable `examples/portable-agent-product` fixtures cover
  the product surface and its failure modes.

### Fixed

- **Mobile crash recovery (P0)**: an app killed mid-step left its instance
  `Running` forever unless a previous `pause()` had timed out. Engine
  construction now reschedules every instance left `Running` by a dead
  process; replay-safe steps finish exactly once and app-native effects stay
  at-most-once (the effect guard fails the instance instead of replaying).

- Render, the root `docker-compose.yml` and the Kubernetes manifest now set
  `ORCH8_RUN_MIGRATIONS=true`; a fresh Postgres previously never became ready.
- Dashboard timeline and fork calls now match the engine's API.
- Quick starts used `orch8 dev --context`, which the global fleet-context flag
  swallowed; they now use `--input`.

### Changed

- **Mobile binary size**: `orch8-mobile` no longer links sqlx-postgres,
  object_store, lettre/SMTP, the APNs/FCM push senders (jsonwebtoken +
  aws-lc JWT signing), or Tokio process/signal support. New cargo features —
  `orch8-storage/{postgres,artifacts}`, `orch8-engine/email`,
  `orch8-push/providers` — are on by default and enabled explicitly by the
  server crates, whose dependency/feature sets are unchanged. The workspace
  `tokio` and `sqlx` dependencies no longer carry `full` / `postgres`; crates
  opt in. aarch64-apple-ios `mobile-release` static library: 266.2 MB →
  212.8 MB from the gating alone (216.9 MB including the new worker loop);
  the mobile dependency graph drops from 438 to 284 crates.
- `orch8-mobile` no longer carries the unused `queue_step_delegation` outbox
  path; remote steps run through the leased worker loop instead.

### Logical backup payloads

- Backup format 2 includes externalized context and historical output payloads
  with their ownership and expiry timestamps. Stored ciphertexts remain sealed.
- Restore continues to read format 1 archives and reports their omitted payloads.
  Version 2 archives with instances must contain the payload member.
- Custom Rust storage backends now implement paginated payload catalog reads and
  atomic, owner-safe payload restoration.

### Atomic instance restore

- Instance restore commits the instance, tree, outputs, and payloads together.
  A failed write no longer causes a retry to skip a partially restored instance.
- Concurrent imports preserve one complete copy and leave existing data intact.
  Dry-run and restore reject malformed instance snapshots before catalog writes.
- Custom Rust backends now implement `InstanceStore::restore_instance_snapshot`.

## [0.7.1] — 2026-07-30

### Fixed

- **Installable Apple mobile artifacts**: XCFramework device and simulator
  slices now share the `liborch8_mobile.a` basename required by CocoaPods.
  Release and mobile CI validate slice names and Mach-O deployment metadata,
  and all Apple packages consistently require iOS 16 rather than advertising
  an unsupported iOS 15 target or unnecessarily restricting consumers to iOS 26.

## [0.7.0] — 2026-07-28

### Added

- **Bounded concurrent `Parallel` execution and map/reduce reuse**: the scheduler can now run two ready, registered in-process steps concurrently when they belong to distinct branches of the same `Parallel` ancestor, while preserving durable branch state and awaiting both outcomes. `ForEach` remains the bounded map/reduce primitive and benefits from this dispatch path without introducing an unbounded task fan-out API. SQLite overlap/cap coverage, a PostgreSQL two-sleep E2E, and a Criterion comparison verify the concurrency ceiling and latency improvement; the benchmark midpoint fell from 59.846 ms to 42.743 ms. Existing parent/child instances, persisted execution trees, signals, and wakeups remain the durable spawn/join primitive rather than adding a second lifecycle model.

- **Universal effect ledger for ordinary and portable executions**: the first side-effecting step now creates a deterministic continuity/effect scope even for a normal workflow instance, while pure built-ins remain ledger-free. The race-safe scope initialization and existing receipt state machine protect built-in, plugin, WASM, gRPC, ActivePieces, and external-worker dispatch; worker completion/failure settles the corresponding receipt. `GET /instances/{id}/effects?tenant_id=...` exposes tenant-authorized effect history for recovery and audit without claiming provider-level exactly-once behavior.

- **Lease-safe resumable worker activities**: external worker tasks now expose `resume_checkpoint` and `checkpoint_seq`; heartbeat requests may atomically replace the checkpoint using an expected-sequence compare-and-swap. Checkpoints are limited to 256 KiB, encrypted at rest, retained through lease expiry and stale-task recovery, and cleared only with the task lifecycle. PostgreSQL migration `072_resumable_worker_activities.sql`, SQLite schema v36, storage races, API tests, and worker-heartbeat E2E cover monotonic updates, stale writers, retry recovery, and payload confidentiality.

- **Durable event and stream windows**: continuity frames can now be queried as bounded tumbling, sliding, or session windows through `GET /continuity/streams/{id}/windows`. Evaluation respects durable cursors, frame timestamps, ownership epochs, TTL/retraction state, and excludes retracted frames; request and result bounds cap fan-out at 100 windows and 10,000 total frames. Engine tests cover deterministic boundaries, session gaps, retractions, and validation limits without adding a second stream-processing database.

- **Bounded shared agent knowledge**: `memory_store` and `memory_search` accept tenant-scoped, namespaced memory while retaining instance scope as the default. Shared records are tenant-isolated, encrypted at rest, capped at 10,000 records per namespace, and return at most 100 ranked matches; cross-tenant/global memory remains unsupported. PostgreSQL migration `073_shared_agent_knowledge.sql`, SQLite schema v37, encryption tests, and engine coverage verify isolation, ranking, and bounds.

- **Cooperative priority preemption**: a lower-priority flat workflow now yields after a completed or skipped durable step boundary when higher-priority scheduled work is due. The scheduler never terminates an in-flight handler or external effect, so priority responsiveness does not weaken receipt or retry guarantees. Scheduler and storage tests cover due-work detection and boundary yielding.

- **Device capability mesh and outbound federation primitives**: a tenant-owned mobile device can advertise a bounded mobile runtime through `POST /mobile/devices/{device_id}/runtime`, including the normal runtime facts plus a server-derived `device:{id}` hardware capability for placement. `POST /continuity/federation/sign` creates a destination-bound, short-lived signed envelope only for the live execution epoch and a non-draining registered destination; payloads and TTLs are bounded, and signing is recorded in provenance. Together with existing inbound verification and replay deduplication, this supplies explicit send/receive primitives while leaving network transport to the caller.

- **Proactive partitioning for append-heavy PostgreSQL ledgers**: migration `074_partition_high_volume_tables.sql` converts `block_outputs` into 16 hash partitions by `instance_id` and `audit_log` into 16 hash partitions by `tenant_id`, matching their dominant lookup and isolation keys without calendar-partition maintenance. The reversible migration was exercised through a clean 001–074 apply and 074 down/up cycle; deployments should reserve a migration window because converting existing tables requires a table rewrite.

- **Engine capability priority record**: `docs/ENGINE_FEATURE_PRIORITIES.md` records the implemented capabilities, estimated from-scratch cost, and deliberate non-features. It keeps the existing durable spawn/join and bounded `ForEach` models, and rejects a duplicate spawn DSL, unbounded map/reduce, hard in-flight preemption, cross-tenant memory, universal exactly-once claims, a separate stream database before measured need, and calendar partitions by default.

- **Release operations dashboard and runnable examples**: operators can now create, inspect, validate, canary, evaluate, promote, pause, and roll back workflow releases from a dedicated dashboard surface with semantic diffs, validation evidence, immutable decisions, and legal state actions. A documentation index, release runbook, dashboard guide, and parser-verified safe-release fixtures make the same workflow reproducible from the CLI and HTTP API.

- **Runtime-derived sovereign-edge enforcement**: residency evaluation is now tenant/execution linked and derives source/destination region and trust from live registered runtime capabilities instead of caller assertions. Regulated transfers fail closed on unknown/multiple regions, denied source or destination regions, and unverified trust, with evidence appended to provenance. The HTTP disclosure minimizer rejects confidential/restricted raw payloads so minimization must occur on the trusted runtime. Device delegation now verifies current owner/epoch, live same-tenant registered endpoints, destination handler compatibility, destination-bound grants, one-time tokens, and provenance. Federation verification accepts only bounded, unique `ORCH8_FEDERATION_PEERS` trust roots with HTTPS endpoints, binds tenant/continuity/epoch/destination/payload/freshness, and uses PostgreSQL/SQLite migration `069_federation_receipts.sql` plus SQLite schema v34 as an atomic replay boundary. Rust crypto/policy/storage race tests and Node E2E cover restricted-data denial, local-only disclosure, capability-specific delegation, configured-peer verification, provenance, and concurrent replay rejection.

- **Lease-safe human attention lifecycle**: attention task creation now reserves estimated attention units through the execution’s atomic multidimensional budget ledger, with compensating release if task persistence fails. Expired assignments can be safely reassigned by database CAS; active reviewers submit only a SHA-256 decision digest, and exactly one concurrent decision wins before lease/deadline expiry. Successful decisions reconcile the budget and append payload-free human-decision provenance. Task records contain routing metadata and hashes, never review contents. `orch8 execution decide-attention`, Rust storage races, and Node E2E cover budget exhaustion, lease expiry/reassignment, secret-free decisions, and duplicate decision rejection.

- **Actionable workflow optimization advisor**: linked optimization runs now require tenant authorization and an effect-free virtual-time experiment, suppress structural recommendations when active invariants make them unsafe, and record each exact recommendation payload in signed execution provenance. Accepting a recommendation verifies that provenance hash, rechecks policy, and idempotently creates a deterministic draft sequence plus draft release candidate with evidence, risks, and the what-if scenario attached. The advisor never mutates production or claims that the operator edit has already been applied. `orch8 execution accept-optimization` and Node E2E cover draft/release conversion, retry idempotency, and tamper rejection.

- **Stored-evidence evaluation gates**: evaluation evidence now carries an additive scope across sequence/version, block, model, prompt hash, tool-set hash, and release, plus an explicit complete/pending outcome. A tenant-authorized gate reads only durable matching evidence, weights scores by sample size, treats insufficient or pending outcomes as `inconclusive`, and records the decision in signed candidate provenance. This prevents callers from substituting ad hoc score arrays at promotion time. Rust tests cover weighted failure and pending outcomes; Node E2E proves a cheaper but statistically worse candidate fails and cannot become a pass while delayed evidence remains unresolved.

- **Effect-safe provider failover**: provider routing now validates bounded provider identity, region, price-version, latency, and quality facts; authorizes every tenant-linked decision; and carries prior-provider, operation-idempotency, and explicit effect-policy evidence. When a provider may already have observed a non-idempotent operation, another provider is ineligible unless the effect policy explicitly approves replay. Decisions retain stable cohorts, pricing versions, finding codes, and signed continuity provenance. Rust coverage exercises fail-closed routing; Node E2E proves an open breaker cannot trigger unsafe cross-provider replay and that an approved failover is selected and recorded.

- **Cumulative multidimensional budget settlement**: execution budget reservations can now be listed, atomically reconciled to non-negative actual usage, or released when dispatch never occurred. Reconciled spend remains in every later hard-limit calculation, closing a loophole where completed work disappeared from accounting; stale epochs and concurrent double settlement fail closed. The API, Node client, and `orch8 execution budget-reservations|reconcile-budget|release-budget` expose the lifecycle. Rust storage coverage verifies active-reservation races, cumulative actual usage, and settlement CAS, while Node E2E exercises hard-limit rejection, release, listing, and concurrent reconciliation.

- **Automatic DLQ incident reproduction**: operators can now start a bounded reproduction directly from a stable DLQ fingerprint. The server recomputes group membership, selects retained failure evidence, locates the associated continuity checkpoint, reuses the production-to-test sanitizer and offline contract validation, derives a named fault profile from the structured error class, and shrinks the schedule to a deterministic regression. Results are honest `reproduced`, `not_reproduced`, or `insufficient_evidence` records with the stable failure code, sanitized fixture, minimized scenario, missing evidence, attempt count, and suggested remediation attached durably to the fingerprint. PostgreSQL migration `068_incident_reproductions.sql` and SQLite schema v33 add tenant-scoped records; `orch8 instance dlq-reproduce` and `dlq-reproductions` expose the workflow. Rust tests cover durability and tenant isolation; Node E2E proves a real failed continuity execution with retained checkpoint evidence becomes a secret-free attached regression.

- **Signed cryptographic execution provenance**: execution creation, capsule export, runtime ownership claims, destination resume, effect resolution, live-migration apply/rollback, provider routing, and human assignment now append payload-free SHA-256 evidence to the retained continuity chain. Authenticated callers can record package, model, and terminal boundary digests without uploading their payloads. Boundary entries carry bounded redacted summaries covered by the entry hash and are signed whenever continuity crypto is configured; verification reports the first broken link, altered entry/summary, invalid signature, untrusted key, or retained-head deletion. PostgreSQL migration `067_provenance_chain_cas.sql` and SQLite schema v32 enforce one child per predecessor, while bounded retry-from-head prevents concurrent append forks. Verification accepts an operator-configured historical public-key registry for offline key-rotation checks. Rust coverage proves tamper/deletion detection and predecessor CAS; Node E2E proves signed payload-free append and retained-head verification.

- **Deterministic fault laboratory and bounded state-space exploration**: the explicitly gated continuity lab now exposes all nine named failure profiles and simulates every ownership transition immediately before and after its durable write under virtual time. Traces distinguish uncommitted failures from committed-but-unacknowledged outcomes, advance ownership epochs exactly once, and prove CAS-safe retries. Scenario generation now crosses bounded input-schema, router, event-join, retry, policy, invariant, and handoff-timing dimensions; enforces step and virtual-time ceilings; emits seed-stable fixtures; and shrinks faults, events, facts, retries, and timing to a minimal replayable regression. The CLI adds `execution run-fault-lab`; Rust tests cover the complete ownership transition matrix and deliberate race shrinking, while Node E2E verifies the gated API end to end.

- **Receipt-derived durable compensation planner**: steps can declare a compensation handler, parameters, forward dependency constraints, and `handler_result`, `provider_receipt`, or `manual` verification policy. Preview and execution APIs build a deterministic reverse dependency plan only from committed/verified effect receipts, resolve compensation templates from durable context/outputs, expose missing-rule and unknown-effect hazards before execution, and never infer recovery from merely traversed blocks. Durable compensation runs use version CAS, a database-enforced single active executor, ordered worker leases, bounded safe retries, stable per-effect idempotency keys, encrypted parameters/provider evidence/errors, crash-to-unknown handling, and explicit verification before marking original receipts `compensated`. Terminal records distinguish clean completion from `completed_with_residuals` and retain unresolved/failed effect codes instead of claiming the external world was restored. PostgreSQL migrations `065_compensation_runs.sql` and `066_compensation_active_run.sql` plus SQLite schema v31 add the ledger and ownership invariant; CLI commands cover preview/create/get/claim/complete/fail/verify. Rust tests cover reverse planning, CAS durability, semantic diff, and encryption; Node E2E proves partial multi-effect failure, deterministic refund-before-release order, worker-crash recovery, receipt settlement, and honest residual reporting.

- **Ownership-safe live migration compiler and rollback**: continuity instances at durable waiting or paused boundaries can now compile a server-derived semantic/checkpoint diff against an exact target sequence, validate versioned pure `copy`/`move`/`drop` state transforms, replay historical evidence under virtual time, and evaluate source/target invariants before selecting `automatic`, `approval_required`, `pin`, or `incompatible`. Apply rechecks tenant, sequence, state, and epoch; exports a signed encrypted pre-migration capsule; transforms context; clears stale execution-tree state; advances the ownership epoch; and commits the plan, instance, checkpoint, and location atomically. Rollback verifies the retained capsule and fails if its window expired, ownership changed, execution resumed, or the target epoch has a dispatched, committed, unknown, or verified external effect. PostgreSQL migration `064_live_migrations.sql` and SQLite schema v30 add the encrypted migration ledger. The CLI adds migration plan/get/apply/rollback commands; Rust tests cover transform determinism and bounds, atomic transitions, effect-safe rollback, and encryption at rest; Node E2E proves a waiting v1 instance can validate, migrate to v2, and roll back with exact context and epoch restoration.

- **Persisted, comparative continuity what-if analysis**: `POST /continuity/executions/{id}/what-if` now runs a recorded baseline and a patched candidate from the same exact checkpoint, with context/config policy patches, block/model parameter overrides, deterministic signal fixtures, target sequence versions, recorded outputs, and explicit handler/output mocks. Responses report added/removed blocks, changed outputs, terminal-state changes, handler-call deltas, simulated-effect differences, baseline/candidate invariant outcomes, and usage deltas for steps, virtual duration, external calls, tokens, and cost microunits. Bounded tenant-scoped summaries are durable and available from `GET /continuity/executions/{id}/what-if`; full replay evidence remains excluded. PostgreSQL migration `063_what_if_runs.sql` and SQLite schema v29 add the encrypted summary ledger. Rust coverage proves tenant isolation, durable summaries, encryption at rest, checkpoint-prefix replay, internal-evidence filtering, and deterministic signal wakes; Node E2E proves branch, output, invariant, effect, and cost comparison without adding production effects.

- **Bounded continuity time travel and runnable production extraction**: checkpoint indexes now span every ownership epoch and identify the exact checkpoint, runtime-local instance, sequence version, block boundary, and state hash. The authenticated detail endpoint returns the selected durable state plus a bounded, recursively redacted diff from the preceding continuity checkpoint. What-if execution seeds pre-boundary outputs into an isolated in-memory engine, so completed prefix blocks are not re-executed and every real handler remains disabled. Extracted evidence now includes a sanitized sequence and standard contract suite with boundary outputs, receipt hashes, deterministic IDs, and explicit replay failures when evidence is missing. `orch8 test extract` atomically writes the sequence, `.contracts.json`, and evidence manifest; the output runs directly with `orch8 test run`. Rust coverage proves prefix skipping and output availability, while Node E2E proves historical-epoch indexing, exact/detail access, diff redaction, CLI extraction, secret absence, and offline replay. See `docs/CONTINUITY_DEBUGGING.md`.

- **Continuously enforced at-most-once effect invariants**: sequence/version-scoped `effect_at_most_once` invariants may now opt into a synchronous `commit_guard`. The engine evaluates these guards at the prepared-to-dispatched boundary and uses an atomic PostgreSQL/SQLite storage decision so concurrent identical requests have exactly one dispatch winner; rejected duplicates never reach built-in, plugin, gRPC, WASM, ActivePieces, or external-worker providers. Pass/fail evidence is durably deduplicated and available from `GET /continuity/executions/{id}/invariants/results`. Rust tests cover the storage race and real engine path; Node E2E injects a duplicate and proves one provider task plus one violation.

- **Dispatch-bound capability and locality routing**: runtime advertisements now expose bounded live facts for connectivity, battery, estimated cost/latency, and drain state. The declarative locality AST supports exact-device and runtime-kind pinning, residency/trust/hardware rules, Wi-Fi constraints, battery floors, and cost/latency ceilings; missing security-sensitive facts remain `unknown` and cannot be selected. Handoff previews persist the selected runtime and every rejected candidate, requests bind that placement decision, and the engine re-evaluates the complete policy and capability snapshot both when creating the handoff and immediately before capsule export. Explicit destinations may override soft scores but never hard denials. Rust tests cover pinned restricted data, Wi-Fi/cost inference, contradictory policy detection, and stale/draining camera runtimes; Node E2E covers capability mutation between preview and dispatch. See `docs/CONTINUITY_OPERATIONS.md`.

- **Object-store-independent cloud ↔ device capsule transfer**: device-bound exports can use a destination-generated, one-time AES-256 transfer key and transport the encrypted payload beside its signed manifest. Imports bind one destination-local instance ID across control-plane and mobile quarantine and reject substitution, wrong keys, stale epochs, destinations, tenants, expiries, signatures, and sequence drift. The mobile SDK adds paused import, ownership-before-scheduling activation, and device export through a host `CapsuleSigner`, keeping Secure Enclave/KeyStore private keys outside Rust. Runtime registrations bind capsule-signing public keys; the return attach endpoint verifies the live owning runtime, imports quarantine, and advances the handoff atomically with idempotent redelivery. Regenerated Swift bindings expose the full round trip. Rust tests cover independent artifact stores, explicit identity, untrusted roots, activation, restart redelivery, and host-signed return export; Node E2E covers AES-GCM transport, tampering, wrong keys, device Ed25519 return, three ownership epochs, return redelivery, and terminal completion. See `docs/CONTINUITY_OPERATIONS.md`.

- **Deterministic typed-dataflow compiler and SDK bindings**: draft and stored sequence endpoints now analyze direct `data.*`, `outputs.*`, `state.*`, and `config.*` references across parameters, inputs, guards, loops, and router conditions. Missing producers, closed-schema path violations, and optional or nullable values without explicit fallbacks fail preflight with the exact producer/reference/consumer chain; undeclared and dynamic shapes remain visible `TYPE_UNKNOWN` warnings. The bounded compiler generates matching, byte-stable TypeScript, Python, Swift, Kotlin, and canonical schema artifacts tagged with `orch8-dataflow-v2` and a normalized sequence SHA-256. `orch8 sequence dataflow` supports CI-safe analysis and atomic artifact writes. Rust tests cover schema soundness, spoof-resistant block discovery, deterministic cross-language generation, and resource limits; Node E2E covers draft/stored generation and failed preflight. See `docs/TYPED_DATAFLOW.md`.

- **Global execution location history**: every continuity execution now records an immutable, tenant-scoped owner location for each epoch, including runtime ID, runtime-local instance ID, entry time, and the handoff that produced the claim. Initial creation, direct epoch CAS, and handoff acceptance write ownership and location evidence in one transaction; `GET /continuity/executions/{id}/locations` returns the path ordered by epoch instead of asking operators to infer movement from timestamps. PostgreSQL migration `062_continuity_locations.sql` backfills the currently known location for existing executions, while SQLite schema v28 applies the ledger to embedded runtimes. Rust storage tests cover ordering, stale-CAS deduplication, and tenant isolation; Node E2E covers encrypted export, idempotent import, acceptance, two-runtime history, and resume.

- **Dispatch-time effect receipt enforcement**: side-effecting built-in, plugin, WASM, gRPC, ActivePieces, and external-worker handlers now pass through one conservative effect guard. It derives a stable effect identity from continuity epoch, instance, block, and attempt; records request and destination fingerprints plus caller idempotency keys; and durably advances receipts through planned, prepared, dispatched, committed, or unknown states. A dispatched effect with no conclusive result becomes unknown and blocks redispatch until evidence-backed operator resolution. External-worker completion/failure callbacks settle the receipt only after verifying the claiming worker, and pure or non-continuity steps remain write-free. PostgreSQL migration `061_continuity_instance_lookup.sql` and SQLite schema v27 enforce one continuity identity per tenant-local instance and index unresolved effects. Rust integration tests cover receipt immutability and dispatch crash boundaries; Node E2E covers external-worker classification and provider evidence. See `docs/CONTINUITY_OPERATIONS.md` for upgrade and recovery guidance.

- **Complete continuity CLI control surface**: `orch8 execution` now exposes checkpoint indexes, virtual-time what-if runs, sanitized test extraction, invariant creation/evaluation, atomic budget reservations, durable evaluations, migration planning, bounded scenario generation and incident minimization, provider selection, optimization advice, evaluation gates, residency evidence, confidential disclosure minimization, federation verification, device delegation claims, and human-attention creation/assignment. Complex requests are accepted as reviewable JSON files, capped at 16 MiB before allocation, and continue to honor the global table/JSON output contract.

- **Continuity evidence, simulation, and policy services**: added bounded checkpoint indexes, effect-free virtual-time what-if runs, redacted production-to-test fixture extraction, declarative invariant evaluation with deduplicated durable results, live-migration classification with rollback requirements, named fault/state-space scenarios with deterministic shrinking, automatic incident reproduction summaries, extended multidimensional budgets with atomic cross-request reservations, cost/latency/quality provider routing, inconclusive-safe evaluation gates, evidence-backed optimization recommendations, capability/privacy-aware human attention leases, fail-closed residency evidence, allowlisted confidential disclosure, destination-bound device delegation claims, and Ed25519-verified federation envelopes. PostgreSQL migration `059_continuity_evidence_policy.sql` and SQLite schema v25 add invariant definitions/results, evaluation scores, attention tasks, and budget reservations. Fault-laboratory endpoints are disabled by default and require `ORCH8_CONTINUITY_LAB_ENABLED=true`. New Rust tests cover scenario bounds/shrinking, hard-budget races, provider/eval gates, confidential disclosure, federation tampering, evidence deduplication, and attention lease races; the portable-continuity Node E2E suite now exercises invariants, evaluations, attention routing, checkpoint indexing, what-if simulation, and secret-safe fixture extraction.

- **Trusted continuity transfer and resumable output**: execution capsules now contain a bounded, explicitly portable state model, are encrypted with tenant/continuity/epoch/destination-bound authenticated data, stored as content-addressed artifacts, signed with canonical Ed25519 manifests, and verified before import into a paused quarantine instance. The handoff API and CLI cover export, offline verification, import, accept, resume, reject, and revoke; ownership export, acceptance, and destination resume use backend transactions and monotonic compare-and-swap tokens. Capability-aware placement applies fail-closed locality and trust policy with persisted decision evidence. One-time signed continuation grants bind tenant, execution epoch, destination, action, expiry, and a replay-protected nonce. Durable stream frames use atomic contiguous sequence allocation, checkpoint linkage, reconnect cursors, explicit retractions, payload/TTL limits, and stale-epoch rejection. Effect-receipt compensation planning and provenance-chain verification are available as reusable engine services. PostgreSQL migration `058_continuity_grants_placement_streams.sql` and SQLite schema v24 add grants, placement evidence, and streams. Rust integration tests cover encrypted capsule round trips, wrong-destination rejection, single-use grants, atomic ownership/resume, stream gaps/retractions, policy routing, compensation hazards, and signature tampering; Node E2E tests cover placement, grant replay rejection, stream reconnect, and retraction.

- **Portable Continuity foundation**: introduced tenant-scoped continuity identities, monotonic execution epochs, fail-closed capsule manifests, runtime capability advertisements, compatibility previews, compare-and-swap handoff/ownership records, effect receipts, tamper-evident provenance entries, and a conservative typed-dataflow compiler. PostgreSQL migration `057_portable_continuity.sql` and SQLite schema v23 persist the protocol with tenant isolation and atomic ownership transfer. New HTTP endpoints create/query continuity executions, register bounded runtime capabilities, preview and request handoffs, resolve effect uncertainty, and inspect provenance. Handoff requests are cryptographically bound to server-generated preview evidence; stale or fabricated approvals are rejected, and public runtime registration cannot self-assert signed or attested trust. Rust storage/conformance tests and Node E2E coverage exercise ownership races, effect resolution, tenant isolation, compatibility failures, approval binding, and trust escalation.

- **Conditional Retry Policies**: `RetryPolicy` gains two optional fields for deciding whether a specific failure should actually be retried, on top of the existing `max_attempts`/backoff controls. `retry_if` is an expression evaluated against `_error.message` / `_error.details` (merged onto the instance's own `context.data` for this check only, nothing persisted) plus the instance's own `data.*` — a falsy result fails the step immediately even if attempts remain. `non_retryable_codes` is a denylist matched against `details.error_code`/`details.code` and takes priority over `retry_if`. Both fields are validated at sequence-create time (non-empty expression/codes) and covered by the existing release-diff `retry_changed` detection.

- **Template Debugger** (`POST /debug/template`): resolve a raw template string against supplied context/config/outputs fixtures without requiring a full sequence definition or stored instance. Returns the resolved value with its JSON type and per-expression provenance trace — which fallback segment supplied the value, whether a fallback fired, resolution status (ok/null/missing/redacted/error), and pipe-filter results. Complements the existing Template Resolution Inspector (which operates on stored blocks) by providing a lightweight REPL-style endpoint for template authoring.

- **Saga Block Type**: a new `Saga` composite block that runs steps sequentially with compensating actions. If a step's action fails, already-completed steps' compensations run in strict reverse (LIFO) order, best-effort. The saga node always fails after rollback — a rolled-back saga is never silently absorbed. Error context is injected before compensation begins. Supports arbitrary nesting of block types within action and compensation slots.

- **Conditional Step Guard (`when`)**: steps can now declare a `when` expression that is evaluated against the current context (`data.*`) and prior step outputs (`outputs.*`) before the step runs. If the expression evaluates to a falsy value, the step is marked `Skipped` and execution continues to the next block — no handler invocation, no output recorded. Works in both the tree evaluator and flat scheduler execution paths. Preflight checks warn on empty `when` expressions. Release diff detects `when` guard changes as `Behavioral` severity.

- **Block Output Schemas**: steps can now declare an `output_schema` (JSON Schema) that gates handler output at runtime. Conforming output proceeds normally; non-conforming output is a permanent, non-retryable failure — the output is never persisted, so downstream `{{outputs.*}}` references never see invalid data. Validation runs in all three execution paths (flat scheduler, tree evaluator, plugin dispatch). Preflight checks validate that declared output schemas are well-formed JSON Schema objects. Release diff detects output-schema changes as `Behavioral` severity. API-level validation rejects sequences whose steps carry syntactically invalid output schemas at create time.

- **Durable webhook replay protection and fuzzing**: public webhook nonces are now claimed atomically in PostgreSQL and SQLite so replay protection works across processes and restarts (Postgres migration `056_webhook_replay_nonces.sql`). New `cargo-fuzz` targets exercise expression evaluation and template resolution, and nested Cargo `target/` directories are ignored consistently.

- **Safe Workflow Release Control Plane**: promote a new sequence version with evidence instead of hope. `POST /releases` pins an exact baseline/candidate version pair and moves it through a conditional, fully audited state machine (`draft → validating → ready → canary → promoted | paused | rolled_back`), where every transition is a compare-and-swap plus an immutable decision record — concurrent promote/rollback can never both win. **Semantic diff** (`GET /releases/{id}/diff`, `POST /sequences/releases/diff`) reports what changes _operationally_: added/removed/reordered blocks, handler/queue/retry/timeout/deadline changes, router and A/B weight changes, dangling `outputs.*` references and input-schema narrowing (flagged **incompatible**), and side-effect risk. **Historical validation** (`POST /releases/{id}/validate`) replays the candidate offline against real recorded runs — no side effects, virtual time — and reports path/state divergences. **Canary routing** assigns a deterministic, monotone cohort of new instances to the candidate (same cohort key → same variant; raising the percentage never reshuffles); explicit version selection stays authoritative. **Gates** (error-rate/cancel-rate regression vs. baseline with minimum sample sizes) treat insufficient data as _inconclusive, never pass_; a failing gate during canary triggers an idempotent automatic rollback that instantly returns all new traffic to the baseline. `orch8 release create/diff/validate/canary/evaluate/promote/pause/rollback/decisions`. (Postgres migration `054_workflow_releases.sql`; SQLite schema v21.)

- **Workflow Contracts & Scenario Testing**: sequences get a first-class, version-controlled test artifact (`checkout.contracts.json` beside `checkout.json`). A contract declares input fixtures, per-handler/per-block mock policies (fixed success, fixed failure, recorded outputs, scripted attempt sequences for retry tests), signal fixtures, and expectations: terminal state, traversed/skipped blocks (ordered or not), JSON assertions over outputs and context, and call-count invariants ("charge is called at most once"). The runner executes cases on an ephemeral embedded engine where **real handlers are never invoked** and **time is virtual** — a workflow with a three-day delay tests in milliseconds. `orch8 test run` emits human, JSON, or JUnit output with CI exit codes; `orch8 test record <instance>` drafts a fixture from a real run with secrets redacted. Release validation reuses the same runner.

- **Sequence Preflight & Readiness Check** (`POST /sequences/preflight`, `GET /sequences/{id}/preflight`, `orch8 sequence preflight`): one report answering "will this sequence actually run here?" before publishing or starting it. Checks definition validity, lint, input-schema compilation, handler coverage (built-ins, enabled plugins, live workers and version pins), disabled plugins, referenced credentials (missing/disabled/expired), queue consumers (polling workers, push dispatch, routing redirects), and sub-sequence existence/publication — each reported as `pass`, `warning`, `fail`, or **`unknown`** (uncertainty is never turned into success). Findings carry evidence and remediation commands; the CLI exits non-zero for CI.

- **Stuck Instance Doctor** (`GET /instances/{id}/diagnosis`, `orch8 instance diagnose`): a ranked, read-only answer to "why is this workflow not moving?". Diagnostic codes include `WAITING_UNTIL`, `WAITING_EVENT` (with the exact missing event names and correlation key), `PENDING_APPROVAL`, `BUDGET_PAUSED`, `NO_COMPATIBLE_WORKER`, `WORKER_BELOW_VERSION_PIN`, `WORKER_NOT_CLAIMING`, `STALE_WORKER_CLAIM`, `OPEN_CIRCUIT_BREAKER`, `WAITING_CHILD`, `CHILDREN_DONE_PARENT_WAITING`, `SIGNALS_NOT_CONSUMED`, `STALE_RUNNING_STATE`, `SCHEDULER_LAG`, and `SEQUENCE_MISSING`. Diagnoses are ordered by direct evidence → probable cause → health warning with honest confidence levels; evidence that could not be collected is reported explicitly (`EVIDENCE_INCOMPLETE`) rather than ignored. Recovery actions are described, never executed.

- **Template Resolution Inspector** (`POST /sequences/inspect-template`, `GET /instances/{id}/blocks/{block}/resolved-input`, `orch8 inspect template`): shows the exact value, JSON type, and provenance every block parameter resolves to — which fallback-chain segment supplied the value, whether a fallback fired, and whether a non-string was coerced into an interpolated string — distinguishing **missing** paths from **explicit null**, **redacted** values, and **evaluation errors**. Supports a draft definition plus supplied context, or a stored instance snapshot with an `?at_block` historical boundary. Never invokes the handler; secrets never leave in clear text.

- **Webhook Delivery Inspector**: outbound webhook deliveries now record their whole story, not just the final parked row — every attempt with timestamp, HTTP status, duration, signature flag, a **normalized error class** (`dns`, `connect`, `tls`, `timeout`, `redirect_rejected`, `http_status`, ...) and a bounded, redacted error excerpt. `GET /webhooks/deliveries` (filterable by endpoint, event type, outcome, error class), `GET /webhooks/deliveries/{id}` for the attempt timeline, and `GET /webhooks/outbox/{id}/redeliver-preview` shows exactly what a redelivery would send — including whether it will be signed — without sending it. Parked outbox entries link to their attempt history; redelivery opens a new attempt group. Attempt history is GC'd after 30 days. (Postgres migration `053_webhook_delivery_attempts.sql`; SQLite schema v20.)

- **DLQ Root-Cause Fingerprinting & Guided Recovery** (`GET /instances/dlq/groups`, `orch8 instance dlq --groups`): two hundred failures with one cause now appear as **one incident group**. Failed instances are grouped by a stable, explainable fingerprint built from structured inputs (sequence identity + version, block, handler, error class/code, external status, involved resource) — never from volatile ids, timestamps, or secrets; unrecognized errors fall back to a bounded normalized-message hash. Groups show affected blocks/handlers/sequences, first/last occurrence, counts, and sample instances. **Guided recovery**: `POST /instances/dlq/groups/{fp}/retry` retries one representative sample first; bulk retry unlocks only after the sample _completes_ (or an explicit `force`), is bounded, idempotent, and recomputes group membership server-side.

- **Durable Event Correlation & Joins**: the new built-in `wait_for_event` block lets long-lived workflows wait declaratively for external facts. Events are ingested via `POST /events` (or `Engine::ingest_event` when embedding) into a tenant-scoped inbox with **producer-id deduplication** — re-sending the same event is a safe no-op. Waits are keyed by `(tenant, event names, correlation key)` with `any` / `all` / `count` join policies, and resume the workflow whether the events arrived **before or after** it reached the block; matched payloads become the block's output (`{{ outputs.<block>.events.<name>.payload }}`). Consumption is one-consumer, at-most-once even under concurrent matchers; unmatched events expire after 30 days; timeout behavior reuses the `wait_for_input` timeout/escalation machinery. The definition-of-done flow — wait for `payment_received` **and** `inventory_reserved` on the same order key, in either order, rejecting duplicates — is covered by full-engine tests. (Postgres migration `055_event_correlation.sql`; SQLite schema v22.)

- **Visual Execution Workbench (API)**: `GET /instances/{id}/workbench` joins tree, unified event timeline (state transitions, block outputs, logs, audit) with a **stable ordering contract** for equal timestamps, redacted context, and payload-free output summaries into one bounded response with shareable id-only deep links. `GET /instances/{a}/compare/{b}` diffs two runs' paths and outputs; `GET /instances/{id}/fork-preview` shows — without mutating anything — which blocks a fork would copy vs. re-execute and flags the ones with external side effects. Forks now carry an explicit `sandbox` marker (dry-run by default) so sandboxes are visually separable from production runs.

- **Signed Workflow & Connector Packages** (`orch8 package keygen/build/verify/inspect/install`): a package bundles sequences, workflow contracts, and docs with a manifest declaring exactly what it needs (handlers, credentials, plugins, queues). Archives are **deterministic** (canonical JSON, sorted files) so identical content always produces identical bytes, hash, and signature; integrity is a SHA-256 content hash and authenticity an Ed25519 signature. Installs verify integrity and signature, apply a trust policy (explicitly trusted keys, or an explicit untrusted opt-in), run the packaged contracts offline, and only then upload — **under the package's own `pkg.<publisher>.<name>` namespace, never overwriting local sequences** — followed by a per-sequence preflight report showing what still needs configuring. `orch8-packages.lock` records provenance and blocks downgrades. Packages never run install-time code.

- **Shared evidence & failure model**: preflight, diagnosis, release validation, delivery inspection, and DLQ triage all report through one vocabulary — `Finding { code, severity, summary, evidence[], affected_resource, remediation[], confidence, observed_at }` — where findings are read-only and remediations are separately authorized actions. Permanent failures gain a structured `FailureEnvelope` (stable machine codes and classes alongside the preserved human message), and a reusable platform **redaction policy** (sensitive key names, secret-shaped values, headers, URL query parameters, bounded safe excerpts) guards every new operator surface.

### Fixed

- **Cross-architecture container smoke tests run the image they built**: release validation now passes the matrix platform explicitly when pulling and running per-architecture images, allowing ARM64 images to execute through QEMU on AMD64 GitHub runners before the multi-architecture manifest is published.

- **Provenance-enabled container indexes compose correctly**: release aggregation now uses Buildx imagetools, which accepts the OCI indexes emitted for provenance-enabled per-platform images, so the versioned multi-architecture image can be published after both platform smoke tests pass.

- **Cold fuzz-smoke builds have sufficient CI headroom**: the fuzz matrix keeps its bounded 60-second execution window but allows enough job time for an uncached cargo-fuzz compile, avoiding infrastructure cancellations just before a release tag.

- **Ubuntu 22.04 release builds support proto3 optional fields**: protobuf generation now passes the compatibility flag required by the runner's protoc 3.12 while remaining valid with newer compilers, so glibc-compatible GNU release artifacts can be built successfully.

- **Release artifacts are installable and correctly licensed**: GNU binaries are built on Ubuntu 22.04 for compatibility with the Debian Bookworm release image, every distributed archive and container includes the BUSL-1.1 license, and the Android Maven metadata now declares the same license as the Rust workspace.

- **Single-owner release publishing and exact-version smoke tests**: `release.yml` is the only workflow that creates GitHub Releases and uploads native assets, eliminating the competing mobile publisher. Final-release installer smoke tests now request the tag being released and verify the installed CLI reports that exact version instead of accidentally installing the previous latest release.

- **Nondeterministic `{{ outputs.* }}` resolution for same-millisecond outputs**: `get_all_outputs` ordered by `created_at` only, so when two attempts of a block shared a timestamp (same-ms retry batches) the last-wins pick in `build_outputs_shape` was planner-dependent and could flip between runs. Both backends now tiebreak by `id` (UUIDv7 — time-ordered), matching the existing `get_outputs_page` convention, so the latest save deterministically wins.

- **Crash-safe capsule redelivery**: capsule import now claims its `(tenant, capsule, destination runtime)` identity, creates the paused destination instance, and persists its checkpoint in one database transaction. Re-saving the same immutable manifest is idempotent while a capsule ID bound to different bytes fails closed; redelivery returns the original imported instance instead of creating duplicates, while encrypted-storage decorators preserve field encryption across the atomic path. PostgreSQL migration `060_capsule_import_idempotency.sql` and SQLite schema v26 add the durable import ledger; the encrypted capsule integration test now covers idempotent redelivery.

- **Cross-crate failure propagation**: historical release validation, DLQ grouping, and `{{ state.* }}` template resolution now surface backend failures instead of treating missing evidence/state as an empty successful result. Mobile dedup lookup failures no longer fall through to creating a duplicate workflow, and mobile sync aborts a cycle when its local outbox cannot be read rather than sending a partial request.
- **Shutdown and cleanup observability**: server, facade-engine, and mobile lifecycle shutdown/cleanup paths now report failed background tasks and persisted dedup cleanup errors instead of silently discarding them.
- **Workbench evidence fails closed**: execution views, run comparisons, and fork previews now propagate storage failures instead of silently converting them into empty trees, outputs, logs, or audit trails that could produce false operator conclusions.
- **Storage capabilities fail closed**: required circuit-breaker, rollback, telemetry, key-value, garbage-collection, and mobile-sync operations no longer inherit silent no-op defaults. Every backend and decorator must implement or delegate them explicitly, preventing successful-looking data loss when a new storage wrapper is introduced.
- **Atomic package metadata writes**: CLI package and lock files are now written through temporary files and atomically renamed, preventing truncated metadata after interruption or disk-write failure.
- **Pool resource delete: cross-pool isolation restored**: making `DELETE /pools/{pool}/resources/{id}` idempotent had dropped the pool-membership check, allowing a resource to be deleted through another pool's URL. Deletion is now both idempotent (re-deleting a genuinely gone id returns 204) and pool-scoped (an id owned by a different pool returns 404 and is left untouched).

### Changed

- **BEHAVIOR CHANGE — fast path is at-least-once after a crash mid-step** (deep review 2026-07): a step that crashes mid-handler leaves an `__in_progress__` sentinel row in `block_outputs`. The flat-sequence (fast) path previously counted that sentinel as completion evidence: after the wedged instance was reclaimed, the step was skipped, downstream `{{ outputs.* }}` templates resolved to the sentinel's `{"_sentinel": true, ...}` payload, and the instance could reach `Completed` without the step's effect ever running. The sentinel is now excluded from the completed-block set (SQLite + Postgres), so recovery re-executes the step at the SAME attempt (`compute_attempt` resumes the in-flight attempt; the `execute_step_dry` memoization guard never serves the sentinel as a cached result) — the same at-least-once contract the tree evaluator already provided. This supersedes the 0.6.0 note that kept the sentinel counting as completed. Handlers must tolerate re-execution after a crash mid-step, which was already the documented requirement (`docs/ARCHITECTURE.md`: steps are idempotent at the engine level). Defense in depth: `build_outputs_shape` and the template-inspection endpoint now filter `__in_progress__`/`__retry__` rows so internal markers can never surface in `{{ outputs.* }}`. Regression tests: `crash_mid_step_reexecutes_step_after_reclaim`, `completed_block_ids_exclude_internal_markers` (SQLite + Postgres).

- **Dashboard navigation, loading, and tenant context**: operational surfaces are grouped by operator intent, page routes load on demand, API failures preserve server remediation text, and JSON API requests can carry `X-Tenant-Id`. Shared controls retain the dense desktop layout while meeting 44px mobile touch targets.

- **BREAKING — placement-bound handoff requests**: `POST /continuity/handoffs` now requires the `placement_decision_id` returned by the matching handoff preview, plus the same requirements, policy, and classification. This closes advisory-only and preview-to-dispatch bypasses; clients must preview immediately before requesting a handoff.

- **Contemporary Rust dependency and crate hygiene**: upgraded to Reqwest 0.13 and Tonic/Prost 0.14, centralized the supported Rust version across all crates, removed unused dependencies, narrowed the `orch8` facade's default feature surface, and pinned the audited upstream `object_store` fix for the affected `quick-xml` versions until its next release.
- **Async gRPC authentication**: replaced blocking authentication inside the async request path with a Tower layer that resolves root and tenant API keys asynchronously.

### Performance

- **Fast-path step dispatch fetches outputs once**: the `when` guard and `prepare_step` now share a single lazy `OutputsSnapshot` per step execution instead of each fetching the instance's full output history — same per-execution snapshot semantics as the tree evaluator, one less `get_all_outputs` round-trip per templated-and-guarded step.

- **Concurrent mobile outbox reads**: independent status, approval, delegation, and acknowledgement batches are loaded together for each sync cycle.
- **Concurrent workbench reads**: independent execution-tree, output, log, audit, and sequence reads now run concurrently; run comparisons load both sides concurrently and use set membership instead of quadratic path scans.
- **Bounded, deduplicated hot paths**: public webhooks now enforce a bounded per-peer/slug request rate; FCM access-token refreshes use single-flight caching; and mobile HTTP clients stream responses through hard size limits instead of buffering unbounded bodies.

### Security

- **Sandbox-only what-if evidence**: comparative runs discard scheduler-private outputs, normalize signal wakes to the virtual clock, block every unmocked handler, and persist only bounded summaries. Candidate patches and mocks cannot mutate the source sequence, production instance, effect receipts, or ownership history.

- **Effect-free historical replay**: checkpoint what-if and extracted contract execution now resume from durable prefix outputs inside an ephemeral engine. Missing downstream evidence invokes no production fallback and becomes an explicit offline replay failure; extracted contexts, sequence parameters, outputs, and evidence manifests pass through the platform redaction policy before being written.

- **Pre-provider duplicate-effect rejection**: configured at-most-once commit guards now reject duplicate request/destination fingerprints before provider invocation, including concurrent dispatch attempts. Only `effect_at_most_once` supports synchronous commit guarding; unsupported guard configurations fail validation instead of implying protection they cannot provide.

- **Fail-closed handoff placement**: handoffs without durable placement evidence cannot export, expired or draining runtime advertisements cannot receive new work, and any change that makes the selected runtime violate trust, hardware, connectivity, battery, cost, latency, requirements, policy, or ownership-epoch constraints invalidates dispatch before capsule bytes are emitted.

- **Fail-closed external effect retries**: a timeout, crash, or negative worker callback after durable dispatch no longer permits an ambiguous side effect to be sent again. Unknown effects require explicit evidence-backed resolution, duplicate continuity identities are rejected at both API and storage boundaries, and only the worker holding a task claim may settle its effect receipt.

- **Capsule-bound handoff acceptance**: ownership transfer now verifies that the proposed destination instance is the immutable import-ledger result for the handoff's capsule and destination runtime. A tenant-owned but unrelated paused instance can no longer be substituted during acceptance; integration coverage proves substitution fails while the authentic imported instance succeeds.

- **BREAKING — signed public webhooks**: `POST /webhooks/{slug}` now requires `x-orch8-signature: v1=<base64url HMAC-SHA256>` over the exact `timestamp.nonce.body` bytes. The former plaintext `x-trigger-secret` header is no longer accepted. Signatures bind the timestamp, nonce, and payload; timestamps have a bounded skew, nonces have strict syntax and durable single-use enforcement, and request bodies remain capped at 1 MiB.
- **Connect-time SSRF enforcement for mobile clients**: DNS answers are validated when establishing connections, redirects are disabled, and response bodies are streamed with strict caps to close DNS-rebinding and memory-exhaustion gaps.
- **Secret handling hardening**: push and publisher credentials use redacted secret wrappers, zeroize sensitive cached material where supported, and avoid leaking secrets through debug formatting. Push payload truncation is also UTF-8 safe.

## [0.6.0] — 2026-06-21

### Added

- **`orch8 dev` — Local Workflow Studio**: the dev command is now a full local development environment with five new capabilities: **`--server`** boots a complete HTTP API server backed by file-persistent SQLite (`.orch8/dev.db`) alongside the dev loop — the full REST API, Swagger UI, and health endpoints are available at `http://localhost:8080` (configurable via `--port`), running in insecure mode with permissive CORS for frictionless local development. **Embedded dashboard** serves the pre-built dashboard SPA from the binary itself — any path not matched by the API falls through to the SPA router, so navigating to `http://localhost:8080/` opens the dashboard with no separate process. **`--workflows <dir>`** watches a directory of `*.json` sequence files, loading all of them on startup and hot-reloading on change (mtime+size poll, same mechanism as the primary sequence file); this replaces the single-file workflow with a multi-sequence project layout. **`--auto-run`** automatically starts a new instance after each hot-reload, whether from the primary sequence file or from the workflows directory — useful for iterating on a sequence without manually re-triggering. The startup banner now shows a compact feature line (e.g. `server:8080, timers:virtual, workflows, auto-run`) so you can see at a glance what's active.

- **Step-scoped logs**: every step now has its own log stream, surfaced in the dashboard's per-execution **Logs** view (`GET /instances/{id}/logs`). Two sources feed it: **in-process** handler logs are captured by a `tracing` layer scoped to the `orch8.step` span — every event emitted while a handler runs is buffered and persisted to `step_logs` when the step's span closes, with **zero handler-side instrumentation**; and **external workers** attach `logs: [{ts, level, message}]` when completing or failing a task (`POST /workers/tasks/{id}/complete` and `.../fail`). Both land in the same store keyed by `(instance_id, block_id)`, so you can read exactly what a step logged whether it ran in-process or on a remote worker — without grepping aggregated server logs. (Postgres migration `052_step_logs.sql`; SQLite schema v18.)

- **`orch8 test replay` — recorded-run replay-diff**: replays a recorded run against a different sequence version under **virtual time** and diffs which blocks execute. The recorded run's per-block outputs are fed back verbatim (each step's handler is mocked to return what it returned originally), so the _new_ version's control flow runs against the _old_ run's data on an ephemeral in-process engine — no real handlers, no side effects, safe to run anywhere. The diff reports blocks the new version reaches that the recorded run didn't (`+ added`) and blocks the recorded run had that the new version skips (`- removed`), making the blast radius of a sequence refactor visible before you deploy it.

- **GitOps `orch8 sequence apply`**: a new CLI subcommand that diffs a local sequence JSON (or a directory of them) against the server and, on change, POSTs it with the **version bumped** — `unchanged` when the content matches, new sequence applied at v1, otherwise `server.version + 1`. The diff is content-only (blocks/interceptors/input_schema/sla/on_failure/on_cancel) so server-assigned identity (`id`/`version`/`created_at`) never causes a spurious apply, making it **idempotent** and safe to re-run. `--dry-run` shows what would change. A companion GitHub Action template (`docs/examples/github-action-sequence-apply.yml`) runs it on push to a `sequences/` dir, giving sequences a git-as-source-of-truth deploy flow.

- **Push-mode task dispatch**: a queue can be configured for `push` instead of the default `poll` — when a task is enqueued to it, the engine POSTs a **signed task envelope** (HMAC, the same scheme as outbound webhooks) to the queue's target URL, so workers receive work without polling. The durable `worker_tasks` row is still written, so completion is reported the usual way and a push failure just leaves the task pending (an operator can flip the queue back to `poll`). Configured per `(tenant, queue)` via `POST /queues/dispatch` (`mode`, `push_url`, optional `secret`), with `GET`/`DELETE` to manage; secrets are never echoed back. New `orch8_tasks_pushed_total` / `orch8_tasks_push_failed_total` metrics. Applied on both dispatch paths. (Postgres migration `051_queue_dispatch.sql`; SQLite schema v17.)

- **Worker version pinning**: a `(tenant, handler)` **min-version pin** — set via `POST /workers/version-pins` (`GET`/`DELETE` to manage) — makes the engine give **no tasks for that handler** to a worker reporting a version below the pin (workers already self-report `version` on poll). Lets an operator roll a fixed worker build out and stop older workers from picking up affected work, without touching the sequence. Versions compare numerically (`1.10.0 >= 1.9.0`, not a string compare; `"2"` == `"2.0.0"`) with a lexical fallback for non-numeric schemes; a worker reporting no version never satisfies a pin. Enforced on both the default and queue-scoped poll paths; lookup is best-effort (never blocks a poll on error). (Postgres migration `050_worker_version_pins.sql`; SQLite schema v16.)

- **Worker control channel**: an operator can queue control commands — `drain` (stop claiming new tasks, finish in-flight), `reload` (re-read config / re-register handlers), or `ping` (liveness probe) — for a specific worker. `POST /workers/commands` enqueues, `GET /workers/{worker_id}/commands` is the channel a worker polls (oldest-first), and `DELETE /workers/commands/{id}` acks a delivered command. Delivered via a dedicated endpoint rather than piggybacking the task-poll response, so the existing worker task-poll contract (and the SDK) is unchanged. The dashboard Workers page gains per-worker drain/reload/ping buttons. (Postgres migration `049_worker_commands.sql`; SQLite schema v15.)

- **Dynamic task-queue routing rules**: `POST/GET/DELETE /routing-rules` manage per-`(tenant, handler)` rules that override the queue an external-worker task lands on at **enqueue time** — so an operator can move a handler's traffic onto a dedicated worker queue without redeploying the sequence. Each rule has an optional `match_queue` (apply only when the task's declared queue equals this — i.e. remap queue X→Y), a `priority` (highest matching rule wins), and an `enabled` flag. Evaluated in both dispatch paths (fast-path and tree). Lookup is best-effort — a storage error falls back to the step's declared queue and never blocks dispatch. (Postgres migration `048_queue_routing_rules.sql`; SQLite schema v14.)

- **Loop/ForEach output compaction**: `retain_iterations: N` on a `Loop` or `ForEach` block bounds storage growth on long-running loops. A loop appends one output row per body step per iteration; without a bound a loop that runs for hours accumulates unbounded rows. When set, at each iteration boundary the engine keeps only the **N most recent** output rows per body block id and deletes the rest (recursing into nested composites), counting deletions in `orch8_loop_outputs_compacted_total`. Unset (the default) retains everything — fully backward compatible. Compaction is best-effort: a failure logs and the loop continues.

- **Webhook outbox**: an outbound webhook that exhausts all its retries is now **parked** in a `webhook_outbox` table instead of being silently dropped (the previous behavior — `orch8_webhooks_failed_total` ticked and the event was lost). `GET /webhooks/outbox` lists parked deliveries (url, event type, attempts, last error); `POST /webhooks/outbox/{id}/redeliver` runs a fresh signed send-with-retry pass and removes the row on success (or returns **502** and keeps it parked on failure); `DELETE /webhooks/outbox/{id}` discards one. A new `orch8_webhooks_parked_total` metric counts parkings. The engine wires the outbox sink once at scheduler startup (`init_outbox`), so parking is transparent to every emit site. The dashboard Operations page gains a "Webhook outbox" section with redeliver/discard. (Postgres migration `047_webhook_outbox.sql`; SQLite schema v13.)

- **Parent/child execution navigation**: `GET /instances/{id}/children` lists the sub-sequence instances a given instance spawned (those whose `parent_instance_id` matches). `parent_instance_id` was already on every instance response; the dashboard InstanceDetail now renders an "↑ parent" breadcrumb link when the instance is a child, and a "Child executions" table linking to each sub-execution — so a fan-out of sub-sequences is navigable in both directions instead of being a flat, disconnected list.

- **Batch actions by filter**: `POST /instances/batch-action` applies one control action — `retry`, `pause`, `resume`, `cancel`, or `signal` — to every instance matching a filter (`tenant_id` required; supports `namespace`, `sequence_id`, `states`, and the indexed `metadata` equality map). `dry_run: true` returns the match count without applying; `limit` caps the blast radius (default 1000, max 10000). The response reports `matched`/`applied`/`skipped`/`failed`, and every applied action writes a `batch_action` audit-log entry. `retry` re-runs `Failed` instances (clears the stale tree + sentinel outputs); the rest enqueue the matching signal atomically (terminal targets are skipped, not failed). The dashboard Executions page gains a batch-action bar over the current filter with a match-count preview before applying.

- **Sequence cleanup hooks (`on_failure` / `on_cancel`)**: a sequence may declare best-effort cleanup block lists that run when an instance reaches terminal `Failed` / `Cancelled`. Each top-level step block is dispatched once with the instance's final context; **errors are swallowed** (the instance is already terminal — cleanup must never resurrect or wedge it). `on_failure` fires from every failure path (fast-path step failure and tree-evaluation failure); `on_cancel` fires from both signal-driven cancellation and evaluation-completed cancellation. Answers the HN complaint that when a workflow dies "the world just seems to die" with no chance to release a lock or send a notification. (v1 runs step blocks only; non-step blocks are skipped with a warning. Postgres folds the lists into the `definition` JSON blob, no migration; SQLite adds `on_failure`/`on_cancel` columns, schema v12.)

- **Stuck-instance / SLA breach alerts**: a sequence may declare an alert-only `sla` policy — `max_runtime` (wall-clock lifetime from `created_at`) and/or `max_step_runtime` (current step's runtime). Every tick, a bounded sweep over active instances (`Scheduled`/`Running`/`Waiting`/`Paused`) emits an `instance.sla_breached` webhook and increments `orch8_sla_breached_total{type=max_runtime|max_step_runtime}` when a bound is exceeded — **once per breach**, de-duplicated by a reserved `_sla:*` sentinel block output. The instance is **never** failed or paused (alert-only; contrast `deadline` on a step, which fails it). InstanceDetail shows an "SLA breached" badge + a breach panel; the sweep skips all per-instance work when no instances are active. Answers the HN complaint that a stuck workflow "just seems to die" with no signal. (Postgres: `sla` folded into the sequence `definition` JSON blob, no migration. SQLite: `sla` column, schema v11.)

- **Indexed metadata search**: `GET /instances?metadata.<key>=<value>` filters the instance list by top-level `metadata` keys — repeatable params AND together (`?metadata.env=prod&metadata.team=core`). On Postgres this is a JSONB containment (`@>`) query served by the **already-present GIN index** on `metadata` (`idx_instances_metadata`, `jsonb_path_ops`) — no external search index needed. On SQLite it falls back to `json_extract` text-equality with the key bound as a quoted JSON-path member (literal top-level match, mirroring Postgres containment). String-equality semantics. The dashboard Executions page gains a metadata key/value filter pair. No migration needed — the index has existed since `009_create_indexes.sql`.

- **Cron next-fires preview + schedule UI**: new `GET /cron/{id}/next-fires?n=5` (max 50) returns the upcoming fire instants (UTC) for a schedule, computed by iterating the DST-correct `calculate_next_fire_after` — each instant is fed back as the next "after" bound, so gap occurrences clamp and fall-back ambiguity fires once, exactly as the engine will. The dashboard Cron page gains an expandable row per schedule showing the next 5 fires rendered in the schedule's own timezone (with the UTC instant alongside), plus the schedule's `overlap_policy` and a skipped-fires count/last-skip badge. Pause/resume was already wired (the `enabled` toggle). Lets operators verify a schedule before trusting it.

- **Dashboard: Run a sequence**: the Sequence detail page now has a **Run** button (active versions only) that opens an inline `context.data` JSON editor and starts a new instance via `POST /instances`, then navigates straight to the new Instance detail page. When the sequence declares an `input_schema`, the editor is pre-shaped from the schema's property defaults (or type-appropriate empties), and a payload that fails validation surfaces the engine's 422 inline. Closes the "no way to start a run from the UI" gap. Pairs with `input_schema`.

- **Sequence `input_schema` + create-time validation**: a sequence may declare an optional `input_schema` (a JSON Schema object). When present, `context.data` of every new instance is validated against it at create time — both the single `POST /instances` and batch create reject a malformed payload with **422 Unprocessable Entity** (with JSON-pointer paths for each violation) before the instance is persisted, so bad input never reaches the engine. The schema itself is checked for well-formedness at sequence-create time (**400** on a broken schema), not on the first instance. A corrupt stored schema fails open (logged, validation skipped) rather than wedging the sequence. The schema also doubles as the contract the dashboard renders a Run form from.

- **Cron overlap policies + skip metric**: `overlap_policy` on `CronSchedule` controls what happens when a fire is due while a previous run from the same schedule is still active — `allow` (default, unchanged behavior), `skip` (count it: `skipped_fires` + `last_skipped_at` on the schedule, `orch8_cron_skipped_total` metric), `buffer_one` (defer until the previous run finishes, then fire once), `cancel_previous` (cancel still-active runs, then fire). Previous runs are attributed via a `metadata.cron_schedule_id` stamp the cron loop now writes on every fire. (migration 046, SQLite schema v9)

- **Environment banner**: `ORCH8_ENV_LABEL` + `ORCH8_ENV_COLOR` render a colored banner strip across the dashboard (e.g. a red `PRODUCTION` ribbon), served by the new unauthenticated `GET /info` endpoint alongside the engine version.

- **DST-correct cron schedules**: explicit, unit-tested semantics for both DST edges. Nonexistent local times (spring forward — a 02:30 schedule on the day 02:00 jumps to 03:00) fire at the **first valid instant after the gap** instead of silently skipping the day; ambiguous local times (fall back) fire **once**, at the first occurrence. Gap detection re-evaluates the expression against a fixed offset frozen at "now" and clamps occurrences that fall inside the gap. Tested against both hemispheres (`America/New_York`, `America/Santiago`) under virtual time.

- **Signal injection on resume-from and fork**: both `POST /instances/{id}/resume-from/{block_id}` and `POST /instances/{id}/fork` accept an optional `signals: [{signal_type, payload}]` array, enqueued before the instance becomes claimable — resume-from enqueues before the wake transition, fork now creates the clone un-claimable (`next_fire_at` unset), seeds outputs and signals, then arms it. This removes the race window of the separate "reset, then signal" two-call pattern — and as a side effect closes a pre-existing fork race where the scheduler could claim a fork before its seeded outputs landed.

- **Worker fleet introspection**: `GET /workers` — every external worker that has polled the engine, aggregated per worker id with liveness (`alive` = polled within `alive_within_secs`, default 60), served handler names, polled queues, optional self-reported `version` (new optional field on both poll request bodies), in-flight claimed-task count, and `last_seen_at`. `GET /handlers` — catalog of built-in (in-process) handler names plus every handler name seen on the worker registry. Registrations are upserted on every poll (one row per `worker_id` + `handler_name`, best-effort — a registry write failure never fails the poll) and are tenant-scoped: tenant-scoped callers see their own workers plus unscoped ones. New dashboard **Workers** page with liveness dots, handler/queue badges, stale-worker toggle, and the handler catalog. Answers the question "is my worker alive and what can it run?"

- **`orch8` embeddable crate** (#64): durable execution as a Rust library — `orch8::Engine::builder().storage(Storage::sqlite("app.db")).handler("name", |ctx| async { … }).build().await`. A curated facade over the engine (internals stay free to churn behind it): `start()` runs the tick loop on the **host's** tokio runtime, `shutdown()` drains gracefully, `tick_once()` supports manual-tick test harnesses; sequence/instance CRUD (`upsert_sequence` is create-or-get per immutable version), `send_signal`, optional `.clock(...)` for virtual time. Three examples: `quickstart`, `kill_resistant` (instance survives process death and resumes on restart), `embedded_axum`. Not yet published to crates.io (`publish = false`).
- **`orch8 dev`** (#70): local dev loop — ephemeral in-process engine (in-memory SQLite via the facade crate), loads `sequence.json`, creates an instance, drives fast ticks with live step-by-step output. `--skip-timers` injects a `ManualClock` and advances it to the next `next_fire_at` whenever a tick is idle — **a 3-day delay completes in milliseconds**. Hot reload via zero-dep mtime poll (valid edits upsert a new immutable version + fresh instance; invalid JSON keeps the old one running), `--mock handler='{json}'` stub handlers with a hint when a step fails on an unregistered handler, `--dry-run`, `--once` (exit 0/1 for CI smoke tests), graceful Ctrl-C with session summary.
- **`Clock` trait — virtual time** (#65): scheduling-time decisions (due-instance claiming, delay/send-window/rate-limit/backoff `next_fire_at`, SLA + human-input timeouts, cron) now read from a `Clock` injected via `SchedulerConfig.clock` (`SystemClock` default — byte-identical behavior; `ManualClock` for tests/tooling). No public signature changed; no storage SQL changed (claim queries already bind app-side timestamps). Record stamps stay on real time; boundary documented in `orch8_types::clock`. Also fixes a real fast-path bug: duration delays were re-applied on every claim, so a delayed step could never execute — now tracked via a `_delay_until` marker.
- **Execution timeline + fork** (#67): because state-at-every-step is data (snapshots, not an event log), time travel is CRUD. `GET /instances/{id}/timeline` — chronological per-block entries (`block_id`, `attempt`, `completed_at`, `output`/`output_ref`, sentinels flagged not hidden) + state transitions, paginated, `?include_outputs=false`. `POST /instances/{id}/fork` — clone an instance into a sandbox: pre-fork block outputs copied (inline only; artifact-backed blocks go to the re-run set — keys are instance-owned), optional context patch, **`dry_run` defaults to true** so forks can't re-fire side effects, metadata records `{forked_from, forked_at_block}`, source untouched, allowed from any state.
- **Streaming `llm_call`** (#69): `stream: true` consumes the provider's SSE stream (OpenAI incl. `stream_options.include_usage` + tool-call deltas; Anthropic event-stream rebuild through the existing normalizer with error-event taxonomy) with an inter-chunk idle timeout (default 30 s → Retryable). The durable step output is exactly equal to the non-streaming path, usage included. Live `{"type":"llm_delta"}` events are forwarded to `GET /instances/{id}/stream` subscribers via a new per-instance broadcast `StreamBus` (lazy, dropped with the last subscriber, zero cost when nobody listens). `stream` + `response_schema` falls back to non-streaming with a warning (repair needs complete responses).
- **Activepieces polling triggers** (#68): "when a Stripe payment fails → start a durable sequence." New `TriggerType::ActivepiecesPoll` rides the existing triggers table + sync loop; the sidecar gains `POST /poll` (loads the piece, seeds `TriggerContext.store` from the persisted cursor, calls `trigger.run()`, returns `{items, state}` — matching AP's `pollingHelper` contract). One instance per item via the same path as manual trigger fire; cursor persists only after all items create instances (at-least-once); failures record `last_error`/`consecutive_failures` on a separate `trigger_poll_state` row and never kill the loop. Migration `044_trigger_poll_state.sql`. Webhook-strategy triggers rejected (deliberately deferred). Real pieces need only `npm install` into the sidecar.
- **OTLP trace export** (#66): set `ORCH8_OTLP_ENDPOINT` (`[telemetry] otlp_endpoint`) to export traces (gRPC, otel 0.29 line pinned to the workspace's tonic 0.12); zero behavior change when unset. New `orch8.step` span around handler invocation on both dispatch paths (`instance_id`, `block_id`, `handler`, `tenant_id`, `attempt` — identity only); the `gen_ai.client.inference` event rides inside it, so Langfuse/Datadog/Grafana get GenAI semantics out of the box. Exporter self-feedback filtered; flush on shutdown; default-on `otlp` cargo feature with a no-op mirror.
- **Dashboard: Usage page + template picker** (#63): new `/usage` page (estimated spend headline labeled "est." with list-price tooltip, per-model cost table, token totals) and a "New sequence" flow with a template card grid (blank + the 5 CLI templates, drift-guarded against `docs/agent-patterns/`) pre-filling the JSON editor. Dashboard gains `typecheck`/`test` scripts.
- **Budget-governed instances** (#60): an instance may carry an optional `budget` (`max_input_tokens`, `max_output_tokens`, `max_total_tokens`, `max_steps`). On every scheduler claim the recorded LLM token usage (from `usage_events` — exact token counts, not dollar estimates) and the executed-step counter are checked; on breach the instance is **paused instead of continuing to spend**, with `metadata.paused_reason = "budget_exceeded"` and a machine-readable `budget_breach` (`limit`, `limit_value`, `actual`) written _before_ the transition. Resume via the existing `PATCH /instances/{id}/state` (Paused → Scheduled); a still-exceeded instance gets one more tick and re-pauses (documented v1 semantics — Paused leaves the claim set, so no tick spin). Cost: one aggregate query per claim only when token limits are set; step limits use the in-memory runtime counter; budgetless instances take zero extra queries. `budget` is accepted on single + batch instance create and echoed on reads. Child instances do not inherit the parent's budget (v1). Postgres migration `043_instance_budget.sql`; SQLite bundled schema v8.
- **`response_schema` on `llm_call`** (#58): validated structured output with bounded auto-repair. The assistant response is JSON-extracted (markdown fences and surrounding prose tolerated; string-literal-aware balanced-brace fallback) and validated against the supplied JSON Schema; on failure a repair turn (raw response + corrective user message listing the validation errors) re-calls the **same** provider, up to `max_repair_attempts` (default 2, cap 5). The schema is compiled once per step _before_ any provider call — an invalid schema is a `Permanent` config error with zero tokens burned (enforced even in dry-run). Inside provider failover, repair exhaustion fails over to the next provider; all-providers-failed surfaces `{validation_errors, last_response}` in the permanent error. On success the validated top-level fields merge into the output (existing keys win) plus `schema_valid: true` / `repair_attempts: n`; token usage is **summed across repair calls** so recorded cost reflects the full spend. For OpenAI-compatible providers `response_format: json_object` is injected when unset. Built on `jsonschema` with `default-features = false` — remote `$ref` resolution is deliberately unsupported (SSRF hazard for workflow-supplied schemas).
- **Multimodal `llm_call` — images via the artifact store** (#62): message `content` may be an array of blocks — `{"type":"text"}`, `{"type":"image","artifact":"<key>"}` (same ref tolerance as `blob_get`: bare key / `{key}` / `{artifact:{key}}`), or inline base64 `{"type":"image","data":…,"media_type":…}`. Images resolve once per step (after the dry-run skip — no storage reads in dry-run; before failover/schema paths so every provider attempt reuses the fetched bytes) and convert at request-build time to OpenAI `image_url` data URLs or Anthropic base64 `source` blocks. Plain-string content is byte-for-byte unchanged. Missing artifact or oversized image (20 MiB cap, lowerable via `max_image_bytes`) fails permanently with zero provider calls. Resolution enforces the same per-instance artifact ownership guard as `blob_get`/`tool_call`, so images cannot read other instances' artifacts.
- **MCP server mode** (#61): `POST /api/v1/mcp` exposes Orch8 as a Model Context Protocol **server** (streamable HTTP, hand-rolled JSON-RPC 2.0 — zero new deps, mirroring the engine's own MCP client vocabulary), so Claude Code / Cursor / any MCP client can launch and supervise durable workflows. 8 tools, each with a JSON Schema `inputSchema`: `list_sequences`, `create_instance` (by id or name, with first-class `budget`), `get_instance_status`, `get_instance_outputs`, `send_signal`, `retry_instance`, `list_dlq`, `get_usage`. Tools invoke the REST handler functions directly and decode their responses, so tenant enforcement, validation, and status semantics cannot drift between the REST and MCP surfaces. Domain failures return `isError: true` tool results; protocol violations return JSON-RPC errors (-32700/-32600/-32601/-32602) over HTTP 200. v1 is stateless single-message POSTs (SSE streaming and `Mcp-Session-Id` sessions deferred); inherits API-key auth + tenant middleware like every sibling route.
- **Resume-from-block (DLQ surgery)** (#59): `POST /instances/{id}/resume-from/{block_id}` re-runs a Failed/Paused/Completed/Cancelled instance from any top-level block — optionally patching `context.data` first (shallow per-top-level-key merge, size-checked). Wipes outputs for the target block, all later top-level blocks, and everything nested inside those composites; retry/in-progress sentinels live in `block_outputs` so the batch delete clears them, and stale `worker_tasks` rows are purged so external-worker steps can't strand in Waiting. Earlier outputs are preserved and skipped on re-execution. Transitions to `Scheduled` with `next_fire_at = now`; tenant-scoped (cross-tenant → 404).
- **LLM cost estimates in `GET /usage`** (#56): each per-`(kind, model)` aggregate now carries `cost_usd` (null for unknown models) plus window-wide `total_cost_usd` and `cost_is_estimate: true`. Backed by a static pricing table (~45 model families, USD per 1M tokens) with case-insensitive longest-prefix matching (word-boundary aware: `gpt-4o-2024-08-06` → `gpt-4o`, but `gpt-4o-mini` never falls back to `gpt-4o`) and provider-path normalization (`anthropic/claude-…`). Override or extend via `ORCH8_MODEL_PRICING` (JSON, merged over defaults). Token counts remain the exact source of truth; dollars are labeled estimates (list prices — no caching/batch discounts).
- **CLI template gallery** (#57): `orch8 init <dir> --template <name>` scaffolds from a built-in template, and `orch8 templates list` / `orch8 templates show <name>` browse them. Five templates embedded at compile time: `default`, `react-loop`, `tool-calling-pipeline`, `guardrail-validation`, `multi-agent-delegation` (the agent-pattern JSONs from `docs/agent-patterns/`). Unknown names fail before touching the filesystem, listing the available templates. Every embedded template is test-guaranteed to parse (JSON + typed `BlockDefinition` deserialization).
- **`gen_ai.*` telemetry on `llm_call`** (#62): successful calls (single-provider and failover paths) emit a structured `tracing` event `gen_ai.client.inference` with OTel GenAI semantic-convention fields — `gen_ai.operation.name`, `gen_ai.system`, `gen_ai.request.model`, `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`. No new dependencies or exporter; any subscriber (JSON logs today, OTLP layer later) can consume them.

- **Artifact HTTP endpoints**: `GET /instances/{id}/artifacts` lists an instance's artifacts (`{key, size, uri}`); `GET /artifacts/{key}` streams the raw bytes (optional `?content_type=` overrides the response type). Both are tenant-scoped via the owning instance — a cross-tenant request gets the same `404` as a missing one, so artifacts can't be probed across tenants. Unblocks a control-plane artifacts viewer.
- **LLM token-usage capture** (`usage_events`): `llm_call` (and `agent`, which calls it) records token usage after each successful call — normalizing the OpenAI (`prompt_tokens`/`completion_tokens`) and Anthropic (`input_tokens`/`output_tokens`) shapes — into structured `usage_events` rows (`tenant_id`, `instance_id`, `block_id`, `kind="llm_tokens"`, `model`, token counts). Best-effort: a recording failure never fails the step. `GET /usage?start=&end=` returns per-`(kind, model)` totals for the tenant (header-scoped callers see only their own). Unblocks a cost dashboard.
- **`mcp_call` handler**: native Model Context Protocol client over the Streamable HTTP transport. Performs the `initialize` → `notifications/initialized` → request handshake per call, supports `tools/call` and `tools/list`, parses both `application/json` and `text/event-stream` (SSE) responses, and honors `Mcp-Session-Id`. Because it runs as a durable step, MCP tool calls inherit retry, rate-limiting, circuit-breaker, and crash-recovery semantics — a tool reporting `isError: true` surfaces as `is_error` rather than failing the step.
- **`agent` handler**: a native, durable ReAct loop. Drives reason → act → observe over `llm_call` (10 providers + failover) and `tool_call`/`mcp_call` until the model stops requesting tools or `max_iterations` is hit. Tool errors become observations so the model can self-correct.
- **Agent memory handlers** (`embed`, `memory_store`, `memory_search`): durable, semantically-searchable memory built on the existing instance KV store. Cosine ranking runs in pure Rust — no pgvector/sqlite-vec extension — so memory also works offline on the mobile (SQLite) backend.
- **`mcp_call` named-server resolution**: a step may reference `server: "<name>"` instead of a raw `url`; the endpoint (and optional `token`/`headers`) is resolved from the read-only `context.config.mcp_servers` registry. Engine-local and offline — the managed multi-tenant catalog remains a cloud concern.
- **`agent` durable checkpointing**: after each completed iteration the loop persists its progress (conversation + iteration counter) to the instance KV, so a crash/retry resumes from the last completed iteration instead of re-running (and re-paying for) earlier turns.
- **`agent` tool auto-discovery**: when no `tools` schema is supplied and `tool_dispatch.type == "mcp"`, the agent calls `tools/list` and forwards the discovered schema to the model.
- **`agent` auto-memory** (`auto_memory`): semantically recalls prior memories for the goal and prepends them as context before the run, and stores the final answer after — wiring the memory handlers into the loop.
- **Durable artifacts**: a generic binary-blob primitive (`ArtifactRef` + `ResourceStore::{put,get,delete,list}_artifact`) backed by [`object_store`]. Bytes live out-of-band; a small JSON ref travels in step outputs (survives checkpoint/replay). Backends: **local filesystem**, **S3-compatible** (AWS S3 / Cloudflare R2 / MinIO), configured via `ORCH8_ARTIFACT_BACKEND` / `[artifacts]`. In-memory is intentionally not a production backend (it would break durability). Artifact bytes are **encrypted at rest (AES-256-GCM)** by the `EncryptingStorage` wrapper before reaching the object store — independent of bucket SSE. Encrypted blobs carry a magic header so reads are self-describing: any blob written _before_ encryption was enabled is returned as-is rather than failing to decrypt, and `ArtifactRef.size` reports the plaintext length. Cleanup capability via `ResourceStore::delete_instance_artifacts(instance_id)` (list + delete); for S3/R2 also set a bucket lifecycle policy.
  - **Local backend durability caveat**: the local filesystem backend is durable **only on a persistent volume**. On ephemeral container filesystems (Cloud Run, k8s without a PVC) artifacts are lost on restart — the server now logs a startup `WARN` and **requires an absolute `artifacts.path`**. Use the S3 backend for cloud deployments.
  - **Automatic retention sweeper**: set `ORCH8_ARTIFACT_RETENTION_SECS` (`engine.artifact_retention_secs`, default `0` = disabled) to have the background GC delete the artifacts of instances that have been in a terminal state longer than the window. Bounded per tick, idempotent (an `_artifacts_gced` instance marker prevents re-scanning), and surfaced via `orch8_gc_artifacts_{deleted,errors}_total`. Disabled by default so artifacts are never deleted unless you opt in.
- **Binary I/O on `tool_call`**: `response_as: "artifact"` captures a (2xx) response body as a durable artifact; `body_artifact` (+ optional `upload: { mode: "multipart", … }`) uploads an artifact's bytes as the request body (raw or multipart). Generic — composes into image generation, asset fetch, and media upload without any provider-specific handler.
- **Dry-run mode**: pass `dry_run: true` when creating an instance (per-run, so _any_ sequence can be run dry). Side-effecting steps — `tool_call`, `llm_call`, `mcp_call`, `agent`, `emit_event`, `send_signal`, `embed`/`memory_store`/`memory_search`, `self_modify`, and the Activepieces/gRPC plugins — run their **pure validation first** (URL/SSRF safety, API-key presence, `tool_name`, trigger resolution incl. tenant + target sequence, target-instance existence, block-definition validity) and only then skip the real effect, returning **one canonical envelope**: `{ "dry_run": true, "handler": <name>, "would": <skipped effect>, …<success-shape with empty values> }` so downstream templates resolve and a green dry-run actually means the step is well-formed. Control flow, templating and branching execute for real; `human_review` skips its outbound notification and, by default, keeps its pending/pause gate. Pass `dry_run_auto_approve: true` (alongside `dry_run`) to auto-resolve human gates with the default (first) choice so the simulation flows through and exercises post-gate steps. The flag lives in the per-instance `RuntimeContext` (queryable on the instance, logged at creation, survives checkpoint/replay) and propagates to spawned sub-sequence children, so nothing leaves the box. **Dry-run is part of the idempotency identity** — a real run reusing a dry-run's `idempotency_key` is _not_ deduplicated to the simulation.
  - **Rollback caveat**: `dry_run` lives in the serialized instance context; rolling the binary back to a pre-dry-run version drops the flag (serde ignores unknown fields), so in-flight dry-run instances would execute their remaining steps **for real**. Drain dry-run instances before downgrading.
- **`blob_put` / `blob_get` handlers**: first-class step access to the durable-artifact primitive (previously reachable only via `tool_call`). `blob_put` stores `text` or `data` (base64) and returns an `ArtifactRef`; `blob_get` reads it back as `base64` or `utf8`. Size-guarded (`max_size_bytes`, default 25 MiB), dry-run aware, and accepts a `ref` as a bare key string, `{ "key": … }`, or the `{ "artifact": { … } }` wrapper that `blob_put`/`tool_call` emit — so bytes pass between steps via `{{outputs.<id>.artifact}}`. Makes binary pipelines (LLM → image → store → publish) expressible without a provider-specific handler. **Requires an artifact backend** to be configured (see _Durable artifacts_); fails permanently with `Unsupported` otherwise.
- **Signed outbound webhooks**: `webhooks.secret` (a redacted `SecretString`) signs every delivery Stripe/GitHub-style — `X-Orch8-Timestamp` + `X-Orch8-Signature: sha256=HMAC-SHA256(secret, "{timestamp}.{body}")` — so receivers can verify authenticity and reject replays. Mirrors the inbound trigger-secret model in the outbound direction; deliveries stay unsigned (unchanged) when no secret is set. Builds on the existing durable retry/backoff delivery path.
- **Per-tenant API keys**: admin-only endpoints (`POST /api-keys`, `GET /api-keys`, `DELETE /api-keys/{id}`) mint, list, and revoke scoped authentication keys. Each key is bound to exactly one tenant; the plaintext secret (shown once at creation) is never stored — only its SHA-256 hash is persisted. Per-tenant keys authenticate via the same `x-api-key` header but ignore `X-Tenant-Id` (the tenant is taken from the key record), preventing header spoofing across tenants.
- **`last_used_at` tracking for API keys**: every successful authentication with a per-tenant key updates `last_used_at` via a fire-and-forget async write, giving operators an audit trail for stale-key rotation.
- **gRPC per-tenant API key parity**: the gRPC interceptor (`Orch8GrpcService`) now resolves per-tenant keys by hash against storage, matching the HTTP middleware contract. Root key remains unscoped; per-tenant keys reject mismatched `x-tenant-id` metadata with `PermissionDenied`.

### Changed

- **Instance state machine — terminal escape hatch** (#59): `Completed → Scheduled` and `Cancelled → Scheduled` are now valid transitions (required by resume-from-block). Side effect: `PATCH /instances/{id}/state` can also re-schedule completed/cancelled instances. All other exits from terminal states remain invalid; `is_terminal()` is unchanged.
- **`StorageError` taxonomy**: split the catch-all `Unsupported` into permanent `Unsupported` (not configured / not supported → maps to a non-retryable step error and HTTP 500) vs transient `Backend` (object-store network/throttle failure → retryable, HTTP 503). Fixes artifact misconfiguration retrying forever.
- `tool_call` `response_as:"artifact"` with a non-idempotent method requires an idempotent endpoint: if the artifact store fails _after_ a successful request, the step retries and re-sends.
- **Secure-by-default tenant isolation**: `require_tenant_header` now defaults to `true` (was `false`). Disabling it still works for single-tenant deployments but the server logs a loud `WARN` at startup when auth is enabled.
- **Encryption fail-closed**: the server now refuses to start if no encryption key is configured, unless `--insecure` is explicitly passed. A missing key previously stored credentials and `context.data` in plaintext silently.
- **Unified step-dispatch internals**: the flat-sequence (`scheduler::step_exec`) and tree-evaluator (`handlers::step_block`) dispatch paths now share one `prepare_step` (context snapshot → templates → credentials → cache key, with its failure logging) and one `breaker_preflight` (circuit-breaker open/fallback/defer decision). The two ~150-line preambles were previously hand-mirrored and drifted; they are now single-sourced, with each path keeping only its own node-level vs instance-level failure transition.

### Fixed

- **`wait_for_input` timeout baseline reset on every wake** (deep review 2026-06): the flat-path scheduler re-stamped `current_step_started_at` on _every_ entry into a step, so a Waiting instance woken by the deadline sweep reset its own timeout baseline — the timeout only ever fired through a stale-snapshot accident (the gate check read the claim-time instance, not the fresh stamp). That same staleness fired gates _prematurely_: a gate reached after a slow earlier step inherited that step's stamp and could time out on first entry. The stamp is now first-entry-only and the gate check evaluates against the durable per-step baseline. On the tree path the gate now uses the node's own `started_at` (the shared `current_step_started_at` slot is overwritten by parallel branches). Regression test: `wait_for_input_baseline_survives_reentry`.
- **Deadline sweep woke instances on the wrong step's timeout**: `process_waiting_deadlines` checked every `wait_for_input` step in the sequence against the _current_ step's start time, so a sequence with two or more human gates churned through spurious wake/re-park cycles (one per tick) while waiting on a later gate. The wake check now requires `runtime.current_step` to match the step being checked.
- **Concurrency-limit enforcement scrambled claim priority**: deferring over-limit instances used `swap_remove`, which pulls tail elements into the holes — surviving instances lost the priority order `claim_due_instances` established (deferring indices [1,3] from `[A,B,C,D,E]` yielded `[A,E,C]`). Replaced with order-preserving filtering. Regression test: `enforce_concurrency_limits_preserves_claim_order`.
- **SQLite `recover_stale_instances` left recovered instances unclaimable**: unlike Postgres, the SQLite recovery UPDATE did not reset `next_fire_at`, so a wedged instance carrying a far-future fire time stayed parked until that time naturally arrived after recovery. Now resets `next_fire_at = now` (parity with Postgres). Regression test: `recover_stale_resets_next_fire_at`.
- **SQLite node `started_at` overwritten on re-dispatch**: `update_node_state`, `update_nodes_state`, and `batch_activate_nodes` lacked the `COALESCE(started_at, …)` guard the Postgres backend documents and applies, so any Waiting→Running re-dispatch (worker retry, wake) clobbered the node's original start time — corrupting per-step latency metrics and the tree-path `wait_for_input` baseline. Regression tests: `update_node_state_preserves_started_at_on_redispatch`, `batch_node_updates_preserve_started_at`.
- **SQLite read-then-write races under DEFERRED transactions**: `claim_worker_tasks_from_queue(_for_tenant)` could hand the same pending task to two concurrent pollers, and concurrent `merge_context_data` calls could silently drop each other's keys — both did SELECT-then-UPDATE inside sqlx's default `BEGIN DEFERRED`, where concurrent reads don't serialize. Both now use the `BEGIN IMMEDIATE` convention already established by `claim_due` / `workers::claim`; `create_instance_with_dedupe` was converted too (its unique constraint already protected correctness, but DEFERRED upgrades could fail with `SQLITE_BUSY_SNAPSHOT` instead of cleanly serialising). Regression tests: `concurrent_queue_claims_do_not_double_claim`, `concurrent_context_merges_lose_no_keys`.
- **SSE output stream skipped same-millisecond outputs**: the `/instances/{id}/stream` poll cursor used a strict `created_at >` bound, so when a batch of step outputs shared the cursor's exact timestamp, everything at that timestamp beyond the first poll was never delivered. The storage bound is now inclusive (`>=`) and the stream deduplicates boundary rows by output id. Regression test: `outputs_after_created_at_includes_cursor_timestamp`.
- **Mobile sync `upsert_sequence` swallowed delete failures**: a failed `delete_sequence` was discarded with `let _ =`, after which `create_sequence` either violated the unique constraint or left duplicate rows while the sync reported success. The delete error now propagates.
- **Tree-path step counter lost increments**: the tree evaluator bumped `total_steps_executed` via a non-atomic read-modify-write that also swallowed `get_instance` errors with `.ok().flatten()` — two steps completing in the same tick could lose an increment (under-counting `max_steps_per_instance` enforcement). Now uses the same atomic `increment_total_steps` as the flat path.
- **Webhook OpenAPI contract mismatch**: `POST /webhooks/{slug}` documented `201 Created` but has always returned `202 Accepted`; the spec now matches the implementation.
- **`orch8 init` scaffold was invalid against the engine wire format** (#57): the generated `sequence.json` used `"type": "Step"` (block tags are snake_case `step`) and `"delay": "5s"` (`DelaySpec` requires `{"duration": <ms>}`), so the documented first-run sequence was rejected by `POST /sequences`. The default template now produces a sequence the engine actually accepts.
- **Wide-`send_window` e2e test failed nightly between 23:00–24:00 UTC**: `end_hour` is exclusive and sequence validation rejects `start_hour == end_hour` (which the scheduler would treat as a 24h window), so a full-day window is inexpressible and the test's 0–23 window excluded the last hour of the day. The test now uses a wide wrapping window centered on the current UTC hour. The validation/runtime disagreement on `start == end` is left as a known inconsistency.
- **Infinite retry on the fast path (never reached the DLQ)**: a retryable step failure in the flat-sequence scheduler deleted _all_ of the block's outputs without persisting a retry marker, so `compute_attempt` reset to `0` every tick and `attempt >= max_attempts` was never true — the step retried forever and never failed the instance. The fast path now writes a `__retry__` marker (mirroring the tree evaluator) so the attempt counter advances and the instance fails after `max_attempts`. Retry markers are excluded from the completed-block set (SQLite + Postgres) so the block still re-executes, while the `__in_progress__` crash-recovery sentinel still counts as completed. _(Superseded after 0.6.0: the sentinel no longer counts as completed either — crash recovery re-executes the step, making the fast path at-least-once like the tree path. See Unreleased.)_
- **Response-body OOM**: `http_request` and `tool_call` checked `Content-Length` (trivially omitted by a chunked response) and then buffered the _entire_ body before the post-read size check, so an endpoint streaming gigabytes could OOM the worker. Both now stream with a hard 10 MB cap that aborts mid-stream, bounding peak memory.
- **Silently stranded instances**: when no concurrency permit was available (or when re-arming a signalled instance), the scheduler dropped the result of the `Running → Scheduled` deferral write with `let _ = …`. If that write failed the row stayed `Running` and was never re-claimed, with no log. Both paths now `warn!` on failure so a stuck instance is observable.
- **Mobile sync silently no-op'd under encryption** (security review 2026-06): `EncryptingStorage`'s `MobileSyncStore` impl was empty `{}`, so it inherited the trait's no-op default methods — on any encryption-enabled server (the fail-closed production default) every mobile device/status/approval/command read returned empty and every write was discarded. The wrapper now delegates all mobile methods to the inner backend (and encrypts command payloads, see Security). Regression test: `mobile_methods_delegate_not_noop`.
- **gRPC `update_context` / `complete_task` bypassed the context-size cap** (security review 2026-06): the HTTP path enforces `max_context_bytes` via `check_size`, but the gRPC handlers only had the 10 MB raw-JSON guard — a gRPC client could grow an instance's context past the configured semantic limit, and that bloated context then rides every scheduler claim. The gRPC service now carries `max_context_bytes` (wired from `config.engine`) and validates context size on `update_context` and after the worker-output merge in `complete_task`.
- **gRPC `get_sequence_by_name` missing post-fetch tenant check** (security review 2026-06): every other `get_*` RPC and the HTTP counterpart validate the fetched row's tenant after the storage query; this one relied on the pre-filter alone. Added the defense-in-depth post-fetch check so a future storage bug can't let one transport leak a cross-tenant row the other rejects.

### Performance

- **Subtree cancellation was O(n²)** (deep review 2026-06): `cancel_subtree` scanned the entire execution tree once per visited node to find children, and then issued one UPDATE per cancelled descendant. It now builds a parent→children index (O(n) BFS) and cancels all descendants in a single batched `update_nodes_state` round-trip — large `ForEach`/nested `Parallel` cancellations drop from hundreds of queries to one.
- **SQLite fork-from output copy was N+1**: `copy_block_outputs` issued one INSERT per copied row; a fork over hundreds of completed steps meant hundreds of round-trips, with partial copies visible on crash mid-loop. Now a chunked multi-row INSERT inside one transaction. Regression test: `copy_block_outputs_copies_all_rows`.
- **Idle deadline sweep**: `process_waiting_deadlines` ran its per-instance sequence-cache walk on every tick even when no instances were Waiting; it now returns immediately on an empty batch.
- **SLA deadline check**: `check_sla_deadlines` re-flattened the whole block tree (`flatten_blocks`) on every iteration of the evaluate loop (up to 200×). It now reuses the `block_map` the evaluator already builds once per evaluation — removing an O(blocks) allocation + hash per iteration on composite instances.
- **API-key auth hot path**: per-tenant API keys are now resolved through a process-wide short-TTL cache (`moka`, keyed by SHA-256 hash, 30 s), shared by the HTTP middleware and the gRPC interceptor. This collapses a per-request indexed `SELECT` — and, on the HTTP side, an unbounded per-request `last_used_at` write — into at most one read + one write per key per window. Revocation stays immediate: `revoke_api_key` evicts the cache entry (via `RETURNING key_hash`) in the same statement that flips the flag. The root key is also hashed once at startup (precomputed digest) instead of on every request.
- **Expression engine — borrow instead of clone**: the expression interpreter now threads `Cow<Value>` so path resolution returns a _borrow_ into context/outputs. A value that is only inspected (`len`/`count`, comparison, truthiness) is no longer deep-cloned — `len(outputs.big_array)` on a 200-element array dropped from **57 µs to 0.57 µs (~100×)**. `runtime.*` access also stops serializing the entire `RuntimeContext` to JSON on every read (common scalar fields resolved directly from the typed struct; **−77%** on `runtime.attempt`).
- **Scheduler per-step writes**: each completed step on the fast path did a full `get_instance` read **plus** a whole-`context` rewrite just to bump `total_steps_executed`. Replaced with an atomic `increment_total_steps` (a single targeted `json_set` / `jsonb_set` UPDATE that returns the new count and leaves the rest of `context.data` untouched), removing ~2 DB round-trips and a full-context serialization per step.
- **Templated-step state fetch**: `resolve_templates_in_params` fetched and serialized the entire instance KV map for _every_ templated step, even when no template referenced `{{ state.* }}`. The fetch is now gated on an actual `state` reference (conservative — no false negatives), skipping a DB round-trip for the common outputs-/context-only case.

### Security

- **Cross-tenant sequence disclosure via `GET /sequences.json`** (security review 2026-06): the plain-array sequence-list endpoint (used by mobile SDKs) ignored the caller's tenant entirely and returned up to 1000 sequence definitions across _all_ tenants — block logic, prompts, integration params. It now scopes to the caller's tenant exactly like the paginated `GET /sequences`; only a global/root key sees across tenants.
- **Trigger HMAC secrets stored in plaintext** (security review 2026-06): `TriggerDef.secret` (the key that authenticates inbound signed webhooks from Stripe/GitHub/etc.) was bound straight into the `triggers` table while credentials were encrypted — a DB dump or replica leak exposed every signing secret, letting an attacker forge valid webhook signatures. `EncryptingStorage` now encrypts the secret on write and decrypts on read (same shape as credentials). Regression test: `trigger_secret_encrypted_at_rest_decrypted_on_read`.
- **Resolved credentials persisted in plaintext in `mobile_commands`** (security review 2026-06): a mobile step-delegation's `payload` — which can contain `credentials://` references resolved to real API keys/tokens — was stored unencrypted and survived until ack. `EncryptingStorage::create_mobile_command` now encrypts the payload at rest; `fetch_pending_commands` decrypts it so the device still receives plaintext over TLS. Regression test: `mobile_command_payload_encrypted_at_rest`.
- **Cross-tenant mobile command injection** (deep review 2026-06): `POST /mobile/commands` performed no tenant check on the request's `device_id`, so any tenant-scoped API key could enqueue arbitrary commands — including `complete_step` — into another tenant's device queue. The handler now verifies the caller's tenant owns the target device (404 otherwise), with the same root-key/insecure-mode fall-open convention as `resolve_approval`.
- **Workflow DoS via deep nesting, huge arrays, and unbounded mobile sync** (security review 2026-06): sequence validation now caps block-tree nesting at depth 64 (`MAX_NESTING_DEPTH`) so a maliciously deep tree is a clean validation error instead of a stack overflow on the worker thread; the `unique()` expression built-in was rewritten from O(n²) to O(n) and `unique`/`sort` refuse arrays over 100k elements; and `POST /mobile/sync` caps each request array (status updates, approvals, delegations, acks) at 500 items so one device can't serialize the DB with a single request. Regression tests: `validation_rejects_pathological_nesting`, `array_fns_refuse_oversized_input`.
- **SSRF gaps on secondary HTTP clients** (security review 2026-06): the outbound webhook-delivery client and the Activepieces sidecar client followed redirects with reqwest's default policy (no hop re-validation), so a redirect to `169.254.169.254`/internal hosts was followed even though the primary handler clients re-check every hop. Both now apply the same redirect-re-validation policy. Separately, the `grpc_plugin` and `human_review` handlers ran their SSRF check _after_ the dry-run skip, so a dry-run gave a false green on a blocked URL — the check now runs before the skip (validate-then-skip), matching every other handler.
- **Outbound header injection** (security review 2026-06): the `http_request`, `tool_call`, `mcp_call`, and `human_review` handlers passed workflow-supplied header _names_ straight to reqwest. They now reject `Host` (overriding it can reroute a request behind a shared proxy) and any name containing control characters (request-splitting), via a shared `outbound_header_name_allowed` guard.
- **SSRF via HTTP redirects**: the shared outbound HTTP client (`http_request`, `tool_call`, `agent`, `mcp_call`) followed redirects with reqwest's default policy, re-validating nothing — a public URL could `302 → http://169.254.169.254/…` and reach cloud-metadata/internal hosts. The client now re-checks every redirect hop and refuses redirects to non-`http(s)` schemes or private/loopback/link-local IP literals (hop count also capped).
- **`ORCH8_ALLOW_INTERNAL_URLS` fail-open**: the SSRF-bypass flag was enabled by `is_ok()` — true for any value, including an empty / `0` / `false` leftover var. It now requires an explicit truthy value (`1`/`true`).
- **Artifact IDOR in `tool_call`**: a `body_artifact.key` was fetched verbatim, so a workflow could read another instance's (potentially another tenant's) artifact via a sibling key. The key must now be prefixed by the current instance's id.
- **Artifact IDOR in `blob_get`**: `blob_get` now enforces the same instance-prefix ownership check as `tool_call`, rejecting cross-instance artifact reads before touching storage.
- **`api_key_env` secret exfiltration guard**: `llm_call` and `memory` handlers block workflow-controlled `api_key_env` from reading the engine's own secrets (`ORCH8_*` namespace) and well-known infrastructure env vars (`DATABASE_URL`, `AWS_SECRET_ACCESS_KEY`, `GITHUB_TOKEN`, etc.). Only legitimate provider keys (e.g. `OPENAI_API_KEY`) are allowed. The guard now also rejects any env var whose name _contains_ a secret-shaped substring (`SECRET`, `PASSWORD`, `CREDENTIAL`, `PRIVATE_KEY`, `SESSION_TOKEN`), catching the long tail of third-party host secrets (`STRIPE_SECRET_KEY`, `TWILIO_AUTH_TOKEN`, …) an exact-match denylist can't enumerate.
- **Expression engine hardening**: `random()` with extreme `i64` bounds (`i64::MIN .. i64::MAX`) no longer panics from overflow — rewritten with `i128` arithmetic. `slice(arr, start, end)` with `start > end` now returns an empty array instead of panicking on an invalid Rust range.
- **Webhook future-timestamp window**: inbound webhook replay protection accepted timestamps up to 5 minutes in the _future_ (symmetric `abs_diff`). Future skew is now capped at 60 s while the 5-minute past window is retained, shrinking the window for pre-dated captured payloads.

## [0.5.0] — 2026-05-20

### Added

- **Mobile sync**: offline-first engine with sync reporter, push notifications (APNs/FCM), SQLite storage, and UniFFI bindings for iOS/Android.
- **Push notifications**: new `orch8-push` crate with APNs and FCM providers for silent push delivery.
- **Mobile API endpoints**: `/mobile/sync`, `/mobile/devices/register`, `/mobile/devices`, `/mobile/approvals`, `/mobile/approvals/{id}/resolve`, `/mobile/status`, `/mobile/commands`.
- **Human review `allow_comment` parameter**: free-text comments alongside human decisions in `wait_for_input` steps.
- **Row Level Security**: preparation for tenant isolation at the database layer (policies to follow in v0.5.1).

### Fixed

- Circuit breaker DashMap write-lock optimization — reduced contention on hot path.
- Externalized state batch_save — removed unnecessary allocations.
- `complete_step` now enqueues human_input signal instead of direct context merge.
- Re-read instance context before updating step counter to preserve HITL mutations.
- Enable RLS on all engine tables in public schema (deferred to v0.5.1 pending policy definitions).

### Security

- Added tenant scoping to mobile sync endpoints (`create_command`, `resolve_approval`, `handle_sync`).
- Redacted resolved credentials from mobile command payloads.
- Fixed mutex poisoning recovery in push notification providers.

## [0.4.0] — 2026-05-10

### Changed

- Private newtype fields + unsigned integers for non-negative domain values.
- Eliminated String allocations on DashMap hot paths via custom hash key types.
- Used `sqlx::QueryBuilder` in SQLite storage for sequences list and signals batch delivery.

### Fixed

- Resolved all 25 RustSec advisories.
- Resolved clippy warnings (ref_as_ptr, cast, doc backticks, clone).
- Added `?mode=rwc` to SQLite URLs in init template and docs.
- E2E tests aligned with server validation rules.
- Codesmell audit: 22 fixes with comprehensive test coverage.
- Removed `format!`-based SQL string generation in PostgreSQL search_path handling.

### Security

- Replaced remaining `format!`-based dynamic SQL with `sqlx::QueryBuilder` in SQLite storage.

## [0.3.1] — 2026-04-30

### Added

- **Template pipe filters:** `upper`, `lower`, `trim`, `abs`, `url_encode`, `base64`, `base64_decode`, `default()`, `truncate()`, `join()`, `split()`, `hash()`, `round()`, `replace()`.
- **Expression functions:** `now()`, `uuid()`, `random()`, `format_date()`, `day_of_week()`, `keys()`, `values()`, `contains()`, `starts_with()`, `ends_with()`, `sum()`, `avg()`, `min()`, `max()`, `first()`, `last()`, `slice()`, `sort()`, `unique()`, `count()`, `change_pct()`, `clamp()`.
- **Multi-argument function parser** in expression evaluator — functions accept comma-separated args.
- **Root variable shortcuts** in templates and expressions: `config.*`, `data.*`, `runtime.*` as shorthands for `context.config.*`, `context.data.*`, `context.runtime.*`.
- **Enhanced loop block:** `break_on` (expression-based early exit), `continue_on_error` (skip failed iterations), `poll_interval` (defer re-execution between iterations).
- **Static template validation** on sequence create — warns about unknown template roots, unknown pipe filters, unclosed expressions.
- **Instance KV state store:** `set_state`, `get_state`, `delete_state` built-in handlers with per-instance key-value persistence (`instance_kv_state` table).
- **`transform` built-in handler:** passes template-resolved params through as output — useful for reshaping data between steps without a custom handler.
- **`assert` built-in handler:** evaluates a condition expression and fails the step with a configurable message if falsy — enables guard clauses and invariant checks in sequences.
- **`merge_state` built-in handler:** batch-writes multiple key-value pairs to instance KV state in one step.
- **`state.*` template root:** access instance KV state in templates (e.g. `{{ state.color }}`), pre-fetched at param resolution time.
- **Step output caching:** `cache_key` field on `StepDef` — when set, step output is cached in instance KV state under `_cache:{key}` and served from cache on subsequent executions.
- Postgres migration `033_instance_kv_state.sql`.

### Fixed

- `for_each` collection resolution from template paths (e.g. `{{ context.data.items }}`).
- `emit_event` dedupe FK insert order — child instance created before dedupe row to satisfy foreign key constraint.

## [0.2.0] — 2026-04-29

### Added

- Centralized `orch8_types::auth` module for constant-time secret verification (`verify_secret_constant_time`, `precompute_secret_digest`, `verify_secret_against_digest`).
- Schema-per-instance support via `search_path` config and `DATABASE_SEARCH_PATH` env var.
- Partial index on `task_instances(updated_at) WHERE state = 'waiting'` for scheduler scan performance.
- E2E coverage for interceptors, templates, self-modify, signals, and circuit breaker.
- Expanded unit test coverage across api, engine, storage, and types.
- Externalized state TTL garbage collector with configurable sweep interval.
- `externalized_state` foreign-key cascade and shutdown-drain semantics.
- Per-instance required-field context preload (`RequiredFieldTree`) to avoid fetching externalized payloads unused by the current step.
- Transactional `create_instance(s)_externalized` and `update_instance_context_externalized` paths.
- Batch preload of externalized markers in the scheduler claim cycle.
- zstd compression for externalized payloads >= 1 KiB.
- `ExternalizationMode` config enum (`never`, `threshold { bytes }`, `always_outputs`) with default `threshold { bytes: 65536 }`.
- ActivePieces sidecar integration via the `ap://` handler prefix.
- Swiss operator-console dashboard visual pass (proportional bars, live timestamps, click-to-copy IDs).
- Criterion benchmarks and preload metrics.

### Fixed

- Architecture audit: 10 fixes with test coverage.
- Atomic worker completion with CAS guard, chunked batch lookup, and pause safety.
- Fallback to non-atomic transition when node not found in worker completion.
- Sequential cursor semantics, race subtree cancellation, and pause guard.
- Revert concurrent post-tick processing to sequential for correctness.
- Resolve externalization markers before step dispatch.
- Resolve externalization markers in `GET /instances/:id/outputs` responses.
- Enforce size ceiling and apply field filter policy on all dispatch paths.
- CI: pass `--insecure` to the server in the E2E harness.

### Changed

- Evaluator instance-caching optimization: only refetch from storage when a prior dispatch may have mutated context (Step, ForEach, TryCatch, or signal processing).
- Auth: deduplicated SHA-256 + constant-time comparison into shared `orch8_types::auth` module, removed per-crate `sha2`/`subtle` dependencies from `orch8-api` and `orch8-grpc`.
- Concurrency limits filtering uses borrowed keys (`&str` instead of `String`), eliminating HashMap allocation per tick.
- Eliminated DashMap write-lock contention on circuit breaker hot path.
- Hot-path optimizations and benchmark expansion.
- Performance batching and security hardening across scheduler, api, engine, and storage.

### Security

- Replaced all `format!`-based dynamic SQL with `sqlx::QueryBuilder` in SQLite storage (5 fixes).
- Fixed SQL injection vulnerability by removing `format!` from workers.rs queries.

## [0.1.0] — 2026-03-15

First public pre-release.

---

[Unreleased]: https://github.com/orch8-io/engine/compare/v0.8.0...HEAD
[0.8.0]: https://github.com/orch8-io/engine/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/orch8-io/engine/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/orch8-io/engine/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/orch8-io/engine/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/orch8-io/engine/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/orch8-io/engine/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/orch8-io/engine/compare/v0.2.0...v0.3.1
[0.2.0]: https://github.com/orch8-io/engine/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/orch8-io/engine/releases/tag/v0.1.0
