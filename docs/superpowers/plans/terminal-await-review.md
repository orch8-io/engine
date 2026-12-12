# Fresh terminal / durable-await correctness review

Reviewed the implementation against sections 4 and 5 of
`docs/superpowers/specs/2026-12-04-engine-next-release-design.md`, including the
terminal and await implementation reports. Read-only source review; no Cargo
commands or runtime tests executed. Only this requested review artifact was
written. Protocol activation migration 180 is separate active work and is not
graded here.

The source-row transaction around terminal dispatch acquisition, durable
started/done/ambiguous receipts, and atomic await/output/context/signal changes
provide useful recovery boundaries. Two Important correctness issues remain.
No Critical issue was established in this pass.

## Important: approval validation can rebind an old token to a later await

References: `orch8-api/src/approval_actions.rs:97-109` and
`orch8-engine/src/durable_await.rs:247-258`.

`record_decision` reads the current await to check the token creation time,
then calls `stamp_response`, which independently reads the current await again.
The generation checked is consequently not necessarily the generation stamped.
A valid token for activation A can pass the first read; A can finish through
another response and the workflow can reach activation B before the second
read; the old token's response is then tagged with B's ID and generation. The
consumer accepts those exact B tags, so the stale approval resolves B. Checking
the signal creation time does not close this race because the tagged response
matcher deliberately relies on the tags.

Fix: retain the record returned by the validation read and stamp exactly that
record's immutable ID/generation. Prefer recording activation identity on newly
issued tokens as well. A concurrent replacement must leave the response tagged
to A, where the existing generation checks reject it; never re-read B to bind
the token after validating A.

Regression: pause the storage adapter after `record_decision`'s first current
await lookup, resolve A and register B, resume the request, and assert B remains
Pending with no B acceptance output/context write. Test the API decision path,
not only `matches_response` against manually tagged signals.

## Important: single-shot scheduling can report idle with owed terminal policies

References: `orch8-engine/src/scheduler.rs:169-210`,
`orch8-engine/src/lifecycle/terminal.rs:28-30`, and
`orch8-storage/src/postgres/terminal.rs:43-44` (SQLite uses the same bounded
selection and compensation dependency).

`tick_once` runs only three bounded terminal claim passes, before its final SLA
sweep. It then calculates `has_pending_work` from Scheduled instances alone.
Terminal intents still pending after those passes are invisible to this flag.
With `batch_size = 1`, a single terminal transition creates four policy intents,
and three passes cannot acknowledge all four. Depending on the untied ordering
of webhook versus cleanup, cleanup itself can be the stranded policy. Larger
terminal backlogs have the same issue at normal batch sizes. In addition,
`process_sla_breaches` can create terminal transitions after the final reactor
pass, leaving all of those policies pending when `tick_once` returns idle.
An embedded/mobile caller that stops draining on `has_pending_work == false`
can therefore leave owed callbacks or terminal webhooks indefinitely undelivered
without any process crash.

Fix: run policy delivery after the last terminal-producing sweep, and either
drain the eligible terminal backlog to the intended single-shot completion
boundary or include outstanding deliverable/recoverable policy work in the
result so callers know another pass is required. Preserve boundedness and do
not busy-loop on future leases/retry times.

Regression: execute one `tick_once` with `batch_size = 1` and a cancelled saga
with compensation, cleanup and a configured terminal webhook; follow the public
idle flag until false and assert all owed policies are acknowledged. Add a
sequence-SLA failure created by the final SLA sweep and make the same assertion.

## Review limits

Central compilation, PostgreSQL/encrypted backend execution, and crash/race
tests remain pending as recorded in the implementation reports. Static reading
does not establish the full release acceptance matrix. No style-only findings
are included. No considered behavior was dismissed solely as outside the spec.
