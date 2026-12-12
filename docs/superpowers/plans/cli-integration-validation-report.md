# CLI integration batch31 follow-up

`/tmp/orch8-integration-batch-31.log`: CLI end-to-end suite had 47 passing and
2 failing tests. No Cargo process was launched for this follow-up.

## SQLite schema plan fixture

The fixture attempted to remove `instance_kv_state.expires_at` while the new
terminal capture trigger still referenced that column. SQLite correctly rejected
that inconsistent DDL before the CLI command could run. The fixture now models
a schema predating both features by removing the newer capture trigger before
removing the column. It additionally asserts the plan restores that trigger.
Source-byte preservation, apply/plan equality, idempotent second apply, and
exclusive owner rejection assertions remain unchanged. Production reconciliation
and activation/ownership paths were not weakened.

## Recipe approval signal time

Direct execution of the existing CLI end-to-end binary reproduced
`verified_recipes_run_their_bundled_contracts_offline`: maintenance approval
expired at 60001ms instead of accepting its valid response. The facade's
`Engine::send_signal` used wall-clock `Utc::now()` while its scheduler used a
configured `ManualClock`. New durable await deadlines correctly rejected the
wall-time response as arriving months after the virtual deadline.

The facade now stamps signals with `self.inner.config.clock.now()` and captures
one current typed await generation before enqueue via the shared stamping
helper. Explicit caller identity/generation tags remain untouched. Tenant
validation and atomic active-target enqueue remain unchanged. Tokenless legacy
human-input responses retain their payload/API shape and are bound to the
current wait for both real and manual clocks; tagged stale responses still fail
the consumer's generation fence.

Added contract regression `finite_human_gate_replies_use_virtual_clock_before_and_after_wall_time`
with a finite gate timeout, valid response, exact handler counts, context answer,
Completed result, ordered open→approval→after path, and zero logical delay. It runs clocks one year before and one
year after the executing wall clock, catching both falsely-late and falsely-early
legacy response stamps.

The contract report also excludes internal `_orch8_human_gate` acceptance rows
from handler execution/result collection. A gate answer is durable admission
evidence; counting it as execution could sort approval before earlier handler
outputs when virtual time differs from wall time. Actual handler outputs remain
authoritative for coverage/path assertions. Runtime public outputs are unchanged.

Focused formatting and `git diff --check` passed. The existing executable
predates these fixes; rebuilt facade regression, CLI fixture, recipe verification,
and broad suites remain with the parent central runner. No GREEN execution of
the modified source is claimed yet. Cloud migration and demo edits were preserved.

Root compatibility review: gate rows are excluded only from executed-handler
coverage. Existing canonical output collection still uses the last recorded
value, including accepted gate values. Added a focused test for admission rows
appearing before or after real handler rows, so the path stays open/approval/after
without changing output semantics. Central rebuilt checks remain required.
