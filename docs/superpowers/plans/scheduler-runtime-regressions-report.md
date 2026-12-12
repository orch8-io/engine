# Scheduler runtime regression follow-up

The supplied engine test executable reproduced the original failures directly;
no Cargo process was started by this agent. Changed source awaits central rebuild.

| Failure | Cause and correction |
| --- | --- |
| external-worker resolved params; human-input baseline; completed-child park recheck | Fixtures supplied an instance and step/sequence definition without persisting the instance's matching sequence. Native Waiting transactions now legitimately load that sequence for durable projection. Persisted matching definitions; shared sub-sequence fixtures use unique names. |
| recovery transient-write retry; concurrent pause race | Recovery still used a raw state CAS while regressions injected the typed transaction boundary. Recovery now uses a tenant-scoped `Run` expectation plus the observed snapshot timestamp and scheduler clock. This strengthens replacement-run fencing and exercises the intended fault boundary. |
| recovery rotates past page cap | The overdue parent was newest by UUID, so the new descending keyset correctly found it first. The fixture now creates that parent oldest, preserving the test's beyond-two-pages starvation scenario. |
| reopened database after post-park read failure | Timer projection read an execution tree even for a sequence with no timers, so the injected post-park read failure occurred before parking. Timer-free projection returns empty without unrelated I/O; the restart test verifies its fault occurs in the post-commit recheck. |
| physically retired inconsistent Running instance | A legitimate stop-only path was hidden by native forward-authority predicates. Root-owned lifecycle code preserves guarded compatibility CAS only for persisted physical retirement -> Paused, while forward/claim fences remain strict. |

Reviewed the root's scoped retirement/operator stop policy: original transition
validation and expected-state/optional-claim guards remain; pure unclaimed stop
commands permit only Paused/Cancelled with no next fire plus audit/webhooks.
No context, output, node or await mutation is admitted through that exception.

`git diff --check` passed. The original executable confirmed the diagnoses, but
cannot verify changed source. Central rerun of the eight scheduler regressions
and the surrounding scheduler suite remains required.
