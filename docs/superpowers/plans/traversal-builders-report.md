# Task 1: shared traversal and fixtures

Status: in progress. Ownership: sequence traversal, evaluator/lint consumers, storage fixture builders and focused tests.

- Added table-driven traversal contract coverage for all eleven block variants, empty branches, optional defaults/finally, ordered steps, and sparse saga compensation indices.
- Red: `cargo test -p orch8-types --lib child_slices_preserve_every_variant_branch_indices_and_order --no-default-features` failed with E0425 for the missing public traversal function, as intended.
- Moved the evaluator's exact branch-aware visitor to `orch8_types::sequence::for_each_child_slice`; evaluator and lint now import it, with lint discarding indices.
- Added builder scope/default and SQLite round-trip tests. Builder implementation and verification remain in progress.
- Cargo uses existing global flags unchanged. Subsequent commands use `--offline --locked`.

## Implementation details

- `StepBuilder` uses submitted-step serde defaults; existing `step_with_params` delegates to it. Supports params, queue, timeout, retry and cancellation policy.
- `ExecutionContextBuilder` retains the native empty defaults, with explicit data/config/run/step/attempt/audit setup. `for_instance` copies the context and binds its instance id, preserving its run.
- `WorkerTaskBuilder` defaults to pending, epoch zero, no claimant, no receipt/continuity owner, a fixed Unix epoch timestamp and a unique task id. `for_step` carries step queue/timeout/params and instance context/run. Context updates bind the instance id; credential references set the existing worker safety flag. A claim is available only by explicit `claimed_by`.
- Representative existing consumers migrated: evaluator `mk_step` and context fixture; `worker_task_stats_window` task fixture. Existing worker statistics field values are preserved.
- Builder tests cover pending defaults, inherited identity/context/run, credential detection, explicit claim fields, and a SQLite persistence round trip.

## Verification pending

- The storage builder red compile was attempted but interrupted after prolonged silent Cargo lock contention; it did not reach a compiler diagnostic before implementation. This is a TDD evidence limitation, not a passed test.
- Source formatting and `git diff --check` pass for owned files.
- Focused traversal, fixture, existing evaluator/lint, worker-statistics suites and Clippy remain pending the shared Cargo build lock.

Root centralized check caught the concrete SQLite fixture test requiring explicit `InstanceStore`, `SequenceStore`, and `WorkerStore` imports after capability splitting. Fixed those imports. Root owns remaining test/Clippy execution.
