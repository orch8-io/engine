# Mobile unit failure follow-up

Broad runtime evidence: `/tmp/orch8-workspace-unit-validation1.log` completed
mobile with 823 passed / 11 failed. Changes here are confined to mobile test
fixtures and shared test support; production tenant/catalog/owner/effect,
retention, and admission guards remain unchanged.

## Reproductions using the existing binary (no Cargo)

Binary: `target/aarch64-apple-darwin/debug/deps/orch8_mobile-93f69e24d5595f1e`.

- Exact `lifecycle::tests::purge_terminal_instances_deletes_only_old_finished_runs`
  reproduced failure: deleted 0 versus expected 1. Owed terminal policies now
  correctly retain the old run.
- Exact `storage::scopes::runs::access_tests::legacy_listener_callbacks_do_not_deliver_catalog_run_data_or_pending_steps`
  reproduced malformed-JSON rejection during deliberate corruption insertion.
- Exact public four-scope SDK dispatch passed once and 12/12 repetitions.
  The entire `scoped_sdk::tests::` group passed 9/9 in 13.99 seconds. Broad log
  reveals its failing call was `ResourceLimit` with the exact message
  `catalog materialization capacity is occupied`, not an authorization error.

## Fixture corrections

A shared test-support helper runs the real scheduler/terminal reactor with
zero execution permits and bounded passes. It requires owed policies to
acknowledge, rather than directly marking rows done. Live and queued workflows
remain untouched. Age-based GC, archive/history purging, workflow removal,
manifest version pruning, and verified legacy sync status tests use this before
asserting native deletion. Purge counts remain strict; one previously unchecked
purge now explicitly asserts one deleted row.

The two intentional malformed-context fixtures bypass only the new
JSON-consuming write guards in their isolated databases, in addition to their
existing deliberate write-guard bypass. Normal state transitions happen before
corrupting context so terminal snapshots are well formed. Privacy/read-side
assertions remain unchanged, and no production protection was weakened.

Public SDK tests preserve the real shared process-wide admission budget. Their
start helper bounded-retries only the exact temporary materialization-capacity
refusal; ownership, catalog, effect and all other errors still fail immediately.
No production capacity increase or unbounded retry was added.

Formatting and `git diff --check` pass. The existing binary predates these
fixture changes; rebuilt focused tests and the broad mobile unit suite remain
with the parent central runner. No new Cargo process was launched by this
agent, and no modified fixture is claimed green before that rebuild.
