# Terminal frozen externalized evidence review

Independent source review of the 2026-12-05 terminal payload changes: shared
terminal evidence types/helpers, PostgreSQL migration 183, SQLite capture
trigger, encrypted claim opening, terminal callback hydration/quarantine, and
the relay cancellation compatibility branch. No implementation changes or Cargo
commands were made. Central integration tests were compiling during review.

## Important issue

**Encrypted payload-opening errors discard an already leased healthy batch.**
`orch8-storage/src/encrypting.rs`, `claim_terminal_intents`, currently uses `?`
for `decode_evidence` and `open_externalized` inside its per-claim evidence loop
(reviewed near lines 1385–1386). The inner backend has already committed every
lease before the wrapper begins codec/decryption/vault work. A single invalid
codec/hex blob, failed ciphertext authentication, or BYOK open failure therefore
returns an error for the entire batch. None of its healthy claims reach
`on_terminal`, including unrelated parent wake and webhook policies. The
engine's `hydrate_snapshot` quarantine cannot handle this case because no
claims are returned. Every five-minute expiry can repeat the same failure for
a permanently corrupt item, and a transient vault failure delays unrelated
claims too.

Isolate preparation errors per claim. Preserve/return healthy claims; mark only
permanently unusable evidence ambiguous, or defer only the affected claim for
a transient vault failure under its original lease/token. Codec/decryption
failures must never dispatch an unresolved marker as callback data. Add an
encrypted-backend regression with one malformed frozen payload and one healthy
terminal generation in the same claimed batch: the healthy callback and parent
wake must still proceed, the malformed policy must be quarantined or deferred
without callback entry, and subsequent claims must not repeatedly strand the
healthy batch. Exercise BYOK open failure separately because it can be
transient. The raw SQL claimant already quarantines malformed snapshot JSON
per row; its isolation should also hold for the wrapper's new preparation work.

## Reviewed behavior without another Important finding

- Both triggers copy externalized JSON, compressed bytes and codec into the
  terminal snapshot in the originating terminal transaction, scoped to the
  physical instance. No hydration path fetches a replacement from live
  `externalized_state`. Existing snapshots lacking required evidence fail
  explicitly rather than being backfilled with later values.
- The codec helper honors zstd bytes, treats a JSON-null payload as a legitimate
  value, rejects unknown codecs and malformed/oversized hex, and preserves
  PostgreSQL values that require its compressed representation. Required
  references are collected after filtering sentinels and selecting the latest
  non-bookkeeping output in the capture's `(created_at,id)` order. Error output
  evidence remains inline; it is not mistaken for an external reference.
- Encrypted context/output opening and evidence opening occur after the SQL
  claimant commits. BYOK opening retains `(instance_id, ref_key, object)` AAD
  through the existing vault contract; vault object identities are randomized
  per seal, so rewriting a live reference does not overwrite the captured
  object's identity. Standard evidence encryption uses the existing
  externalized-value policy. Raw captured snapshots retain ciphertext, not
  opened callback payloads.
- Plain hydration failure settles the affected cleanup/compensation intent as
  ambiguous before callback dispatch. Dispatch admission still renews/checks
  the original terminal claim and generation after hydration, so slow vault
  work or a replacement run cannot authorize a stale callback. Parent wake and
  webhook policies do not require external payload hydration.
- The relay cancellation exception is restricted to `to == Cancelled` and a
  recognized proxy instance. Tenant validation precedes the compatibility
  write, which retains expected-state CAS and optional claim matching. This
  branch carries state/audit/outbox only and grants no context/output/node/wait
  writes or native forward execution. The terminal reactor checks proxy
  identity before workflow callbacks and settles its policies without hooks.

The newly added frozen-payload regression covers original context/output data
after live rewrite/deletion, JSON null, nested markers, compressed/NUL payloads,
legacy missing evidence, and raw encrypted canary absence. This review did not
execute it and does not substitute for the required four-backend/BYOK runs.

## Resolution review

Reread the per-claim preparation fix and new mixed-batch regressions. The
Important issue above is resolved in the current source. The wrapper now calls
`prepare_terminal_claim` independently for each already-leased policy and
returns every successfully prepared claim. A preparation failure settles only
the affected token: permanent errors become ambiguous, while transient errors
return it to pending with a 30-second retry. Failure to persist that settlement
is logged and leaves its bounded original lease in place; it no longer aborts
or discards healthy claims. Preparation cannot enter a callback itself.

The classification uses `StorageError::is_transient`. Actual vault object
fetch/read failures map to `Backend`, KMS transport errors and HTTP 5xx/429 map
to `Connection`, and malformed codec/hex or authentication errors remain
permanent. This matches the intended retry versus quarantine behavior.

New source tests cover corrupt evidence mixed with a healthy generation on
the encrypted backend legs, preservation of both parent-wake/webhook claims,
durable ambiguous classification for corrupt compensation/cleanup, and a
transient test-vault outage that defers only the affected policy before
successful recovery. The latter wraps each native SQL backend once, covering
both SQLite and PostgreSQL vault behavior. Tests were inspected, not executed
by this reviewer. No new Important finding from this resolution review; Cargo
and central matrix execution remain owned by the integration runner.

## Resolution: per-policy preparation isolation

`EncryptingStorage::claim_terminal_intents` now prepares each committed claim
independently. Healthy claims retain their decrypted snapshot contract and are
returned even when another claim fails. Invalid codec/hex/authentication evidence
settles only the affected policy as ambiguous. Infrastructure failures use the
shared `StorageError::is_transient` classification (connection/pool/backend),
release only that policy to pending with a 30-second retry, and preserve its
frozen evidence for the next attempt. Parent-wake/webhook preparation does not
open externalized evidence. If the settlement write itself fails, that failed
claim retains its original bounded lease; healthy claims are still returned.
Warnings identify the instance/policy and retryability without printing payloads.

Added `encrypted_terminal_preparation_isolates_corrupt_evidence_from_healthy_claims`
for encrypted SQLite/PostgreSQL, asserting healthy parent/webhook/compensation
claims survive a malformed codec, healthy cleanup remains immediately claimable,
and corrupt compensation/cleanup are durably ambiguous rather than merely leased.
Added `encrypted_terminal_vault_outage_defers_only_affected_claim_then_recovers`
using a deterministic transient vault over each native backend plus the encryption
decorator: unrelated policies proceed, the affected compensation retries after
30 seconds rather than five minutes, then its original data and cleanup recover.
These tests do not claim external effects execute exactly once.

Source inspection and `git diff --check` passed. No agent Cargo invocation was
made; central execution of the newly added Rust tests remains required.

## Central execution

The final `terminal_intents` integration target passed all 36 tests on
2026-12-05 with `ORCH8_REQUIRE_PG=1`, including frozen externalized evidence,
mixed corrupt/healthy preparation isolation, and transient vault recovery.
Both native and encrypted SQLite/PostgreSQL legs ran. Evidence:
`/tmp/orch8-retry-batch-02.log`. This supersedes the pending-execution notes
above; they describe the source-review stage.
