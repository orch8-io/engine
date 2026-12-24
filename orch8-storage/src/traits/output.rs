#![allow(clippy::wildcard_imports)]
use super::*;

#[async_trait]
pub trait OutputStore: Send + Sync + 'static {
    async fn save_block_output(&self, output: &BlockOutput) -> Result<(), StorageError>;

    /// Write only while the instance is Running under `claim_token`.
    /// The ownership check and write share a transaction/row lock, so recovery
    /// cannot replace the claim between them. False means no result record was written.
    async fn save_block_output_claimed(
        &self,
        output: &BlockOutput,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Read under the exact running claim, tenant and backend owner fence in
    /// one storage snapshot. Missing values differ from claim loss. No renewal.
    async fn get_block_output_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        block_id: &BlockId,
        claim_token: DateTime<Utc>,
    ) -> Result<ClaimedRead<Option<BlockOutput>>, StorageError>;

    async fn get_block_output(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<Option<BlockOutput>, StorageError>;

    /// Latest substantive output for one attempt in the supplied tenant.
    /// Missing instances, foreign owners, and missing attempts return `None`.
    async fn get_scoped_block_output_attempt(
        &self,
        _tenant: &TenantId,
        _instance_id: InstanceId,
        _block_id: &BlockId,
        _attempt: u16,
    ) -> Result<Option<BlockOutput>, StorageError> {
        Err(StorageError::Unsupported(
            "tenant-scoped exact output lookup".into(),
        ))
    }

    /// Batch-fetch the most recent `BlockOutput` for multiple
    /// `(instance_id, block_id)` pairs.
    ///
    /// Returns a map from `(InstanceId, BlockId)` to the latest output
    /// (ordered by `created_at DESC`). Missing pairs are omitted.
    ///
    /// Performance Note: `keys` accepts `&BlockId` by reference inside the tuple
    /// to avoid expensive allocations/clones in hot paths like the scheduler loop.
    async fn get_block_outputs_batch(
        &self,
        keys: &[(InstanceId, &BlockId)],
    ) -> Result<HashMap<(InstanceId, BlockId), BlockOutput>, StorageError>;

    async fn get_all_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError>;

    /// Latest substantive output per block, ordered by `(created_at, id)`.
    /// Excludes retry/in-progress markers and interceptor/SLA metadata before
    /// selecting a winner; genuine `__error__` outputs remain visible. `SQLite`
    /// and `PostgreSQL` seek selected rows without loading historical payloads.
    /// The default preserves semantics for custom backends using full history.
    async fn get_latest_completed_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        Ok(current_outputs::from_history(
            self.get_all_outputs(instance_id).await?,
        ))
    }

    /// Final comparison output per visible block, ordered by first recording.
    /// Retry markers and private block IDs are ignored when choosing either row.
    async fn get_comparison_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        Ok(current_outputs::comparison_from_history(
            self.get_all_outputs(instance_id).await?,
        ))
    }

    /// Latest current result per block, including retry diagnostics. Excludes
    /// in-progress markers and interceptor/SLA metadata before choosing each
    /// winner. Ordered by `(created_at, id)`; the provided database backends
    /// select rows before decoding payloads. Intended for current snapshots.
    async fn get_latest_diagnostic_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        Ok(current_outputs::diagnostic_from_history(
            self.get_all_outputs(instance_id).await?,
        ))
    }

    /// Return block outputs created at or after the given timestamp
    /// (inclusive). Used by SSE streaming to avoid fetching the entire
    /// history on every poll. The bound is inclusive so outputs sharing the
    /// cursor's exact timestamp (same-millisecond batches) are never skipped;
    /// callers deduplicate boundary rows by output id.
    /// When `after` is `None`, behaves like `get_all_outputs`.
    async fn get_outputs_after_created_at(
        &self,
        instance_id: InstanceId,
        after: Option<DateTime<Utc>>,
    ) -> Result<Vec<BlockOutput>, StorageError>;

    /// Return just the block IDs that have outputs for this instance.
    /// Lighter than `get_all_outputs` -- avoids deserializing full output JSON.
    ///
    /// Internal bookkeeping rows are NOT completion evidence and are excluded:
    /// `__retry__` markers (attempt-counter bookkeeping after a retryable
    /// failure) and `__in_progress__` sentinels (crash mid-handler — the
    /// effect is unknown, so the block must stay eligible for re-execution).
    /// "Completed" must imply the handler ran to completion.
    async fn get_completed_block_ids(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockId>, StorageError>;

    /// Batch variant: fetch completed block IDs for multiple instances in one query.
    async fn get_completed_block_ids_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<BlockId>>, StorageError>;

    /// Atomic: save block output + update instance state in a single transaction.
    /// Eliminates one DB round-trip on the hot path.
    ///
    /// CAS-guarded: if the instance is terminal or paused (e.g. cancelled
    /// while the step was completing), nothing is written and
    /// [`StorageError::TerminalTarget`] is returned.
    async fn save_output_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Atomically append an output and transition its instance only if its
    /// state still equals `expected_state`. Returns false and writes nothing
    /// when another writer moved the instance. A persistence error rolls back
    /// both writes, so observers cannot see the new state without its output.
    /// Callers validate the lifecycle transition before invoking this method.
    async fn save_output_and_conditional_transition(
        &self,
        output: &BlockOutput,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError>;

    /// Atomically append an output and transition only while the instance is
    /// Running under `claim_token`. False means no writes (claim lost or state
    /// changed). Output errors roll back the state transition. The token must
    /// be the evaluation's original claim, never a refreshed instance timestamp.
    async fn save_output_and_claimed_transition(
        &self,
        output: &BlockOutput,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Atomic: save block output + overwrite instance context + update state
    /// in a single transaction.
    ///
    /// Closes the crash-safety gap in external-worker completion where the
    /// previous sequence (`update_instance_context` -> `save_output_and_transition`)
    /// could leave an instance with merged context but no state transition
    /// if the server crashed between the two calls, or -- in the reversed
    /// ordering -- could let the scheduler advance on stale context.
    ///
    /// Every backend MUST implement this -- no default impl so a missing
    /// implementation fails at compile time rather than silently falling
    /// back to the non-atomic path (same convention as
    /// [`SignalStore::enqueue_signal_if_active`]).
    ///
    /// CAS-guarded like [`OutputStore::save_output_and_transition`]: returns
    /// [`StorageError::TerminalTarget`] and writes nothing when the instance
    /// is terminal or paused.
    async fn save_output_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Atomic: save block output + mark execution node Completed + update
    /// instance state in a single transaction.
    ///
    /// Closes the race where the scheduler claims an instance between
    /// `save_output_and_transition` and `update_node_state`, observes the
    /// node still Waiting, and parks the instance back to Waiting.
    ///
    /// The instance UPDATE is guarded by a CAS: it only succeeds if the
    /// current state is NOT terminal or paused. If the instance became
    /// terminal/paused between the caller's read and this write, a
    /// [`StorageError::TerminalTarget`] is returned.
    async fn save_output_complete_node_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Atomic: save block output + mark execution node Completed + merge
    /// context + update instance state in a single transaction.
    ///
    /// Combines the crash-safety of `save_output_merge_context_and_transition`
    /// with the node-state atomicity of `save_output_complete_node_and_transition`.
    ///
    /// The instance UPDATE is guarded by a CAS (see
    /// [`Self::save_output_complete_node_and_transition`]).
    async fn save_output_complete_node_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Delete every `block_outputs` row for `(instance_id, block_id)`.
    ///
    /// Returns the number of rows actually removed.
    ///
    /// Purpose: under the write-append model (migration 027) composite blocks
    /// (`Loop`, `ForEach`) persist their iteration counter as a `BlockOutput`
    /// marker keyed by their own `block_id`. When an outer iteration boundary
    /// resets a descendant subtree back to `Pending`, the descendant's
    /// previous-iteration marker must be purged too -- otherwise the
    /// next-tick `get_block_output` would return the stale counter and the
    /// top-of-handler cap guard would immediately complete the descendant
    /// without ever running its body.
    ///
    /// Step outputs are intentionally keyed by the step's own `block_id`,
    /// so they are NOT affected when a sibling composite's marker is
    /// purged -- callers should only invoke this method against composite
    /// markers whose semantics are "internal iteration state".
    ///
    /// Every backend MUST implement this -- there is deliberately no default
    /// impl so a missing implementation fails at compile time rather than
    /// silently no-oping (same convention as
    /// [`SignalStore::enqueue_signal_if_active`] and
    /// [`InstanceStore::record_or_get_emit_dedupe`]).
    async fn delete_block_outputs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<u64, StorageError>;

    /// Batch variant of [`Self::delete_block_outputs`]. Issues a single
    /// `DELETE ... IN (...)` round-trip instead of N.
    ///
    /// Used by iteration-boundary reset in composites (`Loop` / `ForEach`) to
    /// purge every descendant composite marker in one shot.
    async fn delete_block_outputs_batch(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError>;

    /// Delete owned block outputs only under this original running claim.
    /// None means ownership was lost; Some(0) is a successful empty delete.
    async fn delete_block_outputs_batch_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError>;
    /// Delete one owned output under the original running claim. Foreign ids
    /// are never deleted. Returns false only when the claim was lost.
    async fn delete_block_output_by_id_claimed(
        &self,
        instance_id: InstanceId,
        id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Keep the newest `retain` rows per selected block, ordered by `(created_at, id)`.
    /// Zero retains all outputs. A stale running claim returns `None`.
    /// Built-in backends select and delete metadata in one statement under the claim lock.
    async fn compact_block_outputs(
        &self,
        instance_id: InstanceId,
        block_ids: &[&BlockId],
        retain: u32,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<Option<u64>, StorageError> {
        if retain == 0 || block_ids.is_empty() {
            return Ok(Some(0));
        }
        let block_ids: std::collections::HashSet<_> = block_ids.iter().copied().collect();
        let mut rows = self.get_all_outputs(instance_id).await?;
        rows.retain(|row| block_ids.contains(&row.block_id));
        rows.sort_unstable_by(|a, b| {
            a.block_id
                .cmp(&b.block_id)
                .then_with(|| (b.created_at, b.id).cmp(&(a.created_at, a.id)))
        });
        let mut deleted = 0;
        for block in rows.chunk_by(|a, b| a.block_id == b.block_id) {
            for row in block.iter().skip(retain as usize) {
                if let Some(token) = claim_token {
                    if !self
                        .delete_block_output_by_id_claimed(instance_id, row.id, token)
                        .await?
                    {
                        return Ok(None);
                    }
                } else {
                    self.delete_block_output_by_id(row.id).await?;
                }
                deleted += 1;
            }
        }
        Ok(Some(deleted))
    }

    /// Delete ALL `block_outputs` for an instance.
    async fn delete_all_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError>;

    /// Delete only sentinel `block_output` rows (`output_ref` of
    /// `'__in_progress__'` — a crash mid-step — or `'__error__'` — a
    /// permanent failure) for an instance. Used by DLQ retry to clear
    /// never-finished markers from failed steps so they re-execute, while
    /// preserving real outputs from successfully completed steps (so they
    /// are skipped on retry, preventing double execution of side-effectful
    /// handlers like email sends).
    async fn delete_sentinel_block_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError>;

    /// Delete a single `block_output` row by its primary key.
    ///
    /// Used to clean up sentinel rows after a real output has been saved:
    /// the sentinel prevents double-execution on crash recovery, but once
    /// the real output is persisted the sentinel must be removed so output
    /// counts stay correct.
    async fn delete_block_output_by_id(&self, id: Uuid) -> Result<(), StorageError>;

    /// Return one page of `block_outputs` rows for an instance in execution
    /// order (`created_at ASC`, `id ASC` tiebreak).
    ///
    /// Backs `GET /instances/{id}/timeline`: unlike [`Self::get_all_outputs`]
    /// the result is bounded, so a long-running instance with thousands of
    /// loop-iteration rows cannot blow up a single response.
    async fn get_outputs_page(
        &self,
        instance_id: InstanceId,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<BlockOutput>, StorageError>;

    /// Latest substantive replay row for each block. Return `None` when
    /// raw history exceeds the caller's bound. Metadata reads omit payloads.
    async fn get_replay_output_keys(
        &self,
        instance_id: InstanceId,
        max_history_rows: u32,
    ) -> Result<Option<Vec<ReplayOutputKey>>, StorageError> {
        let mut outputs = self.get_all_outputs(instance_id).await?;
        if outputs.len() > max_history_rows as usize {
            return Ok(None);
        }
        outputs.sort_unstable_by_key(|row| (row.created_at, row.id));
        let mut seen = std::collections::HashSet::new();
        Ok(Some(
            outputs
                .into_iter()
                .rev()
                .filter(|row| {
                    !row.block_id.as_str().starts_with('_')
                        && !matches!(
                            row.output_ref.as_deref(),
                            Some("__error__" | "__retry__" | "__in_progress__")
                        )
                        && seen.insert(row.block_id.clone())
                })
                .map(|row| ReplayOutputKey {
                    id: row.id,
                    block_id: row.block_id,
                    output_ref: row.output_ref,
                })
                .collect(),
        ))
    }

    /// Load an inline output by history row ID, scoped to its owning instance.
    async fn get_inline_output_by_id(
        &self,
        instance_id: InstanceId,
        id: Uuid,
    ) -> Result<Option<BlockOutput>, StorageError> {
        Ok(self
            .get_all_outputs(instance_id)
            .await?
            .into_iter()
            .find(|row| row.id == id && row.output_ref.is_none()))
    }

    /// Copy `block_outputs` rows for the given block IDs from `src` to `dst`,
    /// inserting new rows (fresh primary keys, `instance_id = dst`) that
    /// preserve `block_id`, `output`, `output_size`, `attempt` and
    /// `created_at`. Returns the number of rows copied.
    ///
    /// Only **inline** rows (`output_ref IS NULL`) are copied. Rows with a
    /// non-null `output_ref` — externalized payload references (which are
    /// keyed by the *source* instance ID and ownership-checked on read) and
    /// internal sentinels (`__in_progress__` / `__retry__` / `__error__`) —
    /// are deliberately skipped: a copied reference would dangle or leak
    /// across instances. Callers (fork-from) must put blocks whose outputs
    /// were not copied into the re-run set instead.
    ///
    /// Every backend MUST implement this — no default impl so a missing
    /// implementation fails at compile time rather than silently no-oping
    /// (same convention as [`Self::delete_block_outputs`]).
    async fn copy_block_outputs(
        &self,
        src: InstanceId,
        dst: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError>;
}

// ============================================================================
// Sub-trait 5: SignalStore
// ============================================================================

/// Authoritative result of one atomic event-match attempt.
#[derive(Debug, Clone)]
pub struct EventMatch {
    /// The authoritative registration after this attempt.
    pub wait: orch8_types::event_correlation::EventWait,
    /// True only if this transaction consumed the candidate. Merely observing
    /// another matcher's completed wait must not report a second match.
    pub consumed: bool,
}
