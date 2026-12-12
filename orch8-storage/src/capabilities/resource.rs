//! [`ResourceStore`] domain capability. Root-level reexports preserve the compatibility API.

use crate::{
    AuxiliaryRetention, ClaimedRead, DateTime, HashMap, InstanceId, StorageError, TenantId, Utc,
    Uuid,
};
use async_trait::async_trait;

#[async_trait]
pub trait ResourceStore: Send + Sync + 'static {
    // === Instance KV State ===
    //
    // Per-instance key-value store for workflow state that persists across
    // ticks. Used by `set_state` / `get_state` / `delete_state` built-in
    // handlers and the `state.*` template root variable.

    /// Read persisted instance keys in stable order, including their expiration metadata.
    async fn list_instance_kv_page(
        &self,
        _instance: InstanceId,
        _after: Option<&str>,
        _limit: u32,
    ) -> Result<Vec<crate::restore::InstanceKvEntry>, StorageError> {
        Err(StorageError::Unsupported("instance KV history".into()))
    }

    /// Administrative KV write with an absolute expiration time.
    async fn set_instance_kv_expiring(
        &self,
        _instance: InstanceId,
        _key: &str,
        _value: &serde_json::Value,
        _expires_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "expiring instance KV state".into(),
        ))
    }

    async fn set_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Write only while the instance is Running under `claim_token`.
    /// The ownership check and write share a transaction/row lock, so recovery
    /// cannot replace the claim between them. False means no result record was written.
    async fn set_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Read under the exact running claim, tenant and backend owner fence in
    /// one storage snapshot. Missing values differ from claim loss. No renewal.
    async fn get_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        key: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<ClaimedRead<Option<serde_json::Value>>, StorageError>;

    async fn get_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError>;

    async fn get_all_instance_kv(
        &self,
        instance_id: InstanceId,
    ) -> Result<HashMap<String, serde_json::Value>, StorageError>;

    /// Delete only while Running under the original claim. Ownership and deletion
    /// share one transaction. True includes deleting an already absent key;
    /// false means ownership was lost and no key was changed.
    async fn delete_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError>;

    async fn delete_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<(), StorageError>;

    /// Delete several instance-KV entries. Concrete SQL backends override
    /// this with one bounded statement; the default preserves compatibility
    /// for third-party backends.
    async fn delete_instance_kv_batch(
        &self,
        instance_id: InstanceId,
        keys: &[String],
    ) -> Result<(), StorageError> {
        for key in keys {
            self.delete_instance_kv(instance_id, key).await?;
        }
        Ok(())
    }

    // === Shared agent knowledge ===
    //
    // Tenant-isolated, namespace-scoped records shared by workflows and agent
    // instances. The value is opaque to storage; the agent-memory handlers
    // persist text, embeddings, metadata, and provenance in it.

    async fn set_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError>;

    async fn get_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        let mut records = self
            .list_shared_knowledge(tenant_id, namespace, 10_000)
            .await?;
        Ok(records.remove(key))
    }

    async fn list_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        limit: u32,
    ) -> Result<HashMap<String, serde_json::Value>, StorageError>;

    async fn delete_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(), StorageError>;

    /// Delete several records from one tenant namespace. Concrete SQL
    /// backends override this to avoid an N+1 cleanup path.
    async fn delete_shared_knowledge_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), StorageError> {
        for key in keys {
            self.delete_shared_knowledge(tenant_id, namespace, key)
                .await?;
        }
        Ok(())
    }

    // === Artifacts (durable binary blobs) ===
    //
    // Backed by an object-store backend (local FS / S3-compatible) wired into
    // the concrete storage impl. Defaults return `Unsupported` so a backend
    // with no artifact store configured fails loudly rather than silently
    // dropping bytes — losing artifacts would break the durability contract.

    /// True when a durable artifact backend is wired into this storage. Lets
    /// callers (e.g. the retention sweeper) skip artifact work entirely when
    /// artifacts are disabled, rather than no-op'ing per instance. Default
    /// `false` — backends opt in by overriding.
    fn artifacts_enabled(&self) -> bool {
        false
    }

    async fn put_artifact(
        &self,
        _instance_id: InstanceId,
        _content_type: &str,
        _bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn put_artifact_with_id(
        &self,
        _instance_id: InstanceId,
        _artifact_id: Uuid,
        _content_type: &str,
        _bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn get_artifact(&self, _key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn put_shared_wasm_module(
        &self,
        _tenant: &str,
        _digest: &orch8_types::plugin::WasmArtifactDigest,
        _bytes: bytes::Bytes,
    ) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "shared WASM artifact storage".into(),
        ))
    }

    async fn get_shared_wasm_module(
        &self,
        _tenant: &str,
        _digest: &orch8_types::plugin::WasmArtifactDigest,
        _limit: u64,
    ) -> Result<Option<bytes::Bytes>, StorageError> {
        Err(StorageError::Unsupported(
            "shared WASM artifact storage".into(),
        ))
    }

    /// List or retire aged shared modules that have no durable reference.
    async fn collect_unused_wasm_modules(
        &self,
        _tenant: &TenantId,
        _before: chrono::DateTime<chrono::Utc>,
        _limit: u32,
        _apply: bool,
    ) -> Result<Vec<String>, StorageError> {
        Err(StorageError::Unsupported(
            "shared WASM module collection".into(),
        ))
    }

    async fn delete_artifact(&self, _key: &str) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn list_artifacts(
        &self,
        _instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::artifact::ArtifactMeta>, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    /// Delete every artifact belonging to an instance and return the count
    /// removed. Best-effort lifecycle cleanup for retention / instance deletion.
    ///
    /// Returns `Ok(0)` when no artifact backend is configured (so callers can
    /// invoke it unconditionally). For S3/R2, also configure a bucket lifecycle
    /// (TTL) policy as defense-in-depth against orphaned blobs.
    ///
    /// Provided method: lists then deletes; concrete backends inherit it.
    async fn delete_instance_artifacts(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        let metas = match self.list_artifacts(instance_id).await {
            Ok(m) => m,
            // No backend configured → nothing to clean.
            Err(StorageError::Unsupported(_)) => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut removed = 0u64;
        for m in metas {
            self.delete_artifact(&m.key).await?;
            removed += 1;
        }
        Ok(removed)
    }

    /// Return up to `limit` instances in a **terminal** state whose `updated_at`
    /// is older than `cutoff` and that have not yet had their artifacts swept
    /// (no `_artifacts_gced` marker). Drives the background artifact-retention
    /// sweeper.
    async fn list_artifact_gc_candidates(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError>;

    /// Mark an instance's artifacts as swept (idempotent) so the retention
    /// sweeper does not re-scan it.
    async fn mark_artifacts_gced(&self, instance_id: InstanceId) -> Result<(), StorageError>;

    /// Delete up to `limit` **terminal** instances (state Completed / Failed /
    /// Cancelled -- same set as [`Self::list_artifact_gc_candidates`]) whose
    /// `updated_at` is older than `cutoff`, along with their execution
    /// history: `task_instances` row deletion cascades to execution tree,
    /// block outputs, signals, worker tasks, checkpoints and externalized
    /// state (all declare `ON DELETE CASCADE`); `step_logs`, `audit_log` and
    /// `usage_events` have no FK to `task_instances` and are deleted
    /// explicitly for the same instance ids in the same transaction.
    ///
    /// Drives the opt-in instance-retention GC sweeper
    /// (`instance_retention_secs` in `SchedulerConfig`) -- unlike artifact
    /// retention this removes queryable instance history, so it is off by
    /// default. Returns the number of instances deleted.
    ///
    /// Provided: [`Self::list_instance_gc_candidates`] then
    /// [`Self::purge_terminal_instances`].
    async fn delete_terminal_instances(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        let ids = self.list_instance_gc_candidates(cutoff, limit).await?;
        if ids.is_empty() {
            return Ok(0);
        }
        self.purge_terminal_instances(&ids).await
    }

    /// Up to `limit` ids of **terminal** instances older than `cutoff`,
    /// oldest first, for the instance-retention sweep. Read outside any
    /// transaction (L1-05). Never returns the child of a parent that is still
    /// live (L3-08): the parent would find its sub-sequence child gone and
    /// spawn it again. Also never returns an instance that still has any
    /// child row: the purge cannot delete such a parent (FK) unless the whole
    /// family is in the batch, so listing it would let blocked parents at the
    /// head of the oldest-first scan starve retention (D-01). Children go
    /// first; the parent becomes a candidate on a later pass.
    /// Dispatched or unknown effect receipts also retain their instance and
    /// the current instance of their continuity, including historical effects.
    async fn list_instance_gc_candidates(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError>;

    /// Delete the given instances and all of their instance-keyed history in
    /// one transaction. Re-checks under row locks: ids that are no longer
    /// terminal (e.g. retried from the DLQ), whose parent became live, or that
    /// still have a child outside the set are skipped. Also skips instances
    /// with dispatched/unknown effects or whose continuity contains such
    /// effects. Reconciliation must resolve
    /// these receipts before their evidence can be removed by retention.
    /// Besides the `ON DELETE CASCADE` children and explicitly-deleted
    /// `step_logs` / `usage_events` / `instance_kv_state` / parent-scoped dedupe rows, this
    /// removes the worker-task attempt evidence (L1-02), event waits (L1-04)
    /// and the continuity record whose
    /// current instance is purged, with its receipts, placements, provenance
    /// and other continuity-scoped rows (L1-01). Returns the instances deleted.
    async fn purge_terminal_instances(&self, ids: &[InstanceId]) -> Result<u64, StorageError>;

    /// One bounded batch (at most `limit` rows per table) of the auxiliary
    /// retention sweep over append-only tables that have no other cleanup
    /// path; see [`AuxiliaryRetention`]. Returns the largest number of rows
    /// deleted from any single table, so a caller can keep draining while a
    /// batch comes back full.
    async fn delete_expired_auxiliary(
        &self,
        retention: &AuxiliaryRetention,
        limit: u32,
    ) -> Result<u64, StorageError>;

    /// Give space freed by the GC sweeps back to the OS where the backend
    /// needs it (L1-18). `SQLite`: `PRAGMA incremental_vacuum` (effective only
    /// on databases created with `auto_vacuum = INCREMENTAL`, the default for
    /// new files since this release) and a truncating WAL checkpoint.
    /// No-op on Postgres (autovacuum).
    async fn compact_storage(&self) -> Result<(), StorageError> {
        Ok(())
    }

    // === Externalized State ===

    /// Store a large payload externally, returning the `ref_key`.
    async fn save_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Write only while the instance is Running under `claim_token`.
    /// The ownership check and write share a transaction/row lock, so recovery
    /// cannot replace the claim between them. False means no result record was written.
    async fn save_externalized_state_claimed(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Persist multiple externalized payloads atomically in one call.
    ///
    /// The write-path counterpart of [`Self::batch_get_externalized_state`].
    /// Used when externalizing multiple context fields in the same scheduler
    /// tick so that a partial failure can't leave the `task_instances.context`
    /// markers pointing at ref-keys that don't exist.
    ///
    /// Backends must override this operation with an atomic implementation.
    /// The default accepts an empty batch and rejects payload writes before
    /// any mutation.
    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        let _ = instance_id;
        if entries.is_empty() {
            return Ok(());
        }
        Err(StorageError::Unsupported(
            "atomic externalized state batch writes".into(),
        ))
    }

    /// Retrieve an externalized payload by `ref_key`, **owned by
    /// `instance_id`**. A row whose owner differs is reported as absent:
    /// markers are plain JSON that can be forged into context/outputs, so the
    /// owner check is what keeps one instance (or tenant) from reading
    /// another's payload by naming its `ref_key`.
    async fn get_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError>;

    /// Read a complete instance payload catalog using an exclusive ref-key cursor.
    /// Returns at most min(limit, 1000) records in ref-key order, including
    /// encrypted/opaque payloads and expiry metadata. No sequence/tenant census.
    async fn list_externalized_entries(
        &self,
        instance_id: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::externalizing::ExternalizedEntry>, StorageError>;

    /// Restore a logical payload and its timestamps atomically. A ref key
    /// owned by another instance must return an error without changing it.
    async fn restore_externalized_entry(
        &self,
        entry: &crate::externalizing::ExternalizedEntry,
    ) -> Result<(), StorageError>;

    /// Retrieve multiple externalized payloads in one round-trip.
    ///
    /// Each request is an `(owner instance, ref_key)` pair; the result is
    /// keyed the same way and only contains rows actually owned by the
    /// requested instance (see [`Self::get_externalized_state`]). Absent
    /// entries mean the key did not exist for that owner (missing keys are
    /// **not** errors -- the scheduler's preload path treats them as
    /// "nothing to hydrate").
    ///
    /// The default impl just loops over [`Self::get_externalized_state`] so
    /// less-hot backends (memory/test) compile without extra work. Production
    /// backends should override with a single batched query (e.g. `ANY($1)` on
    /// Postgres, `IN (?,?,...)` on `SQLite`) to amortize round-trip cost.
    async fn batch_get_externalized_state(
        &self,
        refs: &[(InstanceId, String)],
    ) -> Result<HashMap<(InstanceId, String), serde_json::Value>, StorageError> {
        let mut out = HashMap::with_capacity(refs.len());
        for (instance_id, key) in refs {
            if let Some(v) = self.get_externalized_state(*instance_id, key).await? {
                out.insert((*instance_id, key.clone()), v);
            }
        }
        Ok(out)
    }

    /// Delete externalized state by `ref_key`.
    async fn delete_externalized_state(&self, ref_key: &str) -> Result<(), StorageError>;

    /// Delete up to `limit` `externalized_state` rows whose `expires_at` has
    /// elapsed. Returns the number of rows actually deleted.
    ///
    /// This is the GC sweeper's storage primitive (M4). Limiting per-sweep
    /// deletion prevents a single long transaction from blocking writers on a
    /// backlog of stale rows. The sweeper calls this on a fixed interval and
    /// logs the deletion count.
    ///
    /// Rows with `expires_at IS NULL` never expire and are never touched.
    /// The default impl returns `Ok(0)` so test/memory backends remain
    /// compilable without an implementation.
    async fn delete_expired_externalized_state(&self, limit: u32) -> Result<u64, StorageError>;

    // === Resource Pools ===

    async fn create_resource_pool(
        &self,
        pool: &orch8_types::pool::ResourcePool,
    ) -> Result<(), StorageError>;

    async fn get_resource_pool(
        &self,
        id: uuid::Uuid,
    ) -> Result<Option<orch8_types::pool::ResourcePool>, StorageError>;

    async fn list_resource_pools(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::pool::ResourcePool>, StorageError>;

    async fn update_pool_round_robin_index(
        &self,
        pool_id: uuid::Uuid,
        index: u32,
    ) -> Result<(), StorageError>;

    async fn delete_resource_pool(&self, id: uuid::Uuid) -> Result<(), StorageError>;

    async fn add_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError>;

    async fn list_pool_resources(
        &self,
        pool_id: uuid::Uuid,
    ) -> Result<Vec<orch8_types::pool::PoolResource>, StorageError>;

    async fn update_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError>;

    async fn delete_pool_resource(&self, id: uuid::Uuid) -> Result<(), StorageError>;

    /// Atomically increment the daily usage counter for a resource.
    /// Resets the counter if the date has changed.
    async fn increment_resource_usage(
        &self,
        resource_id: uuid::Uuid,
        today: chrono::NaiveDate,
    ) -> Result<(), StorageError>;

    // === Checkpoints ===

    /// Save a checkpoint for an instance.
    async fn save_checkpoint(
        &self,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<(), StorageError>;

    /// Apply an external checkpoint write only at the instance's current ownership epoch.
    async fn save_checkpoint_at_epoch(
        &self,
        _tenant: &TenantId,
        _expected_epoch: u64,
        _checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "checkpoint ownership fencing".into(),
        ))
    }

    /// Get the latest checkpoint for an instance.
    async fn get_latest_checkpoint(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError>;

    /// Read one checkpoint in the specified instance, regardless of its age.
    async fn get_checkpoint(
        &self,
        _instance_id: InstanceId,
        _checkpoint_id: Uuid,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        Err(StorageError::Unsupported("exact checkpoint lookup".into()))
    }

    /// List checkpoints for an instance (most recent first).
    async fn list_checkpoints(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError>;

    /// Page all checkpoints by immutable checkpoint ID for snapshot export.
    async fn list_checkpoint_page(
        &self,
        instance_id: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let _ = (instance_id, after, limit);
        Err(StorageError::Unsupported(
            "checkpoint history pagination".into(),
        ))
    }

    /// Delete old checkpoints, keeping only the latest N.
    async fn prune_checkpoints(
        &self,
        instance_id: InstanceId,
        keep: u32,
    ) -> Result<u64, StorageError>;

    /// Returns `None` when the requested epoch has lost write authority.
    async fn prune_checkpoints_at_epoch(
        &self,
        _tenant: &TenantId,
        _instance_id: InstanceId,
        _expected_epoch: u64,
        _keep: u32,
    ) -> Result<Option<u64>, StorageError> {
        Err(StorageError::Unsupported(
            "checkpoint ownership fencing".into(),
        ))
    }
}
