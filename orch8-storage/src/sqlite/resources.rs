//! Resource capability implementation, kept out of the backend facade.
use super::{
    DateTime, InstanceId, SqliteStorage, StorageError, TenantId, Utc, Uuid, async_trait,
    checkpoints, claimed_writes, externalized, externalized_snapshot, helpers, instances, kv_state,
    misc, pools, wasm_gc,
};

#[async_trait]
impl crate::ResourceStore for SqliteStorage {
    // === Artifacts ===

    fn artifacts_enabled(&self) -> bool {
        self.artifact_store.is_some()
    }

    async fn put_artifact(
        &self,
        instance_id: InstanceId,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .put(&instance_id.to_string(), content_type, bytes)
            .await
    }

    async fn put_artifact_with_id(
        &self,
        instance_id: InstanceId,
        artifact_id: Uuid,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .put_with_id(&instance_id.to_string(), artifact_id, content_type, bytes)
            .await
    }

    async fn get_artifact(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .get(key)
            .await
    }

    async fn put_shared_wasm_module(
        &self,
        tenant: &str,
        digest: &orch8_types::plugin::WasmArtifactDigest,
        bytes: bytes::Bytes,
    ) -> Result<(), StorageError> {
        wasm_gc::put(self, tenant, digest, bytes).await
    }

    async fn collect_unused_wasm_modules(
        &self,
        tenant: &TenantId,
        before: chrono::DateTime<chrono::Utc>,
        limit: u32,
        apply: bool,
    ) -> Result<Vec<String>, StorageError> {
        wasm_gc::collect(self, tenant, before, limit, apply).await
    }

    async fn get_shared_wasm_module(
        &self,
        tenant: &str,
        digest: &orch8_types::plugin::WasmArtifactDigest,
        limit: u64,
    ) -> Result<Option<bytes::Bytes>, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .get_wasm_module(tenant, digest, limit)
            .await
    }

    async fn delete_artifact(&self, key: &str) -> Result<(), StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .delete(key)
            .await
    }

    async fn list_artifacts(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::artifact::ArtifactMeta>, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .list(&instance_id.to_string())
            .await
    }

    async fn list_artifact_gc_candidates(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        instances::list_artifact_gc_candidates(self, cutoff, limit).await
    }

    async fn mark_artifacts_gced(&self, instance_id: InstanceId) -> Result<(), StorageError> {
        instances::mark_artifacts_gced(self, instance_id).await
    }

    async fn list_instance_gc_candidates(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        instances::list_instance_gc_candidates(self, cutoff, limit).await
    }

    async fn purge_terminal_instances(&self, ids: &[InstanceId]) -> Result<u64, StorageError> {
        instances::purge_terminal_instances(self, ids).await
    }

    async fn delete_expired_auxiliary(
        &self,
        retention: &crate::AuxiliaryRetention,
        limit: u32,
    ) -> Result<u64, StorageError> {
        misc::delete_expired_auxiliary(self, retention, limit).await
    }

    async fn compact_storage(&self) -> Result<(), StorageError> {
        // Bounded: at most ~8 MiB (2000 default-size pages) per call, so a
        // big backlog of free pages is returned over several GC ticks.
        sqlx::query("PRAGMA incremental_vacuum(2000)")
            .execute(&self.pool)
            .await?;
        // Fold the WAL back into the main file and shrink it; a busy reader
        // just makes this a partial checkpoint (not an error).
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    // === Instance KV State ===

    async fn list_instance_kv_page(
        &self,
        instance: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::restore::InstanceKvEntry>, StorageError> {
        kv_state::list_history_page(self, instance, after, limit).await
    }

    async fn set_instance_kv_expiring(
        &self,
        instance: InstanceId,
        key: &str,
        value: &serde_json::Value,
        expires_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await?;
        kv_state::write_instance_kv_on(&mut conn, instance, key, value, Some(expires_at)).await
    }

    async fn set_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        self.set_instance_kv_impl(instance_id, key, value).await
    }

    async fn set_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::cache(self, instance_id, key, value, claim_token).await
    }

    async fn get_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        key: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<crate::ClaimedRead<Option<serde_json::Value>>, StorageError> {
        self.get_instance_kv_claimed_impl(instance_id, tenant, key, claim_token)
            .await
    }

    async fn get_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        self.get_instance_kv_impl(instance_id, key).await
    }

    async fn get_all_instance_kv(
        &self,
        instance_id: InstanceId,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        self.get_all_instance_kv_impl(instance_id).await
    }

    async fn delete_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::delete_kv(self, instance_id, key, claim_token).await
    }

    async fn delete_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<(), StorageError> {
        self.delete_instance_kv_impl(instance_id, key).await
    }

    async fn delete_instance_kv_batch(
        &self,
        instance_id: InstanceId,
        keys: &[String],
    ) -> Result<(), StorageError> {
        self.delete_instance_kv_batch_impl(instance_id, keys).await
    }

    async fn set_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        self.set_shared_knowledge_impl(tenant_id, namespace, key, value)
            .await
    }

    async fn list_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        limit: u32,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        self.list_shared_knowledge_impl(tenant_id, namespace, limit)
            .await
    }

    async fn get_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        self.get_shared_knowledge_impl(tenant_id, namespace, key)
            .await
    }

    async fn delete_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(), StorageError> {
        self.delete_shared_knowledge_impl(tenant_id, namespace, key)
            .await
    }

    async fn delete_shared_knowledge_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), StorageError> {
        self.delete_shared_knowledge_batch_impl(tenant_id, namespace, keys)
            .await
    }

    // === Externalized State ===

    async fn save_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageError> {
        externalized::save(self, instance_id, ref_key, payload).await
    }

    async fn save_externalized_state_claimed(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::externalized(self, instance_id, ref_key, payload, claim_token).await
    }

    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        externalized::batch_save(self, instance_id, entries).await
    }

    async fn list_externalized_entries(
        &self,
        instance_id: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::externalizing::ExternalizedEntry>, StorageError> {
        externalized_snapshot::list(self, instance_id, after, limit).await
    }
    async fn restore_externalized_entry(
        &self,
        entry: &crate::externalizing::ExternalizedEntry,
    ) -> Result<(), StorageError> {
        externalized_snapshot::restore(self, entry).await
    }
    async fn get_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        externalized::get(self, instance_id, ref_key).await
    }

    async fn batch_get_externalized_state(
        &self,
        refs: &[(InstanceId, String)],
    ) -> Result<std::collections::HashMap<(InstanceId, String), serde_json::Value>, StorageError>
    {
        externalized::batch_get(self, refs).await
    }

    async fn delete_externalized_state(&self, ref_key: &str) -> Result<(), StorageError> {
        externalized::delete(self, ref_key).await
    }

    async fn delete_expired_externalized_state(&self, limit: u32) -> Result<u64, StorageError> {
        externalized::delete_expired(self, limit).await
    }

    // === Resource Pools ===

    async fn create_resource_pool(
        &self,
        pool: &orch8_types::pool::ResourcePool,
    ) -> Result<(), StorageError> {
        pools::create(self, pool).await
    }

    async fn get_resource_pool(
        &self,
        id: uuid::Uuid,
    ) -> Result<Option<orch8_types::pool::ResourcePool>, StorageError> {
        pools::get(self, id).await
    }

    async fn list_resource_pools(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::pool::ResourcePool>, StorageError> {
        pools::list(self, tenant_id).await
    }

    async fn update_pool_round_robin_index(
        &self,
        pool_id: uuid::Uuid,
        index: u32,
    ) -> Result<(), StorageError> {
        pools::update_round_robin(self, pool_id, index).await
    }

    async fn delete_resource_pool(&self, id: uuid::Uuid) -> Result<(), StorageError> {
        pools::delete(self, id).await
    }

    async fn add_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError> {
        pools::add_resource(self, resource).await
    }

    async fn list_pool_resources(
        &self,
        pool_id: uuid::Uuid,
    ) -> Result<Vec<orch8_types::pool::PoolResource>, StorageError> {
        pools::list_resources(self, pool_id).await
    }

    async fn update_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError> {
        pools::update_resource(self, resource).await
    }

    async fn delete_pool_resource(&self, id: uuid::Uuid) -> Result<(), StorageError> {
        pools::delete_resource(self, id).await
    }

    async fn increment_resource_usage(
        &self,
        resource_id: uuid::Uuid,
        today: chrono::NaiveDate,
    ) -> Result<(), StorageError> {
        pools::increment_usage(self, resource_id, today).await
    }

    // === Checkpoints ===

    async fn save_checkpoint(
        &self,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<(), StorageError> {
        checkpoints::save(self, checkpoint).await
    }

    async fn save_checkpoint_at_epoch(
        &self,
        tenant: &TenantId,
        expected_epoch: u64,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<bool, StorageError> {
        let mut transaction = helpers::begin_immediate(&self.pool).await?;
        if !checkpoints::owns_epoch_on(
            &mut transaction,
            tenant,
            checkpoint.instance_id,
            expected_epoch,
        )
        .await?
        {
            return Ok(false);
        }
        checkpoints::save_on(&mut transaction, checkpoint).await?;
        transaction.commit().await?;
        Ok(true)
    }

    async fn get_latest_checkpoint(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::get_latest(self, instance_id).await
    }

    async fn get_checkpoint(
        &self,
        instance_id: InstanceId,
        checkpoint_id: Uuid,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::get(self, instance_id, checkpoint_id).await
    }

    async fn list_checkpoints(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::list(self, instance_id, limit).await
    }

    async fn list_checkpoint_page(
        &self,
        instance_id: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::page(self, instance_id, after, limit).await
    }

    async fn prune_checkpoints(
        &self,
        instance_id: InstanceId,
        keep: u32,
    ) -> Result<u64, StorageError> {
        checkpoints::prune(self, instance_id, keep).await
    }

    async fn prune_checkpoints_at_epoch(
        &self,
        tenant: &TenantId,
        instance_id: InstanceId,
        expected_epoch: u64,
        keep: u32,
    ) -> Result<Option<u64>, StorageError> {
        let mut transaction = helpers::begin_immediate(&self.pool).await?;
        if !checkpoints::owns_epoch_on(&mut transaction, tenant, instance_id, expected_epoch)
            .await?
        {
            return Ok(None);
        }
        let count = checkpoints::prune_on(&mut transaction, instance_id, keep).await?;
        transaction.commit().await?;
        Ok(Some(count))
    }
}
