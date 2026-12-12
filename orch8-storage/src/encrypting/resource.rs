//! Encryption/delegation policy for this optional domain.
#![allow(clippy::wildcard_imports)]
use super::*;

passthrough_impl! {
    impl crate::ResourceStore for EncryptingStorage {
    // --- Artifacts ---
    // Artifact bytes are encrypted at rest (AES-256-GCM) in this wrapper before
    // they reach the object store, so blobs get the same protection as context
    // and credentials — independent of bucket-level SSE (which may be off, or
    // absent entirely on the local-filesystem backend).
    //
    // Encrypted blobs are framed with [`ARTIFACT_ENC_MAGIC`] so reads are
    // self-describing: a blob written *before* encryption was enabled (no magic)
    // is returned as-is rather than failing to decrypt. This makes turning the
    // encryption key on non-destructive for any pre-existing plaintext blobs.
    fn artifacts_enabled(&self) -> bool {
        self.inner.resources().is_ok_and(crate::ResourceStore::artifacts_enabled)
    }

    async fn put_artifact(
        &self,
        instance_id: InstanceId,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        let plaintext_len = bytes.len() as u64;
        let ciphertext = self
            .encryptor
            .encrypt_bytes(&bytes)
            .map_err(|e| StorageError::Backend(format!("artifact encrypt: {e}")))?;
        let mut framed = Vec::with_capacity(ARTIFACT_ENC_MAGIC.len() + ciphertext.len());
        framed.extend_from_slice(ARTIFACT_ENC_MAGIC);
        framed.extend_from_slice(&ciphertext);
        let mut aref = self
            .inner
            .resources()?.put_artifact(instance_id, content_type, bytes::Bytes::from(framed))
            .await?;
        // Report the *plaintext* size, not the on-disk ciphertext size, so the
        // ref the caller sees matches the bytes they put in.
        aref.size = plaintext_len;
        Ok(aref)
    }
    async fn put_artifact_with_id(
        &self,
        instance_id: InstanceId,
        artifact_id: Uuid,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        let key = format!("{instance_id}/{artifact_id}");
        if let Some(existing) = self.get_artifact(&key).await? {
            if existing != bytes {
                return Err(StorageError::Conflict(format!(
                    "artifact upload id {artifact_id} already contains different bytes"
                )));
            }
            return Ok(orch8_types::artifact::ArtifactRef {
                id: artifact_id.to_string(),
                instance_id: instance_id.to_string(),
                key: key.clone(),
                content_type: content_type.to_string(),
                size: bytes.len() as u64,
                uri: format!("artifact://{key}"),
            });
        }
        let plaintext_len = bytes.len() as u64;
        let ciphertext = self
            .encryptor
            .encrypt_bytes(&bytes)
            .map_err(|e| StorageError::Backend(format!("artifact encrypt: {e}")))?;
        let mut framed = Vec::with_capacity(ARTIFACT_ENC_MAGIC.len() + ciphertext.len());
        framed.extend_from_slice(ARTIFACT_ENC_MAGIC);
        framed.extend_from_slice(&ciphertext);
        match self
            .inner
            .resources()?.put_artifact_with_id(
                instance_id,
                artifact_id,
                content_type,
                bytes::Bytes::from(framed),
            )
            .await
        {
            Ok(mut artifact) => {
                artifact.size = plaintext_len;
                Ok(artifact)
            }
            Err(StorageError::Conflict(_)) => {
                let existing = self.get_artifact(&key).await?.ok_or_else(|| {
                    StorageError::Conflict(format!("artifact upload id {artifact_id} raced"))
                })?;
                if existing != bytes {
                    return Err(StorageError::Conflict(format!(
                        "artifact upload id {artifact_id} already contains different bytes"
                    )));
                }
                Ok(orch8_types::artifact::ArtifactRef {
                    id: artifact_id.to_string(),
                    instance_id: instance_id.to_string(),
                    key: key.clone(),
                    content_type: content_type.to_string(),
                    size: plaintext_len,
                    uri: format!("artifact://{key}"),
                })
            }
            Err(error) => Err(error),
        }
    }
    async fn get_artifact(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        match self.inner.resources()?.get_artifact(key).await? {
            Some(blob) => match blob.strip_prefix(ARTIFACT_ENC_MAGIC) {
                // Encrypted by this wrapper → decrypt.
                Some(ciphertext) => {
                    let plain = self
                        .encryptor
                        .decrypt_bytes(ciphertext)
                        .map_err(|e| StorageError::Backend(format!("artifact decrypt: {e}")))?;
                    Ok(Some(plain))
                }
                // No magic → stored before encryption was enabled; return as-is.
                None => Ok(Some(blob)),
            },
            None => Ok(None),
        }
    }

    // Module objects carry an externally verifiable content address over the
    // binary itself, independently of the framing used for run attachments.
    async fn put_shared_wasm_module(&self, tenant: &str, digest: &orch8_types::plugin::WasmArtifactDigest, bytes: bytes::Bytes) -> Result<(), StorageError>;
    async fn get_shared_wasm_module(&self, tenant: &str, digest: &orch8_types::plugin::WasmArtifactDigest, limit: u64) -> Result<Option<bytes::Bytes>, StorageError>;
    async fn collect_unused_wasm_modules(&self, tenant: &orch8_types::ids::TenantId, before: chrono::DateTime<chrono::Utc>, limit: u32, apply: bool) -> Result<Vec<String>, StorageError>;
    async fn delete_artifact(&self, key: &str) -> Result<(), StorageError>;
    async fn list_artifacts(&self, instance_id: InstanceId) -> Result<Vec<orch8_types::artifact::ArtifactMeta>, StorageError>;
    // Artifact deletion needs no crypto (delete-by-key is opaque), so delegate
    // straight to the inner backend. Explicit override rather than inheriting
    // the trait's provided method, to keep decorator coverage exhaustive.
    async fn delete_instance_artifacts(&self, instance_id: InstanceId) -> Result<u64, StorageError>;
    async fn list_artifact_gc_candidates(&self, cutoff: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<InstanceId>, StorageError>;
    async fn mark_artifacts_gced(&self, instance_id: InstanceId) -> Result<(), StorageError>;
    // No field on `TaskInstance`/`StepLog`/`AuditLogEntry` survives outside
    // `context.data` (already handled elsewhere) once the row is deleted, so
    // this is a pure pass-through -- nothing here to encrypt or decrypt.
    async fn delete_terminal_instances(&self, cutoff: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<u64, StorageError>;
    async fn list_instance_gc_candidates(&self, cutoff: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<InstanceId>, StorageError>;
    async fn purge_terminal_instances(&self, ids: &[InstanceId]) -> Result<u64, StorageError>;
    async fn delete_expired_auxiliary(&self, retention: &crate::AuxiliaryRetention, limit: u32) -> Result<u64, StorageError>;
    async fn compact_storage(&self) -> Result<(), StorageError>;

    // --- Instance KV State ---
    // Holds step-handler-defined state, including the agent step's
    // `__agent__:{block_id}` conversation-history checkpoint -- same data
    // class as `context.data`.
    async fn list_instance_kv_page(&self, instance: InstanceId, after: Option<&str>, limit: u32) -> Result<Vec<crate::restore::InstanceKvEntry>, StorageError> {
        let mut entries = self.inner.resources()?.list_instance_kv_page(instance, after, limit).await?;
        for entry in &mut entries {
            entry.value = self.decrypt_json_value(&entry.value)?;
        }
        Ok(entries)
    }

    async fn set_instance_kv_expiring(&self, instance: InstanceId, key: &str, value: &serde_json::Value, expires_at: DateTime<Utc>) -> Result<(), StorageError> {
        let value = self.encrypt_json_value(value)?;
        self.inner.resources()?.set_instance_kv_expiring(instance, key, &value, expires_at).await
    }

    async fn set_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_json_value(value)?;
        self.inner
            .resources()?.set_instance_kv(instance_id, key, &encrypted)
            .await
    }
    async fn set_instance_kv_claimed(&self, instance_id: InstanceId, key: &str, value: &serde_json::Value, claim_token: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_json_value(value)?;
        self.inner.resources()?.set_instance_kv_claimed(instance_id, key, &encrypted, claim_token).await
    }
    async fn get_instance_kv_claimed(&self, instance_id: InstanceId, tenant: &TenantId, key: &str, claim_token: DateTime<Utc>) -> Result<crate::ClaimedRead<Option<serde_json::Value>>, StorageError> {
        match self.inner.resources()?.get_instance_kv_claimed(instance_id, tenant, key, claim_token).await? {
            crate::ClaimedRead::Value(Some(value)) => Ok(crate::ClaimedRead::Value(Some(self.decrypt_json_value(&value)?))),
            other => Ok(other),
        }
    }
    async fn get_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        match self.inner.resources()?.get_instance_kv(instance_id, key).await? {
            Some(v) => Ok(Some(self.decrypt_json_value(&v)?)),
            None => Ok(None),
        }
    }
    async fn get_all_instance_kv(
        &self,
        instance_id: InstanceId,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        let raw = self.inner.resources()?.get_all_instance_kv(instance_id).await?;
        raw.into_iter()
            .map(|(k, v)| self.decrypt_json_value(&v).map(|dv| (k, dv)))
            .collect()
    }
    async fn delete_instance_kv_claimed(&self, instance_id: InstanceId, key: &str, claim_token: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
    async fn delete_instance_kv(&self, instance_id: InstanceId, key: &str) -> Result<(), StorageError>;
    async fn delete_instance_kv_batch(&self, instance_id: InstanceId, keys: &[String]) -> Result<(), StorageError>;

    async fn set_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_json_value(value)?;
        self.inner
            .resources()?.set_shared_knowledge(tenant_id, namespace, key, &encrypted)
            .await
    }
    async fn list_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        limit: u32,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        let raw = self
            .inner
            .resources()?.list_shared_knowledge(tenant_id, namespace, limit)
            .await?;
        raw.into_iter()
            .map(|(key, value)| self.decrypt_json_value(&value).map(|value| (key, value)))
            .collect()
    }
    async fn get_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        match self
            .inner
            .resources()?.get_shared_knowledge(tenant_id, namespace, key)
            .await?
        {
            Some(value) => Ok(Some(self.decrypt_json_value(&value)?)),
            None => Ok(None),
        }
    }
    async fn delete_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(), StorageError>;
    async fn delete_shared_knowledge_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), StorageError>;

    // --- Externalized State ---
    // Payloads pulled out of `context.data` by the externalization path carry
    // the same data class as inline context, so they get the same at-rest
    // protection here rather than landing in `externalized_state` as
    // plaintext.
    async fn save_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let encrypted = self.seal_externalized(instance_id, ref_key, payload).await?;
        self.inner
            .resources()?.save_externalized_state(instance_id, ref_key, &encrypted)
            .await
    }
    async fn save_externalized_state_claimed(&self, instance_id: InstanceId, ref_key: &str, payload: &serde_json::Value, claim_token: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError> {
        let encrypted = self.seal_externalized(instance_id, ref_key, payload).await?;
        self.inner.resources()?.save_externalized_state_claimed(instance_id, ref_key, &encrypted, claim_token).await
    }
    async fn list_externalized_entries(&self, instance_id: InstanceId, after: Option<&str>, limit: u32)
        -> Result<Vec<crate::externalizing::ExternalizedEntry>, StorageError> {
        let mut entries = self.inner.resources()?.list_externalized_entries(instance_id, after, limit).await?;
        for entry in &mut entries {
            entry.payload = self.open_externalized(instance_id, &entry.ref_key, &entry.payload).await?;
        }
        Ok(entries)
    }
    async fn restore_externalized_entry(&self, entry: &crate::externalizing::ExternalizedEntry) -> Result<(), StorageError> {
        let mut sealed = entry.clone();
        sealed.payload = self.seal_externalized(entry.instance_id, &entry.ref_key, &entry.payload).await?;
        self.inner.resources()?.restore_externalized_entry(&sealed).await
    }
    async fn get_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        match self.inner.resources()?.get_externalized_state(instance_id, ref_key).await? {
            Some(v) => Ok(Some(self.open_externalized(instance_id, ref_key, &v).await?)),
            None => Ok(None),
        }
    }
    async fn delete_externalized_state(&self, ref_key: &str) -> Result<(), StorageError>;

    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        let mut encrypted: Vec<(String, serde_json::Value)> = Vec::with_capacity(entries.len());
        for (k, v) in entries {
            encrypted.push((k.clone(), self.seal_externalized(instance_id, k, v).await?));
        }
        crate::ResourceStore::batch_save_externalized_state(self.inner.resources()?, instance_id, &encrypted)
            .await
    }
    async fn batch_get_externalized_state(
        &self,
        refs: &[(InstanceId, String)],
    ) -> Result<std::collections::HashMap<(InstanceId, String), serde_json::Value>, StorageError>
    {
        let raw = self.inner.resources()?.batch_get_externalized_state(refs).await?;
        let mut out = std::collections::HashMap::with_capacity(raw.len());
        for ((instance_id, ref_key), stored) in raw {
            let value = self.open_externalized(instance_id, &ref_key, &stored).await?;
            out.insert((instance_id, ref_key), value);
        }
        Ok(out)
    }
    async fn delete_expired_externalized_state(&self, limit: u32) -> Result<u64, StorageError>;

    // --- Resource Pools (pass-through) ---
    async fn create_resource_pool(&self, pool: &orch8_types::pool::ResourcePool) -> Result<(), StorageError>;
    async fn get_resource_pool(&self, id: Uuid) -> Result<Option<orch8_types::pool::ResourcePool>, StorageError>;
    async fn list_resource_pools(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Vec<orch8_types::pool::ResourcePool>, StorageError>;
    async fn update_pool_round_robin_index(&self, pool_id: Uuid, index: u32) -> Result<(), StorageError>;
    async fn delete_resource_pool(&self, id: Uuid) -> Result<(), StorageError>;
    async fn add_pool_resource(&self, resource: &orch8_types::pool::PoolResource) -> Result<(), StorageError>;
    async fn list_pool_resources(&self, pool_id: Uuid) -> Result<Vec<orch8_types::pool::PoolResource>, StorageError>;
    async fn update_pool_resource(&self, resource: &orch8_types::pool::PoolResource) -> Result<(), StorageError>;
    async fn delete_pool_resource(&self, id: Uuid) -> Result<(), StorageError>;
    async fn increment_resource_usage(&self, resource_id: Uuid, today: chrono::NaiveDate) -> Result<(), StorageError>;

    // --- Checkpoints ---
    // `checkpoint_data` holds a snapshot of execution state including agent
    // message history -- the same data class as `context.data`.
    async fn save_checkpoint(
        &self,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<(), StorageError> {
        if FieldEncryptor::is_encrypted(&checkpoint.checkpoint_data) {
            return self.inner.resources()?.save_checkpoint(checkpoint).await;
        }
        let mut cp = checkpoint.clone();
        cp.checkpoint_data = self.encrypt_json_value(&cp.checkpoint_data)?;
        self.inner.resources()?.save_checkpoint(&cp).await
    }
    async fn save_checkpoint_at_epoch(&self, tenant: &TenantId, expected_epoch: u64, checkpoint: &orch8_types::checkpoint::Checkpoint) -> Result<bool, StorageError> {
        let mut cp = checkpoint.clone();
        cp.checkpoint_data = self.encrypt_json_value(&cp.checkpoint_data)?;
        self.inner.resources()?.save_checkpoint_at_epoch(tenant, expected_epoch, &cp).await
    }
    async fn prune_checkpoints_at_epoch(&self, tenant: &TenantId, instance_id: InstanceId, expected_epoch: u64, keep: u32) -> Result<Option<u64>, StorageError>;
    async fn get_latest_checkpoint(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut cp = self.inner.resources()?.get_latest_checkpoint(instance_id).await?;
        if let Some(ref mut c) = cp {
            c.checkpoint_data = self.decrypt_json_value(&c.checkpoint_data)?;
        }
        Ok(cp)
    }
    async fn get_checkpoint(
        &self,
        instance_id: InstanceId,
        checkpoint_id: Uuid,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut checkpoint = self.inner.resources()?.get_checkpoint(instance_id, checkpoint_id).await?;
        if let Some(row) = &mut checkpoint {
            row.checkpoint_data = self.decrypt_json_value(&row.checkpoint_data)?;
        }
        Ok(checkpoint)
    }
    async fn list_checkpoints(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut cps = self.inner.resources()?.list_checkpoints(instance_id, limit).await?;
        for c in &mut cps {
            c.checkpoint_data = self.decrypt_json_value(&c.checkpoint_data)?;
        }
        Ok(cps)
    }
    async fn list_checkpoint_page(
        &self,
        instance_id: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut checkpoints = self.inner.resources()?.list_checkpoint_page(instance_id, after, limit).await?;
        for checkpoint in &mut checkpoints {
            checkpoint.checkpoint_data = self.decrypt_json_value(&checkpoint.checkpoint_data)?;
        }
        Ok(checkpoints)
    }

    async fn prune_checkpoints(&self, instance_id: InstanceId, keep: u32) -> Result<u64, StorageError>;
    }
}
