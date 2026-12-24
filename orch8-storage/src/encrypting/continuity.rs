//! Encryption/delegation policy for this optional domain.
#![allow(clippy::wildcard_imports)]
use super::*;

passthrough_impl! {
    impl crate::ContinuityStore for EncryptingStorage {
    async fn park_instance_for_ownership(&self, command: &crate::ownership_parking::OwnershipPark) -> Result<bool, StorageError>;
    async fn is_delegation_proxy_quarantined(&self, instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
    async fn get_published_delegation_input(&self,tenant:&orch8_types::ids::TenantId,task:uuid::Uuid)->Result<Option<crate::delegation_input::PublishedDelegationInput>,StorageError>{
        let Some(mut input)=self.inner.continuity()?.get_published_delegation_input(tenant,task).await? else {return Ok(None)};
        input.stored_input=self.decrypt_json_value(&input.stored_input).map_err(|_| crate::delegation_input::invalid())?;
        Ok(Some(input))
    }
    async fn get_published_delegation_definition(&self,tenant:&orch8_types::ids::TenantId,task:uuid::Uuid)->Result<Option<crate::delegation_definition::PublishedDelegationDefinition>,StorageError>;
    async fn get_delegation_publication(&self,tenant:&orch8_types::ids::TenantId,id:uuid::Uuid)->Result<Option<crate::delegation_publication::DelegationPublication>,StorageError>;
    async fn publish_delegation(&self,intent:&crate::delegation_publication::DelegationPublishIntent)->Result<crate::delegation_publication::DelegationPublishResult,StorageError>{
        let task=self.encrypt_worker_task(&intent.task)?.into_owned();
        let parent=self.encrypt_instance(&intent.parent)?.into_owned();
        let input=self.encrypt_json_value(&intent.stored_input)?;
        self.inner.continuity()?.publish_delegation(&intent.clone().sealed(task,parent,input)?).await
    }

        async fn is_physical_instance_retired(&self, instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
        async fn create_continuity_execution(&self, execution: &orch8_types::continuity::ContinuityExecution) -> Result<(), StorageError>;
        async fn get_continuity_execution(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuityId) -> Result<Option<orch8_types::continuity::ContinuityExecution>, StorageError>;
        async fn get_continuity_execution_by_instance(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId) -> Result<Option<orch8_types::continuity::ContinuityExecution>, StorageError>;
        async fn get_continuity_execution_touching_instance(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId) -> Result<Option<orch8_types::continuity::ContinuityExecution>, StorageError>;
        async fn list_continuity_locations(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity::ContinuityLocation>, StorageError>;
        async fn cas_continuity_owner(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuityId, expected_epoch: orch8_types::continuity::ExecutionEpoch, expected_owner: orch8_types::continuity::RuntimeId, next: &orch8_types::continuity::ContinuityExecution) -> Result<bool, StorageError>;
        async fn release_migrated_instance(&self, staged: &orch8_types::continuity::ContinuityExecution, state: &orch8_types::migration::MigratedInstanceState) -> Result<bool, StorageError> {
            let mut state = state.clone();
            for key in &mut state.instance_kv {
                key.value = self.encrypt_json_value(&key.value)?;
            }
            for checkpoint in &mut state.checkpoints {
                checkpoint.checkpoint_data = self.encrypt_json_value(&checkpoint.checkpoint_data)?;
            }
            self.inner.continuity()?.release_migrated_instance(staged, &state).await
        }
        async fn create_handoff(&self, handoff: &orch8_types::continuity::ExecutionHandoff) -> Result<(), StorageError>;
        async fn get_handoff(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::HandoffId) -> Result<Option<orch8_types::continuity::ExecutionHandoff>, StorageError>;
        async fn list_handoffs(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, before: Option<orch8_types::continuity::HandoffId>, limit: u32) -> Result<Vec<orch8_types::continuity::HandoffSummary>, StorageError>;
        async fn cas_handoff(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::HandoffId, expected_state: orch8_types::continuity::HandoffState, expected_version: u64, next: &orch8_types::continuity::ExecutionHandoff) -> Result<bool, StorageError>;
        async fn accept_handoff(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, accepted_handoff: &orch8_types::continuity::ExecutionHandoff, expected_execution: &orch8_types::continuity::ContinuityExecution, accepted_execution: &orch8_types::continuity::ContinuityExecution) -> Result<bool, StorageError>;
        async fn commit_handoff_export(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, exported_handoff: &orch8_types::continuity::ExecutionHandoff, expected_execution: &orch8_types::continuity::ContinuityExecution, transferring_execution: &orch8_types::continuity::ContinuityExecution) -> Result<bool, StorageError>;
        async fn commit_handoff_export_with_provenance(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, exported_handoff: &orch8_types::continuity::ExecutionHandoff, expected_execution: &orch8_types::continuity::ContinuityExecution, transferring_execution: &orch8_types::continuity::ContinuityExecution, provenance: &orch8_types::continuity::ProvenanceEntry) -> Result<bool, StorageError>;
        async fn resume_handoff(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, resumed_handoff: &orch8_types::continuity::ExecutionHandoff, destination_instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
        async fn save_capsule_manifest(&self, manifest: &orch8_types::continuity::CapsuleManifest) -> Result<(), StorageError>;
        async fn get_capsule_manifest(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::CapsuleId) -> Result<Option<orch8_types::continuity::CapsuleManifest>, StorageError>;
        async fn import_capsule_instance(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance: &orch8_types::instance::TaskInstance, checkpoint: &orch8_types::checkpoint::Checkpoint) -> Result<orch8_types::ids::InstanceId, StorageError> {
            let encrypted_instance = self.encrypt_instance(instance)?;
            let mut encrypted_checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&encrypted_checkpoint.checkpoint_data) {
                encrypted_checkpoint.checkpoint_data = self.encrypt_json_value(&encrypted_checkpoint.checkpoint_data)?;
            }
            self.inner.continuity()?.import_capsule_instance(capsule_id, destination_runtime_id, encrypted_instance.as_ref(), &encrypted_checkpoint).await
        }
        async fn import_capsule_instance_with_outputs(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance: &orch8_types::instance::TaskInstance, checkpoint: &orch8_types::checkpoint::Checkpoint, outputs: &[orch8_types::output::BlockOutput]) -> Result<orch8_types::ids::InstanceId, StorageError> {
            crate::restore::validate_capsule_output_import(instance, checkpoint, outputs)?;
            let encrypted_instance = self.encrypt_instance(instance)?;
            let mut encrypted_checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&encrypted_checkpoint.checkpoint_data) {
                encrypted_checkpoint.checkpoint_data = self.encrypt_json_value(&encrypted_checkpoint.checkpoint_data)?;
            }
            let encrypted_outputs = outputs.iter().map(|output| self.encrypt_block_output(output).map(std::borrow::Cow::into_owned)).collect::<Result<Vec<_>, _>>()?;
            self.inner.continuity()?.import_capsule_instance_with_outputs(capsule_id, destination_runtime_id, encrypted_instance.as_ref(), &encrypted_checkpoint, &encrypted_outputs).await
        }
        async fn import_capsule_snapshot(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, snapshot: &crate::restore::InstanceSnapshot, checkpoint: &orch8_types::checkpoint::Checkpoint) -> Result<InstanceId, StorageError> {
            snapshot.checked_nodes()?;
            crate::restore::validate_capsule_output_import(&snapshot.instance, checkpoint, &snapshot.outputs)?;
            let sealed = self.encrypt_snapshot(snapshot).await?;
            let mut checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&checkpoint.checkpoint_data) {
                checkpoint.checkpoint_data = self.encrypt_json_value(&checkpoint.checkpoint_data)?;
            }
            self.inner.continuity()?.import_capsule_snapshot(capsule_id, destination_runtime_id, &sealed, &checkpoint).await
        }
        async fn import_capsule_recovery(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, snapshot: &crate::restore::InstanceSnapshot, checkpoint: &orch8_types::checkpoint::Checkpoint, effects: Option<&crate::portable_effects::CapsuleEffectImport>) -> Result<InstanceId, StorageError> {
            snapshot.checked_nodes()?;
            crate::restore::validate_capsule_output_import(&snapshot.instance, checkpoint, &snapshot.outputs)?;
            let sealed = self.encrypt_snapshot(snapshot).await?;
            let mut checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&checkpoint.checkpoint_data) {
                checkpoint.checkpoint_data = self.encrypt_json_value(&checkpoint.checkpoint_data)?;
            }
            self.inner.continuity()?.import_capsule_recovery(capsule_id, destination_runtime_id, &sealed, &checkpoint, effects).await
        }
        async fn prepare_local_migration_snapshot(&self, request: &crate::local_migration::LocalMigrationSnapshotRequest) -> Result<crate::local_migration::LocalMigrationSnapshotCapture,StorageError> {
            let mut captured=self.inner.continuity()?.prepare_local_migration_snapshot(request).await?;
            if let crate::local_migration::LocalMigrationSnapshotCapture::Ready(snapshot)=&mut captured {
                self.open_source_snapshot(&mut snapshot.source).await?;
                snapshot.record=self.decrypt_live_migration(snapshot.record.clone())?;
            }
            Ok(captured)
        }
        async fn capture_capsule_cut(&self, request: &crate::capsule_export::CapsuleCutRequest) -> Result<crate::capsule_export::CapsuleCutCapture, StorageError> {
            let mut captured = self.inner.continuity()?.capture_capsule_cut(request).await?;
            if let crate::capsule_export::CapsuleCutCapture::Ready(cut) = &mut captured
                && let Some(snapshot) = &mut cut.snapshot {
                    let opened=self.open_source_snapshot(snapshot).await;
                    if let Err(error) = opened {
                        self.inner.continuity()?.abort_preparing_capsule_cut(&request.owner.tenant_id, cut.id).await?;
                        return Err(error);
                    }
            }
            Ok(captured)
        }
        async fn seal_capsule_cut(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId, manifest: &orch8_types::continuity::CapsuleManifest, sealed: &[u8]) -> Result<crate::capsule_export::CapsuleSourceCut, StorageError>;
        async fn abort_preparing_capsule_cut(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId) -> Result<bool, StorageError>;
        async fn acknowledge_capsule_cut(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId, accepted: &orch8_types::continuity::ContinuityExecution) -> Result<crate::capsule_export::CapsuleCutReceipt, StorageError>;
        async fn capsule_cut_publishable(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId) -> Result<bool, StorageError>;
        async fn claim_retired_capsule_artifacts(&self, now: DateTime<Utc>, retry_at: DateTime<Utc>, limit: u32) -> Result<Vec<String>, StorageError>;
        async fn activate_capsule_import(&self, tenant: &TenantId, capsule: orch8_types::continuity::CapsuleId, runtime: orch8_types::continuity::RuntimeId, instance: InstanceId, now: DateTime<Utc>) -> Result<(), StorageError>;
        async fn record_external_capsule_import(&self, tenant_id: &orch8_types::ids::TenantId, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance_id: orch8_types::ids::InstanceId, imported_at: chrono::DateTime<chrono::Utc>) -> Result<orch8_types::ids::InstanceId, StorageError>;
        async fn is_capsule_import_instance(&self, tenant_id: &orch8_types::ids::TenantId, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
        async fn upsert_runtime_capabilities(&self, tenant_id: &orch8_types::ids::TenantId, capabilities: &orch8_types::continuity::RuntimeCapabilities) -> Result<(), StorageError>;
        async fn list_runtime_capabilities(&self, tenant_id: &orch8_types::ids::TenantId, observed_after: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<orch8_types::continuity::RuntimeCapabilities>, StorageError>;
        async fn get_runtime_capability(&self, tenant_id: &orch8_types::ids::TenantId, runtime_id: orch8_types::continuity::RuntimeId, observed_after: chrono::DateTime<chrono::Utc>) -> Result<Option<orch8_types::continuity::RuntimeCapabilities>, StorageError>;
        async fn list_runtime_capabilities_by_kind(&self, tenant_id: &orch8_types::ids::TenantId, observed_after: chrono::DateTime<chrono::Utc>, kinds: &[orch8_types::continuity::RuntimeKind], per_kind_limit: u32) -> Result<Vec<orch8_types::continuity::RuntimeCapabilities>, StorageError>;
        async fn prune_expired_runtime_capabilities(&self, expired_before: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<u64, StorageError>;
        async fn create_effect_receipt(&self, receipt: &orch8_types::continuity::EffectReceipt) -> Result<(), StorageError>;
        async fn ensure_effect_receipt(&self, receipt: &orch8_types::continuity::EffectReceipt) -> Result<orch8_types::continuity::EffectReceipt, StorageError>;
        async fn ensure_effect_attempt(&self, candidate: &orch8_types::continuity::EffectReceipt, legacy_id: orch8_types::continuity::EffectId) -> Result<orch8_types::continuity::EffectReceipt, StorageError>;
        async fn find_unresolved_effect_receipt(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, instance_id: orch8_types::ids::InstanceId, block_id: &orch8_types::ids::BlockId, attempt: u32) -> Result<Option<orch8_types::continuity::EffectReceipt>, StorageError>;
    async fn delete_effect_receipts_for_blocks_claimed(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId], claim_token: DateTime<Utc>) -> Result<Option<u64>, StorageError>;
    async fn retire_effect_attempts_for_blocks_claimed(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId], claim_token: DateTime<Utc>) -> Result<Option<u64>, StorageError>;
    async fn retire_composite_retry_effects(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId], claim_token: DateTime<Utc>) -> Result<crate::ClaimedRead<Option<orch8_types::continuity::EffectReceipt>>, StorageError>;

        async fn delete_effect_receipts_for_blocks(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId, block_ids: &[orch8_types::ids::BlockId]) -> Result<u64, StorageError>;
        async fn retire_effect_attempts_for_blocks(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId, block_ids: &[orch8_types::ids::BlockId]) -> Result<u64, StorageError>;
        async fn get_effect_receipt(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::EffectId) -> Result<Option<orch8_types::continuity::EffectReceipt>, StorageError>;
        async fn cas_effect_receipt(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::EffectId, expected_state: orch8_types::continuity::EffectState, next: &orch8_types::continuity::EffectReceipt) -> Result<bool, StorageError>;
        async fn resolve_effect_with_provenance(&self, expected: &orch8_types::continuity::EffectReceipt, next: &orch8_types::continuity::EffectReceipt, entry: &orch8_types::continuity::ProvenanceEntry) -> Result<crate::effect_resolution::EffectResolutionCommit, StorageError>;
        async fn dispatch_effect_receipt_owned(&self, tenant_id: &orch8_types::ids::TenantId, next: &orch8_types::continuity::EffectReceipt, fence: &crate::EffectDispatchFence, at_most_once: bool) -> Result<orch8_types::continuity::EffectDispatchOutcome, StorageError>;
        async fn dispatch_effect_receipt_at_most_once(&self, tenant_id: &orch8_types::ids::TenantId, next: &orch8_types::continuity::EffectReceipt) -> Result<orch8_types::continuity::EffectDispatchOutcome, StorageError>;
        async fn list_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity::EffectReceipt>, StorageError>;
        async fn list_unknown_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, limit: u32, after: Option<(chrono::DateTime<chrono::Utc>, orch8_types::continuity::EffectId)>) -> Result<Vec<orch8_types::continuity::EffectReceipt>, StorageError>;
        async fn collect_compensation_effects(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<Vec<crate::CompensationEffect>, StorageError>;
        async fn summarize_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<crate::EffectLedgerStatus, StorageError>;
        async fn audit_effect_at_most_once(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, kind: orch8_types::continuity::EffectKind, candidate: Option<&orch8_types::continuity::EffectReceipt>) -> Result<crate::EffectAtMostOnceAudit, StorageError>;
        async fn page_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, after: Option<&crate::EffectReceiptCursor>, limit: u32) -> Result<crate::EffectReceiptPage, StorageError>;
        async fn export_effect_attempts(&self, owner: &orch8_types::continuity::ContinuityExecution) -> Result<(Vec<orch8_types::continuity::CapsuleEffectBinding>, Vec<orch8_types::ids::BlockId>), StorageError>;
        async fn load_effect_guards(&self, tenant: &orch8_types::ids::TenantId, continuity: orch8_types::continuity::ContinuityId, sequence: orch8_types::ids::SequenceId, version: i32, kind: Option<orch8_types::continuity::EffectKind>) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError>;
        async fn append_provenance(&self, entry: &orch8_types::continuity::ProvenanceEntry) -> Result<(), StorageError>;
        async fn commit_residency_evaluation(&self, record: &orch8_types::continuity_advanced::RecordedResidencyEvaluation) -> Result<bool, StorageError>;
        async fn get_residency_evaluation(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, evaluation_id: uuid::Uuid) -> Result<Option<orch8_types::continuity_advanced::RecordedResidencyEvaluation>, StorageError>;
        async fn list_residency_evaluations(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, before: Option<uuid::Uuid>, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::ResidencyEvaluationSummary>, StorageError>;
        async fn get_provenance_head(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<Option<orch8_types::continuity::ProvenanceEntry>, StorageError>;
        async fn get_provenance_entry(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, entry_id: uuid::Uuid) -> Result<Option<orch8_types::continuity::ProvenanceEntry>, StorageError>;
        async fn list_provenance(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity::ProvenanceEntry>, StorageError>;
        async fn commit_federation_signature(&self, record: &orch8_types::continuity_advanced::RecordedFederationSignature) -> Result<bool, StorageError>;
        async fn get_federation_signature(&self, tenant_id: &TenantId, continuity_id: orch8_types::continuity::ContinuityId, receipt_id: uuid::Uuid) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationSignature>, StorageError>;
        async fn commit_federation_acceptance(&self, record: &orch8_types::continuity_advanced::RecordedFederationAcceptance, replay_until: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn get_federation_acceptance(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, receipt_id: uuid::Uuid) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationAcceptance>, StorageError>;
        async fn accept_federation_message(&self, envelope: &orch8_types::continuity_advanced::FederationEnvelope, envelope_sha256: &str, accepted_at: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn upsert_federation_peer(&self, peer: &orch8_types::federation::FederationPeerRecord) -> Result<(), StorageError>;
        async fn get_federation_peer(&self, tenant_id: &orch8_types::ids::TenantId, peer_id: orch8_types::continuity_advanced::FederationPeerId) -> Result<Option<orch8_types::federation::FederationPeerRecord>, StorageError>;
        async fn list_federation_peers(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Vec<orch8_types::federation::FederationPeerRecord>, StorageError>;
        async fn delete_federation_peer(&self, tenant_id: &orch8_types::ids::TenantId, peer_id: orch8_types::continuity_advanced::FederationPeerId) -> Result<bool, StorageError>;
        // Call records carry the disclosed input and the remote result: both
        // get the same at-rest protection as `context.data`.
        async fn create_federation_call(&self, call: &orch8_types::federation::FederationCall) -> Result<bool, StorageError> {
            let sealed = self.seal_federation_call(call)?;
            self.inner.continuity()?.create_federation_call(&sealed).await
        }
        async fn create_federation_call_claimed(&self, call: &orch8_types::federation::FederationCall, claim_token: chrono::DateTime<chrono::Utc>) -> Result<Option<bool>, StorageError> {
            let sealed = self.seal_federation_call(call)?;
            self.inner.continuity()?.create_federation_call_claimed(&sealed, claim_token).await
        }
        async fn get_federation_call(&self, tenant_id: &orch8_types::ids::TenantId, call_id: Uuid) -> Result<Option<orch8_types::federation::FederationCall>, StorageError> {
            match self.inner.continuity()?.get_federation_call(tenant_id, call_id).await? {
                Some(call) => Ok(Some(self.open_federation_call(call)?)),
                None => Ok(None),
            }
        }
        async fn list_federation_call_locators(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId, block_id: Option<&orch8_types::ids::BlockId>, after: Option<Uuid>, limit: u32) -> Result<Vec<orch8_types::federation::FederationCallLocator>, StorageError>;
        async fn cas_federation_call(&self, expected_version: u64, next: &orch8_types::federation::FederationCall) -> Result<bool, StorageError> {
            let sealed = self.seal_federation_call(next)?;
            self.inner.continuity()?.cas_federation_call(expected_version, &sealed).await
        }
        async fn list_due_federation_calls(&self, now: DateTime<Utc>, limit: u32) -> Result<Vec<orch8_types::federation::FederationCall>, StorageError> {
            self.inner
                .continuity()?.list_due_federation_calls(now, limit)
                .await?
                .into_iter()
                .map(|call| self.open_federation_call(call))
                .collect()
        }
        async fn get_region_fence(&self) -> Result<Option<orch8_types::federation::RegionFence>, StorageError>;
        async fn advance_region_fence(&self, expected_epoch: Option<u64>, next: &orch8_types::federation::RegionFence) -> Result<bool, StorageError>;
        async fn save_incident_reproduction(&self, reproduction: &orch8_types::dlq::DlqIncidentReproduction) -> Result<(), StorageError>;
        async fn list_incident_reproductions(&self, tenant_id: &orch8_types::ids::TenantId, fingerprint: &str, limit: u32) -> Result<Vec<orch8_types::dlq::DlqIncidentReproduction>, StorageError>;
        async fn list_incident_reproductions_after(&self, tenant_id: &orch8_types::ids::TenantId, fingerprint: &str, after: orch8_types::continuity_advanced::IncidentCaseId, limit: u32) -> Result<Vec<orch8_types::dlq::DlqIncidentReproduction>, StorageError>;
        async fn get_incident_reproduction(&self, tenant_id: &orch8_types::ids::TenantId, fingerprint: &str, id: orch8_types::continuity_advanced::IncidentCaseId) -> Result<Option<orch8_types::dlq::DlqIncidentReproduction>, StorageError>;
        async fn create_continuation_grant(&self, grant: &orch8_types::continuity::ContinuationGrant) -> Result<(), StorageError>;
        async fn get_continuation_grant(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuationGrantId) -> Result<Option<orch8_types::continuity::ContinuationGrant>, StorageError>;
        async fn consume_continuation_grant(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuationGrantId, nonce_sha256: &str, now: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn cas_continuation_grant_state(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuationGrantId, expected: orch8_types::continuity::ContinuationGrantState, next: &orch8_types::continuity::ContinuationGrant) -> Result<bool, StorageError>;
        async fn save_placement_decision(&self, decision: &orch8_types::continuity::PlacementDecision) -> Result<(), StorageError>;
        async fn get_placement_decision(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::PlacementDecisionId) -> Result<Option<orch8_types::continuity::PlacementDecision>, StorageError>;
        async fn create_continuity_stream(&self, stream: &orch8_types::continuity::ContinuityStream) -> Result<(), StorageError>;
        async fn get_continuity_stream(&self, tenant_id: &orch8_types::ids::TenantId, stream_id: orch8_types::continuity::StreamId) -> Result<Option<orch8_types::continuity::ContinuityStream>, StorageError>;
        async fn append_stream_frame(&self, frame: &orch8_types::continuity::StreamFrame) -> Result<bool, StorageError>;
        async fn list_stream_frames(&self, tenant_id: &orch8_types::ids::TenantId, stream_id: orch8_types::continuity::StreamId, after_sequence: Option<u64>, now: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<orch8_types::continuity::StreamFrame>, StorageError>;
        async fn retract_stream_frames(&self, tenant_id: &orch8_types::ids::TenantId, stream_id: orch8_types::continuity::StreamId, epoch: orch8_types::continuity::ExecutionEpoch, after_sequence: u64) -> Result<u64, StorageError>;
        async fn stage_migration_chunk(&self, tenant: &TenantId, digest: &str, index: u32, payload: &[u8]) -> Result<bool, StorageError> {
            let sealed = self.encryptor.encrypt_bytes(payload).map_err(|error| StorageError::Encryption(error.to_string()))?;
            self.inner.continuity()?.stage_migration_chunk(tenant, digest, index, &sealed).await
        }
        async fn read_migration_chunk(&self, tenant: &TenantId, digest: &str, index: u32) -> Result<Option<Vec<u8>>, StorageError> {
            self.inner.continuity()?.read_migration_chunk(tenant, digest, index).await?.map(|sealed| {
                self.encryptor.decrypt_bytes(&sealed).map_err(|error| StorageError::Encryption(error.to_string()))
            }).transpose()
        }
        async fn clear_migration_chunks(&self, tenant: &TenantId, digest: &str) -> Result<(), StorageError>;
        async fn complete_migration_upload(&self, receipt: &orch8_types::migration::StagedMigrationImportReceipt) -> Result<(), StorageError>;
        async fn get_migration_upload_receipt(&self, tenant: &TenantId, digest: &str) -> Result<Option<orch8_types::migration::StagedMigrationImportReceipt>, StorageError>;
        async fn save_live_migration(&self, record: &orch8_types::continuity_advanced::LiveMigrationRecord) -> Result<(), StorageError> {
            let encrypted = self.encrypt_live_migration(record)?;
            self.inner.continuity()?.save_live_migration(&encrypted).await
        }
        async fn get_live_migration(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity_advanced::MigrationPlanId) -> Result<Option<orch8_types::continuity_advanced::LiveMigrationRecord>, StorageError> {
            self.inner
                .continuity()?.get_live_migration(tenant_id, id)
                .await?
                .map(|record| self.decrypt_live_migration(record))
                .transpose()
        }
        async fn list_live_migrations(&self, tenant_id: &TenantId, continuity_id: orch8_types::continuity::ContinuityId, before: Option<orch8_types::continuity_advanced::MigrationPlanId>, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::LiveMigrationSummary>, StorageError>;
        async fn cas_live_migration(&self, tenant_id: &orch8_types::ids::TenantId, expected: &orch8_types::continuity_advanced::LiveMigrationRecord, next: &orch8_types::continuity_advanced::LiveMigrationRecord) -> Result<bool, StorageError> {
            let encrypted_expected = self.encrypt_live_migration(expected)?;
            let encrypted_next = self.encrypt_live_migration(next)?;
            self.inner
                .continuity()?.cas_live_migration(tenant_id, &encrypted_expected, &encrypted_next)
                .await
        }
        async fn commit_live_migration_transition(&self, transition: crate::LiveMigrationTransition<'_>) -> Result<bool, StorageError> {
            let encrypted_expected = self.encrypt_live_migration(transition.expected_record)?;
            let encrypted_next = self.encrypt_live_migration(transition.next_record)?;
            let encrypted_context = self.encrypt_context(transition.checkpoint.instance_id, transition.next_context)?;
            let mut encrypted_checkpoint = transition.checkpoint.clone();
            encrypted_checkpoint.checkpoint_data =
                self.encrypt_json_value(&transition.checkpoint.checkpoint_data)?;
            self.inner
                .continuity()?.commit_live_migration_transition(crate::LiveMigrationTransition {
                    tenant_id: transition.tenant_id,
                    expected_record: &encrypted_expected,
                    next_record: &encrypted_next,
                    expected_execution: transition.expected_execution,
                    next_execution: transition.next_execution,
                    expected_instance_state: transition.expected_instance_state,
                    expected_instance_updated_at: transition.expected_instance_updated_at,
                    expected_checkpoint_id: transition.expected_checkpoint_id,
                    expected_source_fingerprint: transition.expected_source_fingerprint,
                    expected_target_sequence: transition.expected_target_sequence,
                    next_instance_state: transition.next_instance_state,
                    next_fire_at: transition.next_fire_at,
                    next_sequence_id: transition.next_sequence_id,
                    next_context: encrypted_context.as_ref(),
                    checkpoint: &encrypted_checkpoint,
                    forbid_effects_epoch: transition.forbid_effects_epoch,
                })
                .await
        }
        async fn begin_compensation_run(&self, start: crate::CompensationStart<'_>) -> Result<bool, StorageError> {
            let encrypted = self.encrypt_compensation_run(start.run)?;
            self.inner.continuity()?.begin_compensation_run(crate::CompensationStart { run: &encrypted, ..start }).await
        }
        async fn create_compensation_run(&self, run: &orch8_types::continuity_advanced::CompensationRunRecord) -> Result<bool, StorageError> {
            let encrypted = self.encrypt_compensation_run(run)?;
            self.inner.continuity()?.create_compensation_run(&encrypted).await
        }
        async fn get_active_compensation_run(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<Option<orch8_types::continuity_advanced::CompensationRunRecord>, StorageError> {
            self.inner.continuity()?.get_active_compensation_run(tenant_id, continuity_id).await?
                .map(|run| self.decrypt_compensation_run(run)).transpose()
        }
        async fn get_compensation_run(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity_advanced::CompensationRunId) -> Result<Option<orch8_types::continuity_advanced::CompensationRunRecord>, StorageError> {
            self.inner
                .continuity()?.get_compensation_run(tenant_id, id)
                .await?
                .map(|run| self.decrypt_compensation_run(run))
                .transpose()
        }
        async fn cas_compensation_run(&self, tenant_id: &orch8_types::ids::TenantId, expected_version: u64, next: &orch8_types::continuity_advanced::CompensationRunRecord) -> Result<bool, StorageError> {
            let encrypted = self.encrypt_compensation_run(next)?;
            self.inner
                .continuity()?.cas_compensation_run(tenant_id, expected_version, &encrypted)
                .await
        }

        async fn ensure_continuity_execution(
            &self,
            candidate: &orch8_types::continuity::ContinuityExecution,
        ) -> Result<orch8_types::continuity::ContinuityExecution, StorageError> {
            self.inner.continuity()?.ensure_continuity_execution(candidate).await
        }

        async fn list_instance_effect_receipts(
            &self,
            tenant_id: &orch8_types::ids::TenantId,
            instance_id: orch8_types::ids::InstanceId,
            limit: u32,
        ) -> Result<Vec<orch8_types::continuity::EffectReceipt>, StorageError> {
            self.inner.continuity()?.list_instance_effect_receipts(tenant_id, instance_id, limit).await
        }
    }
}
