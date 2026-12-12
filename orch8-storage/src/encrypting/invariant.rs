//! Encryption/delegation policy for this optional domain.
#![allow(clippy::wildcard_imports)]
use super::*;

#[async_trait]
impl crate::InvariantStore for EncryptingStorage {
    async fn create_workflow_invariant(
        &self,
        invariant: &orch8_types::continuity_advanced::WorkflowInvariant,
    ) -> Result<(), StorageError> {
        self.inner
            .invariants()?
            .create_workflow_invariant(invariant)
            .await
    }

    async fn list_effect_commit_guards(
        &self,
        tenant_id: &TenantId,
        sequence_id: orch8_types::ids::SequenceId,
        sequence_version: i32,
        kind: orch8_types::continuity::EffectKind,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        self.inner
            .invariants()?
            .list_effect_commit_guards(tenant_id, sequence_id, sequence_version, kind, limit)
            .await
    }

    async fn list_workflow_invariants(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        sequence_id: orch8_types::ids::SequenceId,
        sequence_version: i32,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        self.inner
            .invariants()?
            .list_workflow_invariants(tenant_id, sequence_id, sequence_version, limit)
            .await
    }

    async fn get_enabled_workflow_invariant(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        sequence_id: orch8_types::ids::SequenceId,
        sequence_version: i32,
        id: orch8_types::continuity_advanced::InvariantId,
    ) -> Result<Option<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        self.inner
            .invariants()?
            .get_enabled_workflow_invariant(tenant_id, sequence_id, sequence_version, id)
            .await
    }

    async fn append_invariant_result(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        result: &orch8_types::continuity_advanced::InvariantResult,
    ) -> Result<bool, StorageError> {
        self.inner
            .invariants()?
            .append_invariant_result(tenant_id, result)
            .await
    }

    async fn list_invariant_results(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        continuity_id: orch8_types::continuity::ContinuityId,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::InvariantResult>, StorageError> {
        self.inner
            .invariants()?
            .list_invariant_results(tenant_id, continuity_id, limit)
            .await
    }

    async fn get_invariant_result(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        continuity_id: orch8_types::continuity::ContinuityId,
        id: orch8_types::continuity_advanced::InvariantResultId,
    ) -> Result<Option<orch8_types::continuity_advanced::InvariantResult>, StorageError> {
        self.inner
            .invariants()?
            .get_invariant_result(tenant_id, continuity_id, id)
            .await
    }

    async fn save_what_if_run(
        &self,
        run: &orch8_types::continuity_advanced::WhatIfRunRecord,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_what_if_run(run)?;
        self.inner.invariants()?.save_what_if_run(&encrypted).await
    }

    async fn list_what_if_runs(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        continuity_id: orch8_types::continuity::ContinuityId,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WhatIfRunRecord>, StorageError> {
        self.inner
            .invariants()?
            .list_what_if_runs(tenant_id, continuity_id, limit)
            .await?
            .into_iter()
            .map(|run| self.decrypt_what_if_run(run))
            .collect()
    }
}
