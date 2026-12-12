//! [`InvariantStore`] domain capability. Root-level reexports preserve the compatibility API.

use crate::{
    ContinuityId, InvariantId, InvariantResult, InvariantResultId, SequenceId, StorageError,
    TenantId, WorkflowInvariant,
};
use async_trait::async_trait;

#[async_trait]
pub trait InvariantStore: Send + Sync + 'static {
    async fn create_workflow_invariant(
        &self,
        invariant: &WorkflowInvariant,
    ) -> Result<(), StorageError>;

    /// List enabled synchronous at-most-once guards of this effect kind.
    /// Apply tenant/sequence/version, commit-guard and rule/kind predicates
    /// before the bounded result limit. Unrelated invariants cannot hide policy.
    async fn list_effect_commit_guards(
        &self,
        tenant_id: &TenantId,
        sequence_id: SequenceId,
        sequence_version: i32,
        kind: orch8_types::continuity::EffectKind,
        limit: u32,
    ) -> Result<Vec<WorkflowInvariant>, StorageError>;

    async fn list_workflow_invariants(
        &self,
        tenant_id: &TenantId,
        sequence_id: SequenceId,
        sequence_version: i32,
        limit: u32,
    ) -> Result<Vec<WorkflowInvariant>, StorageError>;

    /// Read one enabled rule applicable to the specified tenant, sequence and version.
    async fn get_enabled_workflow_invariant(
        &self,
        _tenant_id: &TenantId,
        _sequence_id: SequenceId,
        _sequence_version: i32,
        _id: InvariantId,
    ) -> Result<Option<WorkflowInvariant>, StorageError> {
        Err(StorageError::Unsupported(
            "exact workflow invariant lookup".into(),
        ))
    }

    /// Append a deduplicated result. Returns false when the same evidence was
    /// already evaluated for this tenant.
    async fn append_invariant_result(
        &self,
        tenant_id: &TenantId,
        result: &InvariantResult,
    ) -> Result<bool, StorageError>;

    async fn list_invariant_results(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<InvariantResult>, StorageError>;

    async fn get_invariant_result(
        &self,
        _tenant_id: &TenantId,
        _continuity_id: ContinuityId,
        _id: InvariantResultId,
    ) -> Result<Option<InvariantResult>, StorageError> {
        Err(StorageError::Unsupported(
            "exact invariant result lookup".into(),
        ))
    }

    async fn save_what_if_run(
        &self,
        run: &orch8_types::continuity_advanced::WhatIfRunRecord,
    ) -> Result<(), StorageError>;

    async fn list_what_if_runs(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WhatIfRunRecord>, StorageError>;
}
