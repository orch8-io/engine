//! [`EvaluationStore`] domain capability. Root-level reexports preserve the compatibility API.

use crate::{ContinuityId, EvaluationScore, StorageError, TenantId};
use async_trait::async_trait;

#[async_trait]
pub trait EvaluationStore: Send + Sync + 'static {
    /// Append a direct or deferred score exactly once by tenant/dedupe key.
    async fn append_evaluation_score(&self, score: &EvaluationScore) -> Result<bool, StorageError>;

    async fn list_evaluation_scores(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<EvaluationScore>, StorageError>;
}
