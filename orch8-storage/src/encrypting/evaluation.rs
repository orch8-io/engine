//! Encryption/delegation policy for this optional domain.
#![allow(clippy::wildcard_imports)]
use super::*;

passthrough_impl! {
    impl crate::EvaluationStore for EncryptingStorage {
        async fn append_evaluation_score(&self, score: &orch8_types::continuity_advanced::EvaluationScore) -> Result<bool, StorageError>;
        async fn list_evaluation_scores(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::EvaluationScore>, StorageError>;
    }
}
