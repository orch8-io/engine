#![allow(clippy::wildcard_imports)]
use super::*;

#[async_trait]
pub trait AttentionStore: Send + Sync + 'static {
    async fn create_attention_task(&self, task: &AttentionTask) -> Result<(), StorageError>;

    async fn get_attention_task(
        &self,
        tenant_id: &TenantId,
        id: AttentionTaskId,
    ) -> Result<Option<AttentionTask>, StorageError>;

    /// List a bounded tenant/state page ordered by (deadline, task UUID).
    async fn list_attention_tasks(
        &self,
        _tenant_id: &TenantId,
        _state: orch8_types::continuity_advanced::AttentionState,
        _after: Option<(DateTime<Utc>, AttentionTaskId)>,
        _limit: u32,
    ) -> Result<Vec<AttentionTask>, StorageError> {
        Err(StorageError::Unsupported("attention task inventory".into()))
    }

    async fn claim_attention_task(
        &self,
        tenant_id: &TenantId,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn reassign_expired_attention_task(
        &self,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn decide_attention_task(
        &self,
        expected: &AttentionTask,
        decided: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Atomically reserve all dimensions against the execution's currently
    /// active reservations. Returns false for stale epochs or hard-limit
    /// exhaustion.
    async fn reserve_budget(
        &self,
        reservation: &BudgetReservation,
        budget: &orch8_types::instance::Budget,
    ) -> Result<bool, StorageError>;

    async fn get_budget_reservation(
        &self,
        tenant_id: &TenantId,
        id: orch8_types::continuity_advanced::BudgetReservationId,
    ) -> Result<Option<BudgetReservation>, StorageError>;

    async fn list_budget_reservations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<BudgetReservation>, StorageError>;

    /// Atomically transitions an active reservation to reconciled or released.
    /// Returns false when another caller already settled it or its epoch changed.
    async fn settle_budget_reservation(
        &self,
        reservation: &BudgetReservation,
    ) -> Result<bool, StorageError>;
}
