//! [`MobileSyncStore`] domain capability. Root-level reexports preserve the compatibility API.

use crate::{
    MobileApprovalRequest, MobileCommand, MobileDevice, MobileInstanceStatus, StorageError,
};
use async_trait::async_trait;

#[async_trait]
pub trait MobileSyncStore: Send + Sync + 'static {
    // --- Devices ---

    async fn register_mobile_device(&self, device: &MobileDevice) -> Result<(), StorageError>;

    async fn get_mobile_device(
        &self,
        device_id: &str,
    ) -> Result<Option<MobileDevice>, StorageError>;

    async fn update_device_last_sync(&self, device_id: &str) -> Result<(), StorageError>;

    async fn list_mobile_devices(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<MobileDevice>, StorageError>;

    async fn mark_stale_devices_inactive(
        &self,
        stale_threshold_secs: i64,
    ) -> Result<u64, StorageError>;

    // --- Instance Status ---

    async fn upsert_mobile_instance_status(
        &self,
        status: &MobileInstanceStatus,
    ) -> Result<(), StorageError>;

    /// Upsert many statuses in ONE statement/transaction. Rows for the same
    /// `(device_id, instance_id)` collapse to the newest; a stored row is only
    /// overwritten by an update that is not older than it (a delayed retry can
    /// neither roll state back nor revive a terminal instance), and client
    /// timestamps in the future are clamped to the server clock.
    ///
    /// # Errors
    /// `StorageError::Constraint` when an `updated_at` is not RFC 3339 (the
    /// whole batch is rejected, nothing is written).
    async fn upsert_mobile_instance_status_batch(
        &self,
        statuses: &[MobileInstanceStatus],
    ) -> Result<(), StorageError> {
        for s in statuses {
            self.upsert_mobile_instance_status(s).await?;
        }
        Ok(())
    }

    async fn list_mobile_instance_status(
        &self,
        tenant_id: Option<&str>,
        device_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<MobileInstanceStatus>, StorageError>;

    // --- Approval Requests ---

    async fn insert_mobile_approval(
        &self,
        approval: &MobileApprovalRequest,
    ) -> Result<bool, StorageError>;

    async fn get_mobile_approval(
        &self,
        id: &str,
    ) -> Result<Option<MobileApprovalRequest>, StorageError>;

    async fn resolve_mobile_approval(
        &self,
        id: &str,
        resolution: &str,
    ) -> Result<Option<MobileApprovalRequest>, StorageError>;

    async fn list_mobile_approvals(
        &self,
        tenant_id: Option<&str>,
        state: Option<&str>,
        limit: u32,
    ) -> Result<Vec<MobileApprovalRequest>, StorageError> {
        self.list_mobile_approvals_page(tenant_id, state, limit, 0)
            .await
    }

    async fn list_mobile_approvals_page(
        &self,
        tenant_id: Option<&str>,
        state: Option<&str>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<MobileApprovalRequest>, StorageError>;

    /// Insert many approval requests in one statement/transaction
    /// (`ON CONFLICT DO NOTHING` on `(device_id, instance_id, block_id)`).
    /// Returns the number of rows actually inserted.
    async fn insert_mobile_approvals_batch(
        &self,
        approvals: &[MobileApprovalRequest],
    ) -> Result<u64, StorageError> {
        let mut inserted = 0;
        for approval in approvals {
            if self.insert_mobile_approval(approval).await? {
                inserted += 1;
            }
        }
        Ok(inserted)
    }

    async fn expire_mobile_approvals(&self) -> Result<u64, StorageError>;

    // --- Commands ---

    async fn create_mobile_command(&self, command: &MobileCommand) -> Result<(), StorageError>;

    /// Insert a command whose id is deterministic (e.g. derived from a
    /// device-supplied request id). Returns `false`, writing nothing, when a
    /// command with that id already exists, so a retried request is idempotent.
    async fn create_mobile_command_if_absent(
        &self,
        command: &MobileCommand,
    ) -> Result<bool, StorageError>;

    /// Atomically persist a mobile command and its provider wake outbox row.
    async fn create_mobile_command_with_wake(
        &self,
        command: &MobileCommand,
        tenant_id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<uuid::Uuid, StorageError>;

    async fn fetch_pending_commands(
        &self,
        device_id: &str,
        limit: u32,
    ) -> Result<Vec<MobileCommand>, StorageError>;

    async fn ack_mobile_commands(
        &self,
        device_id: &str,
        command_ids: &[String],
    ) -> Result<u64, StorageError>;

    async fn cleanup_acked_commands(&self, older_than_secs: i64) -> Result<u64, StorageError>;

    async fn cleanup_expired_commands(&self, ttl_secs: i64) -> Result<u64, StorageError>;
}
