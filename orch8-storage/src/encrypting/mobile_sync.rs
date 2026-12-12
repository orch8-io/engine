//! Encryption/delegation policy for this optional domain.
#![allow(clippy::wildcard_imports)]
use super::*;

passthrough_impl! {
    impl crate::MobileSyncStore for EncryptingStorage {
    // Device/status/approval methods are pass-through (no secret-bearing
    // columns). Only command payloads can carry resolved credentials, so those
    // are encrypted at rest and decrypted on the way out to the device (which
    // receives plaintext over TLS).

    async fn register_mobile_device(&self, device: &crate::MobileDevice) -> Result<(), StorageError>;
    async fn get_mobile_device(&self, device_id: &str) -> Result<Option<crate::MobileDevice>, StorageError>;
    async fn update_device_last_sync(&self, device_id: &str) -> Result<(), StorageError>;
    async fn list_mobile_devices(&self, tenant_id: Option<&str>, limit: u32) -> Result<Vec<crate::MobileDevice>, StorageError>;
    async fn mark_stale_devices_inactive(&self, stale_after_secs: i64) -> Result<u64, StorageError>;
    async fn upsert_mobile_instance_status(&self, status: &crate::MobileInstanceStatus) -> Result<(), StorageError>;
    async fn upsert_mobile_instance_status_batch(&self, statuses: &[crate::MobileInstanceStatus]) -> Result<(), StorageError>;
    async fn list_mobile_instance_status(&self, tenant_id: Option<&str>, device_id: Option<&str>, limit: u32) -> Result<Vec<crate::MobileInstanceStatus>, StorageError>;
    async fn insert_mobile_approval(&self, approval: &crate::MobileApprovalRequest) -> Result<bool, StorageError>;
    async fn get_mobile_approval(&self, id: &str) -> Result<Option<crate::MobileApprovalRequest>, StorageError>;
    async fn resolve_mobile_approval(&self, id: &str, resolution: &str) -> Result<Option<crate::MobileApprovalRequest>, StorageError>;
    async fn list_mobile_approvals(&self, tenant_id: Option<&str>, state: Option<&str>, limit: u32) -> Result<Vec<crate::MobileApprovalRequest>, StorageError>;
    async fn list_mobile_approvals_page(&self, tenant_id: Option<&str>, state: Option<&str>, limit: u32, offset: u64) -> Result<Vec<crate::MobileApprovalRequest>, StorageError>;
    async fn insert_mobile_approvals_batch(&self, approvals: &[crate::MobileApprovalRequest]) -> Result<u64, StorageError>;
    async fn expire_mobile_approvals(&self) -> Result<u64, StorageError>;

    async fn create_mobile_command_if_absent(
        &self,
        command: &crate::MobileCommand,
    ) -> Result<bool, StorageError> {
        let mut encrypted = command.clone();
        encrypted.payload = self.encrypt_string_field(&command.payload)?;
        self.inner.mobile_sync()?.create_mobile_command_if_absent(&encrypted).await
    }

    async fn create_mobile_command(
        &self,
        command: &crate::MobileCommand,
    ) -> Result<(), StorageError> {
        // Encrypt the payload at rest — it can contain resolved credentials
        // (a step delegation's params). The plaintext only ever lives in the
        // HTTPS sync response after fetch_pending_commands decrypts it.
        let mut encrypted = command.clone();
        encrypted.payload = self.encrypt_string_field(&command.payload)?;
        self.inner.mobile_sync()?.create_mobile_command(&encrypted).await
    }

    async fn create_mobile_command_with_wake(
        &self,
        command: &crate::MobileCommand,
        tenant_id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<uuid::Uuid, StorageError> {
        let mut encrypted = command.clone();
        encrypted.payload = self.encrypt_string_field(&command.payload)?;
        self.inner
            .mobile_sync()?.create_mobile_command_with_wake(&encrypted, tenant_id, created_at)
            .await
    }

    async fn fetch_pending_commands(
        &self,
        device_id: &str,
        limit: u32,
    ) -> Result<Vec<crate::MobileCommand>, StorageError> {
        let mut commands = self.inner.mobile_sync()?.fetch_pending_commands(device_id, limit).await?;
        for cmd in &mut commands {
            // One undecryptable row (rotated-away key, truncated ciphertext)
            // must not fail the listing and wedge every sync of the device
            // until the row ages out: substitute a marker the caller skips.
            match self.decrypt_string_field(&cmd.payload) {
                Ok(plain) => cmd.payload = plain,
                Err(error) => {
                    tracing::error!(
                        command_id = %cmd.id,
                        device_id = %cmd.device_id,
                        %error,
                        "mobile command payload failed to decrypt; skipping it"
                    );
                    crate::UNREADABLE_COMMAND_PAYLOAD.clone_into(&mut cmd.payload);
                }
            }
        }
        Ok(commands)
    }

    async fn ack_mobile_commands(&self, device_id: &str, command_ids: &[String]) -> Result<u64, StorageError>;
    async fn cleanup_acked_commands(&self, older_than_secs: i64) -> Result<u64, StorageError>;
    async fn cleanup_expired_commands(&self, ttl_secs: i64) -> Result<u64, StorageError>;
    }
}
