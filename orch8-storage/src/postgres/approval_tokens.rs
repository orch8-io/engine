use sqlx::Row;

use orch8_types::approval_link::ApprovalActionToken;
use orch8_types::approval_link::ApprovalChannel;
use orch8_types::error::StorageError;
use orch8_types::ids::BlockId;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;

pub(super) const COLUMNS: &str = "token_hash, tenant_id, instance_id, block_id, choice, channel, recipient, verify_secret_ref, created_at, expires_at, used_at";

pub(super) fn row_to_token(
    row: &sqlx::postgres::PgRow,
) -> Result<ApprovalActionToken, StorageError> {
    let channel: String = row.try_get("channel")?;
    Ok(ApprovalActionToken {
        token_hash: row.try_get("token_hash")?,
        tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
        instance_id: InstanceId::from_uuid(row.try_get("instance_id")?),
        block_id: BlockId::new(row.try_get::<String, _>("block_id")?),
        choice: row.try_get("choice")?,
        channel: ApprovalChannel::parse(&channel)
            .ok_or_else(|| StorageError::Query(format!("unknown approval channel '{channel}'")))?,
        recipient: row.try_get("recipient")?,
        verify_secret_ref: row.try_get("verify_secret_ref")?,
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
        used_at: row.try_get("used_at")?,
    })
}
