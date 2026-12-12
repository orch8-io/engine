//! Approval action tokens. Timestamps are written in a fixed-width,
//! lexicographically sortable RFC 3339 form (`sortable_ts`), but expiry is
//! always decided in Rust on the fetched row.

use chrono::DateTime;
use chrono::Utc;
use sqlx::Row;

use orch8_types::approval_link::ApprovalActionToken;
use orch8_types::approval_link::ApprovalChannel;
use orch8_types::error::StorageError;
use orch8_types::ids::BlockId;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;

use super::helpers::parse_ts;
use super::helpers::parse_ts_opt;

/// Fixed-width UTC timestamp so string comparison matches time order.
pub(super) fn sortable_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

pub(super) fn row_to_token(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<ApprovalActionToken, StorageError> {
    let channel: String = row.try_get("channel")?;
    let instance: String = row.try_get("instance_id")?;
    Ok(ApprovalActionToken {
        token_hash: row.try_get("token_hash")?,
        tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
        instance_id: InstanceId::from_uuid(
            uuid::Uuid::parse_str(&instance).map_err(|e| StorageError::Query(e.to_string()))?,
        ),
        block_id: BlockId::new(row.try_get::<String, _>("block_id")?),
        choice: row.try_get("choice")?,
        channel: ApprovalChannel::parse(&channel)
            .ok_or_else(|| StorageError::Query(format!("unknown approval channel '{channel}'")))?,
        recipient: row.try_get("recipient")?,
        verify_secret_ref: row.try_get("verify_secret_ref")?,
        created_at: parse_ts(&row.try_get::<String, _>("created_at")?)?,
        expires_at: parse_ts(&row.try_get::<String, _>("expires_at")?)?,
        used_at: parse_ts_opt(row.try_get("used_at")?)?,
    })
}
