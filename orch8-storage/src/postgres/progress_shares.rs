use sqlx::Row;

use orch8_types::error::StorageError;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;
use orch8_types::progress_share::ProgressShare;

pub(super) const COLUMNS: &str =
    "id, token_hash, tenant_id, instance_id, allowed_fields, created_at, expires_at, revoked_at";

pub(super) fn row_to_share(row: &sqlx::postgres::PgRow) -> Result<ProgressShare, StorageError> {
    let fields: serde_json::Value = row.try_get("allowed_fields")?;
    Ok(ProgressShare {
        id: row.try_get("id")?,
        token_hash: row.try_get("token_hash")?,
        tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
        instance_id: InstanceId::from_uuid(row.try_get("instance_id")?),
        allowed_fields: serde_json::from_value(fields).map_err(StorageError::Serialization)?,
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
        revoked_at: row.try_get("revoked_at")?,
    })
}
