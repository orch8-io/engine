use sqlx::Row;
use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;
use orch8_types::progress_share::ProgressShare;

use super::helpers::parse_ts;
use super::helpers::parse_ts_opt;

fn parse_uuid(s: &str) -> Result<Uuid, StorageError> {
    Uuid::parse_str(s).map_err(|e| StorageError::Query(format!("invalid UUID '{s}': {e}")))
}

pub(super) fn row_to_share(row: &sqlx::sqlite::SqliteRow) -> Result<ProgressShare, StorageError> {
    Ok(ProgressShare {
        id: parse_uuid(&row.try_get::<String, _>("id")?)?,
        token_hash: row.try_get("token_hash")?,
        tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
        instance_id: InstanceId::from_uuid(parse_uuid(&row.try_get::<String, _>("instance_id")?)?),
        allowed_fields: serde_json::from_str(&row.try_get::<String, _>("allowed_fields")?)
            .map_err(StorageError::Serialization)?,
        created_at: parse_ts(&row.try_get::<String, _>("created_at")?)?,
        expires_at: parse_ts(&row.try_get::<String, _>("expires_at")?)?,
        revoked_at: parse_ts_opt(row.try_get("revoked_at")?)?,
    })
}
