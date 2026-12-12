use sqlx::Row;
use uuid::Uuid;

use orch8_types::alert::AlertRule;
use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

use super::helpers::parse_ts;

pub(super) fn row_to_rule(row: &sqlx::sqlite::SqliteRow) -> Result<AlertRule, StorageError> {
    let id: String = row.try_get("id")?;
    let cooldown: i64 = row.try_get("cooldown_secs")?;
    Ok(AlertRule {
        id: Uuid::parse_str(&id).map_err(|e| StorageError::Query(e.to_string()))?,
        tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
        name: row.try_get("name")?,
        enabled: row.try_get("enabled")?,
        condition: serde_json::from_str(&row.try_get::<String, _>("condition")?)
            .map_err(StorageError::Serialization)?,
        destination: serde_json::from_str(&row.try_get::<String, _>("destination")?)
            .map_err(StorageError::Serialization)?,
        cooldown_secs: u64::try_from(cooldown).unwrap_or(0),
        created_at: parse_ts(&row.try_get::<String, _>("created_at")?)?,
        updated_at: parse_ts(&row.try_get::<String, _>("updated_at")?)?,
    })
}
