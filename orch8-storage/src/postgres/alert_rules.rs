use sqlx::Row;

use orch8_types::alert::AlertRule;
use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

pub(super) const COLUMNS: &str =
    "id, tenant_id, name, enabled, condition, destination, cooldown_secs, created_at, updated_at";

pub(super) fn row_to_rule(row: &sqlx::postgres::PgRow) -> Result<AlertRule, StorageError> {
    let cooldown: i64 = row.try_get("cooldown_secs")?;
    Ok(AlertRule {
        id: row.try_get("id")?,
        tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
        name: row.try_get("name")?,
        enabled: row.try_get("enabled")?,
        condition: serde_json::from_value(row.try_get("condition")?)
            .map_err(StorageError::Serialization)?,
        destination: serde_json::from_value(row.try_get("destination")?)
            .map_err(StorageError::Serialization)?,
        cooldown_secs: u64::try_from(cooldown).unwrap_or(0),
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
