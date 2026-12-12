use orch8_types::audit::AuditLogEntry;
use orch8_types::error::StorageError;

use super::helpers::ts;

pub(super) async fn append_on(
    conn: &mut sqlx::SqliteConnection,
    entry: &AuditLogEntry,
) -> Result<(), StorageError> {
    sqlx::query("INSERT INTO audit_log (id,instance_id,tenant_id,event_type,from_state,to_state,block_id,details,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)")
        .bind(entry.id.to_string())
        .bind(entry.instance_id.into_uuid().to_string())
        .bind(entry.tenant_id.as_str())
        .bind(&entry.event_type)
        .bind(&entry.from_state)
        .bind(&entry.to_state)
        .bind(&entry.block_id)
        .bind(serde_json::to_string(&entry.details)?)
        .bind(ts(entry.created_at))
        .execute(conn).await?;
    Ok(())
}
