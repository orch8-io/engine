use orch8_types::error::StorageError;

pub(super) async fn append_on(
    conn: &mut sqlx::PgConnection,
    entry: &orch8_types::audit::AuditLogEntry,
) -> Result<(), StorageError> {
    sqlx::query(
        r"INSERT INTO audit_log (id, instance_id, tenant_id, event_type, from_state, to_state, block_id, details, created_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
    )
    .bind(entry.id)
    .bind(entry.instance_id.into_uuid())
    .bind(entry.tenant_id.as_str())
    .bind(&entry.event_type)
    .bind(&entry.from_state)
    .bind(&entry.to_state)
    .bind(&entry.block_id)
    .bind(&entry.details)
    .bind(entry.created_at)
    .execute(conn)
    .await?;
    Ok(())
}
