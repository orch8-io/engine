use sqlx::Row;
use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::worker::WorkerCommand;

use super::SqliteStorage;
use super::helpers::parse_ts;

fn row_to_command(row: &sqlx::sqlite::SqliteRow) -> Result<WorkerCommand, StorageError> {
    let payload_str: String = row.get("payload");
    let command_str: String = row.get("command");
    Ok(WorkerCommand {
        id: Uuid::parse_str(row.get::<&str, _>("id"))
            .map_err(|e| StorageError::Query(e.to_string()))?,
        worker_id: row.get("worker_id"),
        tenant_id: row.get("tenant_id"),
        command: command_str
            .parse()
            .map_err(|e: String| StorageError::Query(e))?,
        payload: serde_json::from_str(&payload_str)?,
        created_at: parse_ts(row.get::<&str, _>("created_at"))?,
    })
}

pub(super) async fn list(
    storage: &SqliteStorage,
    worker_id: &str,
    tenant_id: Option<&str>,
) -> Result<Vec<WorkerCommand>, StorageError> {
    let rows = sqlx::query(
        "SELECT id, worker_id, tenant_id, command, payload, created_at FROM worker_commands WHERE worker_id = ?1 AND (?2 IS NULL OR tenant_id = ?2) ORDER BY created_at ASC",
    )
    .bind(worker_id)
    .bind(tenant_id)
    .fetch_all(&storage.pool)
    .await?;
    rows.iter().map(row_to_command).collect()
}
