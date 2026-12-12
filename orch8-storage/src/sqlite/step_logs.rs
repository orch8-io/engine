use orch8_types::error::StorageError;
use orch8_types::ids::BlockId;
use orch8_types::ids::InstanceId;
use orch8_types::step_log::StepLogEntry;

use super::helpers::ts;

pub(super) async fn append_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
    block_id: &BlockId,
    entries: &[StepLogEntry],
) -> Result<(), StorageError> {
    if entries.is_empty() {
        return Ok(());
    }
    for e in entries {
        sqlx::query(
            "INSERT INTO step_logs (id, instance_id, block_id, ts, level, message) VALUES (?1,?2,?3,?4,?5,?6)",
        )
        .bind(uuid::Uuid::now_v7().to_string())
        .bind(instance_id.to_string())
        .bind(block_id.as_str())
        .bind(ts(e.ts))
        .bind(&e.level)
        .bind(&e.message)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}
