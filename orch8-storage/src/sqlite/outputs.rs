use orch8_types::error::StorageError;
use orch8_types::ids::*;

use orch8_types::output::BlockOutput;

use super::helpers::row_to_output;
use super::helpers::ts;

pub(super) async fn save_on(
    conn: &mut sqlx::SqliteConnection,
    output: &BlockOutput,
) -> Result<(), StorageError> {
    let changed = sqlx::query(
        "INSERT INTO block_outputs (id,instance_id,block_id,output,output_ref,output_size,attempt,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)"
    )
    .bind(output.id.to_string())
    .bind(output.instance_id.into_uuid().to_string())
    .bind(output.block_id.as_str())
    .bind(serde_json::to_string(&output.output)?)
    .bind(&output.output_ref)
    .bind(output.output_size as i64)
    .bind(output.attempt as i64)
    .bind(ts(output.created_at))
    .execute(&mut *conn).await?.rows_affected();
    if changed != 1 {
        return Err(StorageError::Conflict(
            "block output write suppressed".into(),
        ));
    }
    Ok(())
}

pub(super) const GET_BATCH_CHUNK_SIZE: usize = 400;

pub(super) async fn get_all_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
) -> Result<Vec<BlockOutput>, StorageError> {
    // `id` tiebreaker: rows written in the same millisecond share a
    // `created_at`, and without a second key their relative order (hence
    // which attempt "wins" in last-wins consumers like
    // `build_outputs_shape`) is planner-dependent. Ids are UUIDv7, so
    // lexicographic TEXT order matches insertion order — same convention
    // as `get_page` / `copy_for_blocks`.
    let rows =
        sqlx::query("SELECT * FROM block_outputs WHERE instance_id=?1 ORDER BY created_at, id")
            .bind(instance_id.into_uuid().to_string())
            .fetch_all(&mut *conn)
            .await?;
    rows.iter().map(row_to_output).collect()
}

/// Callers retain an explicit transaction through the child-row mutation.
pub(super) async fn lock_parent_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
) -> Result<(), StorageError> {
    sqlx::query("SELECT id FROM task_instances WHERE id=?1")
        .bind(instance_id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    Ok(())
}

pub(super) async fn delete_for_blocks_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
    block_ids: &[BlockId],
) -> Result<u64, StorageError> {
    lock_parent_on(conn, instance_id).await?;
    if block_ids.is_empty() {
        return Ok(0);
    }
    let mut qb = sqlx::QueryBuilder::new("DELETE FROM block_outputs WHERE instance_id=");
    qb.push_bind(instance_id.into_uuid().to_string());
    qb.push(" AND block_id IN (");
    let mut sep = qb.separated(", ");
    for bid in block_ids {
        sep.push_bind(bid.as_str());
    }
    sep.push_unseparated(")");
    let result = qb.build().execute(&mut *conn).await?;
    Ok(result.rows_affected())
}

pub(super) async fn delete_sentinels_for_instance_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
) -> Result<u64, StorageError> {
    lock_parent_on(conn, instance_id).await?;
    // Both `__in_progress__` (crash-mid-step) and `__error__` (permanent
    // failure) mark a step that never really finished — DLQ retry must
    // clear both so the step re-executes. Real outputs (output_ref = NULL
    // or an externalization pointer) are untouched.
    let result = sqlx::query(
        "DELETE FROM block_outputs WHERE instance_id=?1 AND output_ref IN ('__in_progress__', '__error__')",
    )
    .bind(instance_id.into_uuid().to_string())
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected())
}

/// Compact one instance without selecting or decoding any output payload.
pub(super) async fn compact_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
    block_ids: &[&BlockId],
    retain: u32,
) -> Result<u64, StorageError> {
    lock_parent_on(conn, instance_id).await?;
    let blocks: Vec<&str> = block_ids.iter().map(|block| block.as_str()).collect();
    let deleted = sqlx::query(
        "DELETE FROM block_outputs WHERE instance_id=?1 AND id IN (
            SELECT id FROM (
                SELECT id, ROW_NUMBER() OVER (
                    PARTITION BY block_id ORDER BY created_at DESC, id DESC
                ) AS retention_rank
                FROM block_outputs WHERE instance_id=?1 AND block_id IN (SELECT value FROM json_each(?2))
            ) ranked
            WHERE retention_rank > ?3
        )",
    )
    .bind(instance_id.to_string())
    .bind(serde_json::to_string(&blocks).map_err(StorageError::Serialization)?)
    .bind(i64::from(retain))
    .execute(conn)
    .await?;
    Ok(deleted.rows_affected())
}

pub(super) async fn delete_owned_by_id_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
    id: uuid::Uuid,
) -> Result<(), StorageError> {
    lock_parent_on(conn, instance_id).await?;
    sqlx::query("DELETE FROM block_outputs WHERE id=?1 AND instance_id=?2")
        .bind(id.to_string())
        .bind(instance_id.to_string())
        .execute(conn)
        .await?;
    Ok(())
}
