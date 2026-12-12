use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::ids::BlockId;
use orch8_types::ids::InstanceId;

use orch8_types::output::BlockOutput;

use super::rows::BlockOutputRow;

fn pg_output_size(size: u32) -> Result<i32, StorageError> {
    i32::try_from(size).map_err(|_| {
        StorageError::Constraint("output_size exceeds PostgreSQL integer range".into())
    })
}

fn pg_attempt(attempt: u16) -> Result<i16, StorageError> {
    i16::try_from(attempt)
        .map_err(|_| StorageError::Constraint("attempt exceeds PostgreSQL smallint range".into()))
}

pub(super) async fn save_on(
    conn: &mut sqlx::PgConnection,
    output: &BlockOutput,
) -> Result<(), StorageError> {
    let encoded_output = super::json_encoding::encode(&output.output)?;
    let changed = sqlx::query(
        r"
        INSERT INTO block_outputs (id, instance_id, block_id, output, output_ref, output_size, attempt, created_at, output_encoding)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ",
    )
    .bind(output.id)
    .bind(output.instance_id.into_uuid())
    .bind(output.block_id.as_str())
    .bind(&encoded_output.value)
    .bind(&output.output_ref)
    .bind(pg_output_size(output.output_size)?)
    .bind(pg_attempt(output.attempt)?)
    .bind(output.created_at)
    .bind(encoded_output.encoding)
    .execute(&mut *conn)
    .await?.rows_affected();
    if changed != 1 {
        return Err(StorageError::Conflict(
            "block output write suppressed".into(),
        ));
    }
    Ok(())
}

pub(super) async fn get_all_on(
    conn: &mut sqlx::PgConnection,
    instance_id: InstanceId,
) -> Result<Vec<BlockOutput>, StorageError> {
    // `id` tiebreaker: rows written in the same millisecond share a
    // `created_at`, and without a second key their relative order (hence
    // which attempt "wins" in last-wins consumers like
    // `build_outputs_shape`) is planner-dependent. Ids are UUIDv7
    // (time-ordered), matching the `get_page` convention.
    let rows = sqlx::query_as::<_, BlockOutputRow>(
        r"SELECT id, instance_id, block_id, output, output_ref, output_size, attempt, created_at, output_encoding
           FROM block_outputs WHERE instance_id = $1 ORDER BY created_at, id",
    )
    .bind(instance_id.into_uuid())
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter().map(BlockOutputRow::into_output).collect()
}

/// Callers retain an explicit transaction through the child-row mutation.
pub(super) async fn lock_parent_on(
    conn: &mut sqlx::PgConnection,
    instance_id: InstanceId,
) -> Result<(), StorageError> {
    sqlx::query("SELECT id FROM task_instances WHERE id=$1 FOR UPDATE")
        .bind(instance_id.into_uuid())
        .fetch_optional(&mut *conn)
        .await?;
    Ok(())
}

pub(super) async fn delete_for_blocks_on(
    conn: &mut sqlx::PgConnection,
    instance_id: InstanceId,
    block_ids: &[BlockId],
) -> Result<u64, StorageError> {
    lock_parent_on(conn, instance_id).await?;
    if block_ids.is_empty() {
        return Ok(0);
    }
    let ids: Vec<&str> = block_ids.iter().map(orch8_types::BlockId::as_str).collect();
    let result =
        sqlx::query(r"DELETE FROM block_outputs WHERE instance_id = $1 AND block_id = ANY($2)")
            .bind(instance_id.into_uuid())
            .bind(&ids)
            .execute(&mut *conn)
            .await?;
    Ok(result.rows_affected())
}

pub(super) async fn delete_sentinels_for_instance_on(
    conn: &mut sqlx::PgConnection,
    instance_id: InstanceId,
) -> Result<u64, StorageError> {
    lock_parent_on(conn, instance_id).await?;
    let result = sqlx::query(
        r"DELETE FROM block_outputs WHERE instance_id = $1 AND output_ref IN ('__in_progress__', '__error__')",
    )
    .bind(instance_id.into_uuid())
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected())
}

/// Compact one instance without selecting or decoding any output payload.
pub(super) async fn compact_on(
    conn: &mut sqlx::PgConnection,
    instance_id: InstanceId,
    block_ids: &[&BlockId],
    retain: u32,
) -> Result<u64, StorageError> {
    lock_parent_on(conn, instance_id).await?;
    let blocks: Vec<&str> = block_ids.iter().map(|block| block.as_str()).collect();
    let deleted = sqlx::query(
        "DELETE FROM block_outputs WHERE instance_id=$1 AND id IN (
            SELECT id FROM (
                SELECT id, ROW_NUMBER() OVER (
                    PARTITION BY block_id ORDER BY created_at DESC, id DESC
                ) AS retention_rank
                FROM block_outputs WHERE instance_id=$1 AND block_id = ANY($2)
            ) ranked
            WHERE retention_rank > $3
        )",
    )
    .bind(instance_id.into_uuid())
    .bind(&blocks)
    .bind(i64::from(retain))
    .execute(conn)
    .await?;
    Ok(deleted.rows_affected())
}

pub(super) async fn delete_owned_by_id_on(
    conn: &mut sqlx::PgConnection,
    instance_id: InstanceId,
    id: Uuid,
) -> Result<(), StorageError> {
    lock_parent_on(conn, instance_id).await?;
    sqlx::query("DELETE FROM block_outputs WHERE id=$1 AND instance_id=$2")
        .bind(id)
        .bind(instance_id.into_uuid())
        .execute(conn)
        .await?;
    Ok(())
}

#[cfg(test)]
mod integer_tests {
    use super::*;

    #[test]
    fn output_size_and_attempt_reject_signed_overflow() {
        assert_eq!(pg_output_size(i32::MAX as u32).unwrap(), i32::MAX);
        assert_eq!(pg_attempt(i16::MAX as u16).unwrap(), i16::MAX);
        assert!(matches!(
            pg_output_size(i32::MAX as u32 + 1),
            Err(StorageError::Constraint(_))
        ));
        assert!(matches!(
            pg_attempt(i16::MAX as u16 + 1),
            Err(StorageError::Constraint(_))
        ));
    }
}
