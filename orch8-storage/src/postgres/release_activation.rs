use super::PostgresStorage;
use crate::StorageError;
use crate::release_activation::WRITER_PROTOCOL;

pub(super) async fn require(store: &PostgresStorage) -> Result<(), StorageError> {
    let active: Option<(bool, i32)> = sqlx::query_as(
        "SELECT active,min_writer_protocol FROM engine_release_activation WHERE singleton=TRUE",
    )
    .fetch_optional(&store.pool)
    .await?;
    if active != Some((true, WRITER_PROTOCOL as i32)) {
        return Err(crate::release_activation::inactive());
    }
    Ok(())
}
