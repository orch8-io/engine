use sqlx::Row;

use orch8_types::error::StorageError;
use orch8_types::queue_dispatch::DispatchMode;
use orch8_types::queue_dispatch::QueueDispatchConfig;

use super::SqliteStorage;
use super::helpers::parse_ts;

/// `include_secret` is false for list (we never leak secrets in bulk reads).
pub(super) fn row_to_config(
    row: &sqlx::sqlite::SqliteRow,
    include_secret: bool,
) -> Result<QueueDispatchConfig, StorageError> {
    let mode: String = row.get("mode");
    Ok(QueueDispatchConfig {
        tenant_id: row.get("tenant_id"),
        queue_name: row.get("queue_name"),
        mode: match mode.as_str() {
            "push" => DispatchMode::Push,
            "poll" => DispatchMode::Poll,
            _ => {
                return Err(StorageError::Query(format!(
                    "unknown queue dispatch mode: {mode}"
                )));
            }
        },
        push_url: row.get("push_url"),
        secret: if include_secret {
            row.get("secret")
        } else {
            None
        },
        created_at: parse_ts(row.get::<&str, _>("created_at"))?,
        updated_at: parse_ts(row.get::<&str, _>("updated_at"))?,
    })
}

pub(super) fn mode_str(mode: DispatchMode) -> &'static str {
    match mode {
        DispatchMode::Poll => "poll",
        DispatchMode::Push => "push",
    }
}

// SQLite RETURNING exposes pre-trigger values. Guarded writes return metadata,
// and reviews read the new revision in a separate scoped query.
pub(super) async fn install_revision_triggers(storage: &SqliteStorage) -> Result<(), StorageError> {
    let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
    sqlx::raw_sql(
        "CREATE TRIGGER IF NOT EXISTS queue_dispatch_revision_insert
         AFTER INSERT ON queue_dispatch
         BEGIN
             UPDATE queue_dispatch SET revision = lower(hex(randomblob(16)))
             WHERE tenant_id = NEW.tenant_id AND queue_name = NEW.queue_name;
         END;
         CREATE TRIGGER IF NOT EXISTS queue_dispatch_revision_update
         AFTER UPDATE OF tenant_id, queue_name, mode, push_url, secret, created_at, updated_at ON queue_dispatch
         BEGIN
             UPDATE queue_dispatch SET revision = lower(hex(randomblob(16)))
             WHERE tenant_id = NEW.tenant_id AND queue_name = NEW.queue_name;
         END;
         UPDATE queue_dispatch SET revision = lower(hex(randomblob(16))) WHERE revision = '';",
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WorkerStore as _;

    #[tokio::test]
    async fn unknown_persisted_mode_is_not_treated_as_poll() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = chrono::Utc::now();
        storage
            .upsert_queue_dispatch(&QueueDispatchConfig {
                tenant_id: "tenant".into(),
                queue_name: "jobs".into(),
                mode: DispatchMode::Push,
                push_url: Some("https://example.invalid/push".into()),
                secret: None,
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
        sqlx::query("UPDATE queue_dispatch SET mode = 'future-mode' WHERE tenant_id = 'tenant'")
            .execute(storage.pool())
            .await
            .unwrap();

        for result in [
            storage
                .get_queue_dispatch("tenant", "jobs")
                .await
                .map(|_| ()),
            storage
                .list_queue_dispatch(Some("tenant"))
                .await
                .map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(StorageError::Query(message)) if message.contains("future-mode")
            ));
        }
    }
}
