use sqlx::Row;

use orch8_types::error::StorageError;
use orch8_types::queue_dispatch::DispatchMode;
use orch8_types::queue_dispatch::QueueDispatchConfig;

pub(super) fn row_to_config(
    row: &sqlx::postgres::PgRow,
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
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    })
}

pub(super) fn mode_str(mode: DispatchMode) -> &'static str {
    match mode {
        DispatchMode::Poll => "poll",
        DispatchMode::Push => "push",
    }
}
