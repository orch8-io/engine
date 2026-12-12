use sqlx::Row;
use uuid::Uuid;

use orch8_types::error::StorageError;

use orch8_types::queue_routing::QueueRoutingRule;

use super::helpers::parse_ts;

pub(super) fn row_to_rule(row: &sqlx::sqlite::SqliteRow) -> Result<QueueRoutingRule, StorageError> {
    Ok(QueueRoutingRule {
        id: Uuid::parse_str(row.get::<&str, _>("id"))
            .map_err(|e| StorageError::Query(e.to_string()))?,
        tenant_id: row.get("tenant_id"),
        handler_name: row.get("handler_name"),
        match_queue: row.get("match_queue"),
        queue_override: row.get("queue_override"),
        priority: row.get("priority"),
        enabled: row.get::<i64, _>("enabled") != 0,
        created_at: parse_ts(row.get::<&str, _>("created_at"))?,
        updated_at: parse_ts(row.get::<&str, _>("updated_at"))?,
    })
}
