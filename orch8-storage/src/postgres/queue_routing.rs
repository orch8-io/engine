use sqlx::Row;

use orch8_types::queue_routing::QueueRoutingRule;

pub(super) fn row_to_rule(row: &sqlx::postgres::PgRow) -> QueueRoutingRule {
    QueueRoutingRule {
        id: row.get("id"),
        tenant_id: row.get("tenant_id"),
        handler_name: row.get("handler_name"),
        match_queue: row.get("match_queue"),
        queue_override: row.get("queue_override"),
        priority: row.get("priority"),
        enabled: row.get("enabled"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}
