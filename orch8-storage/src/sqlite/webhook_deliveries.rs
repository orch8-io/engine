//! Webhook delivery attempt history (delivery inspector) — SQLite.

use sqlx::Row;
use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::webhook_delivery::DeliveryErrorClass;
use orch8_types::webhook_delivery::WebhookDeliveryAttempt;

use super::helpers::parse_ts;

pub(super) fn class_to_str(class: Option<DeliveryErrorClass>) -> Option<&'static str> {
    class.map(DeliveryErrorClass::as_str)
}

pub(super) fn class_from_str(s: Option<&str>) -> Option<DeliveryErrorClass> {
    s.and_then(|s| serde_json::from_value(serde_json::Value::String(s.to_string())).ok())
}

pub(super) fn parse_uuid(s: &str) -> Result<Uuid, StorageError> {
    Uuid::parse_str(s).map_err(|e| StorageError::Query(e.to_string()))
}

pub(super) fn row_to_attempt(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<WebhookDeliveryAttempt, StorageError> {
    let instance_id: Option<String> = row.get("instance_id");
    Ok(WebhookDeliveryAttempt {
        id: parse_uuid(row.get::<&str, _>("id"))?,
        delivery_id: parse_uuid(row.get::<&str, _>("delivery_id"))?,
        url: row.get("url"),
        event_type: row.get("event_type"),
        instance_id: instance_id.as_deref().and_then(|s| Uuid::parse_str(s).ok()),
        attempt_number: row.get("attempt_number"),
        attempted_at: parse_ts(row.get::<&str, _>("attempted_at"))?,
        duration_ms: row.get("duration_ms"),
        success: row.get::<i64, _>("success") != 0,
        status_code: row.get("status_code"),
        error_class: class_from_str(row.get::<Option<&str>, _>("error_class")),
        error_excerpt: row.get("error_excerpt"),
        signed: row.get::<i64, _>("signed") != 0,
    })
}
