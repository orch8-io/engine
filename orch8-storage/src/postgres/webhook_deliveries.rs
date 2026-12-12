//! Webhook delivery attempt history (delivery inspector).

use sqlx::Row;

use orch8_types::webhook_delivery::DeliveryErrorClass;
use orch8_types::webhook_delivery::WebhookDeliveryAttempt;

pub(super) fn class_to_str(class: Option<DeliveryErrorClass>) -> Option<&'static str> {
    class.map(DeliveryErrorClass::as_str)
}

pub(super) fn class_from_str(s: Option<&str>) -> Option<DeliveryErrorClass> {
    s.and_then(|s| serde_json::from_value(serde_json::Value::String(s.to_string())).ok())
}

pub(super) fn row_to_attempt(row: &sqlx::postgres::PgRow) -> WebhookDeliveryAttempt {
    WebhookDeliveryAttempt {
        id: row.get("id"),
        delivery_id: row.get("delivery_id"),
        url: row.get("url"),
        event_type: row.get("event_type"),
        instance_id: row.get("instance_id"),
        attempt_number: row.get("attempt_number"),
        attempted_at: row.get("attempted_at"),
        duration_ms: row.get("duration_ms"),
        success: row.get("success"),
        status_code: row.get("status_code"),
        error_class: class_from_str(row.get::<Option<&str>, _>("error_class")),
        error_excerpt: row.get("error_excerpt"),
        signed: row.get("signed"),
    }
}
