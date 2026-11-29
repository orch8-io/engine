//! Regression for exact execution filtering in the webhook delivery store.

use chrono::{Duration, Utc};
use orch8_storage::{WorkerStore, sqlite::SqliteStorage};
use orch8_types::webhook_delivery::{DeliveryFilter, WebhookDeliveryAttempt};
use uuid::Uuid;

fn attempt(
    delivery_id: Uuid,
    instance_id: Uuid,
    number: i32,
    offset: i64,
) -> WebhookDeliveryAttempt {
    WebhookDeliveryAttempt {
        id: Uuid::now_v7(),
        delivery_id,
        instance_id: Some(instance_id),
        url: "https://hooks.example.test/handler".into(),
        event_type: "instance.failed".into(),
        attempt_number: number,
        attempted_at: Utc::now() + Duration::seconds(offset),
        duration_ms: 25,
        success: false,
        status_code: Some(503),
        error_class: None,
        error_excerpt: None,
        signed: true,
    }
}

#[tokio::test]
async fn execution_filter_applies_before_limit_and_excludes_mixed_groups() {
    let storage = SqliteStorage::in_memory().await.unwrap();
    let selected = Uuid::now_v7();
    let other = Uuid::now_v7();
    let matching = Uuid::now_v7();
    let mixed = Uuid::now_v7();
    let unrelated = Uuid::now_v7();
    for row in [
        attempt(matching, selected, 1, 0),
        attempt(mixed, selected, 1, 10),
        attempt(mixed, other, 2, 20),
        attempt(unrelated, other, 1, 30),
    ] {
        storage.record_webhook_attempt(&row).await.unwrap();
    }

    let filter = DeliveryFilter {
        instance_id: Some(selected),
        ..DeliveryFilter::default()
    };
    let page = storage.list_webhook_deliveries(&filter, 1).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].delivery_id, matching);
    assert_eq!(page[0].instance_id, Some(selected));
}
