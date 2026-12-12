//! E2E tests for the webhook outbox API.

use orch8_api::test_harness::spawn_test_server;
use orch8_storage::WorkerStore;
use orch8_types::webhook_outbox::WebhookOutboxEntry;
use reqwest::StatusCode;
use serde_json::json;

fn mk_parked(url: &str) -> WebhookOutboxEntry {
    WebhookOutboxEntry {
        id: uuid::Uuid::now_v7(),
        url: url.into(),
        event_type: "instance.failed".into(),
        instance_id: Some(uuid::Uuid::now_v7()),
        payload: json!({
            "event_type": "instance.failed",
            "instance_id": uuid::Uuid::now_v7(),
            "timestamp": "2026-01-01T00:00:00Z",
            "data": {}
        }),
        attempts: 4,
        last_error: Some("http 500".into()),
        created_at: chrono::Utc::now(),
        delivery_id: None,
        status: orch8_types::webhook_outbox::WebhookOutboxStatus::Parked,
        next_attempt_at: None,
        claimed_at: None,
    }
}

#[tokio::test]
async fn list_and_discard_outbox() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();

    let entry = mk_parked("https://example.invalid/hook");
    srv.storage.park_webhook(&entry).await.unwrap();

    // List shows the parked delivery.
    let resp = client
        .get(format!("{}/webhooks/outbox", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let rows: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["event_type"], "instance.failed");
    assert_eq!(rows[0]["attempts"], 4);

    // Discard removes it.
    let resp = client
        .delete(format!("{}/webhooks/outbox/{}", srv.base_url, entry.id))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let resp = client
        .get(format!("{}/webhooks/outbox", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    let rows: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn redeliver_to_unreachable_url_returns_502_and_keeps_row() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();

    // A URL that cannot resolve — redelivery fails, the row must remain parked.
    let entry = mk_parked("http://127.0.0.1:1/dead");
    srv.storage.park_webhook(&entry).await.unwrap();

    let resp = client
        .post(format!(
            "{}/webhooks/outbox/{}/redeliver",
            srv.base_url, entry.id
        ))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);

    // Still parked.
    let still = srv.storage.get_webhook_outbox(entry.id).await.unwrap();
    assert!(still.is_some(), "failed redelivery must keep the row");
}

#[tokio::test]
async fn redeliver_unknown_id_returns_404() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!(
            "{}/webhooks/outbox/{}/redeliver",
            srv.base_url,
            uuid::Uuid::now_v7()
        ))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // Keep lookup, inventory, authorization, and discard checks on the same outbox fixtures.
async fn exact_outbox_reads_find_old_parked_rows_and_guard_discard() {
    use orch8_api::test_harness::spawn_test_server_on;
    use orch8_storage::{AdminStore, sqlite::SqliteStorage};
    use orch8_types::{
        api_key::{ApiCapability, mint_scoped},
        webhook_outbox::WebhookOutboxStatus,
    };
    use std::sync::Arc;
    use uuid::Uuid;

    const ROOT: &str = "outbox-lookup-test-root";
    let contract = orch8_api::client_contract::validate_contract().unwrap();
    let declared_page = contract
        .pointer("/paths/~1webhooks~1outbox~1inventory~1page/get/responses/200/content/application~1json/schema/$ref")
        .and_then(serde_json::Value::as_str)
        .unwrap();
    let declared_summary = contract
        .pointer(declared_page.strip_prefix('#').unwrap())
        .unwrap()
        .pointer("/properties/items/items/$ref")
        .and_then(serde_json::Value::as_str)
        .unwrap();
    let summary = contract
        .pointer(declared_summary.strip_prefix('#').unwrap())
        .unwrap();
    assert!(summary.pointer("/properties/id").is_some());
    assert!(summary.pointer("/properties/payload").is_none());
    assert!(summary.pointer("/properties/last_error").is_none());

    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let group = Uuid::now_v7();
    let mut older = mk_parked("https://example.invalid/old");
    older.id = Uuid::nil();
    older.created_at -= chrono::Duration::days(30);
    older.delivery_id = Some(group);
    storage.park_webhook(&older).await.unwrap();
    for _ in 0..1000 {
        storage
            .park_webhook(&mk_parked("https://example.invalid/recent"))
            .await
            .unwrap();
    }
    let mut pending = mk_parked("https://example.invalid/pending");
    pending.status = WebhookOutboxStatus::Pending;
    pending.delivery_id = Some(group);
    storage.park_webhook(&pending).await.unwrap();
    let mut active = mk_parked("https://example.invalid/active");
    active.status = WebhookOutboxStatus::InFlight;
    active.delivery_id = Some(group);
    storage.park_webhook(&active).await.unwrap();
    let tenant_key = mint_scoped(
        "team",
        "tenant fixture",
        None,
        vec![ApiCapability::Operator],
    );
    storage.create_api_key(&tenant_key.record).await.unwrap();

    let server = spawn_test_server_on(storage.clone(), Some(ROOT)).await;
    let client = reqwest::Client::new();
    let base = format!("{}/webhooks/outbox", server.v1_url());
    let row_url = |id: Uuid| format!("{base}/{id}");
    let lookup = |id| client.get(row_url(id)).header("x-api-key", ROOT);
    let group_url = format!("{base}/for-delivery/{group}");
    let list: Vec<serde_json::Value> = client
        .get(&base)
        .header("x-api-key", ROOT)
        .query(&[("limit", 1000)])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list.len(), 1000);
    assert!(list.iter().all(|entry| entry["id"] != older.id.to_string()));
    let response = lookup(older.id)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["outbox_id"], older.id.to_string());
    assert_eq!(body["entry"], serde_json::to_value(&older).unwrap());
    let group_body: serde_json::Value = client
        .get(&group_url)
        .header("x-api-key", ROOT)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(group_body["delivery_id"], group.to_string());
    assert_eq!(group_body["items"], serde_json::to_value([&older]).unwrap());
    assert_eq!(group_body["at_limit"], false);

    let inventory_url = format!("{base}/inventory/page");
    let mut after: Option<String> = None;
    let mut inventory_ids = Vec::new();
    for page_size in [250, 250, 250, 250, 1] {
        let mut request = client.get(&inventory_url).header("x-api-key", ROOT);
        if let Some(cursor) = &after {
            request = request.query(&[("after", cursor)]);
        }
        let response = request.send().await.unwrap().error_for_status().unwrap();
        assert_eq!(response.headers()["cache-control"], "no-store");
        let page: serde_json::Value = response.json().await.unwrap();
        assert_eq!(page["after"], serde_json::to_value(&after).unwrap());
        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), page_size);
        for item in items {
            assert!(item.get("payload").is_none());
            assert!(item.get("last_error").is_none());
            let id: Uuid = item["id"].as_str().unwrap().parse().unwrap();
            assert_ne!(id, pending.id);
            assert_ne!(id, active.id);
            inventory_ids.push(id);
        }
        after = page["next_after"].as_str().map(str::to_owned);
        assert_eq!(
            after,
            (page_size == 250).then(|| inventory_ids.last().unwrap().to_string())
        );
    }
    assert!(inventory_ids.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(inventory_ids[0], older.id);
    for query in [
        "after=invalid".to_owned(),
        format!("after={group}&after={group}"),
    ] {
        let response = client
            .get(format!("{inventory_url}?{query}"))
            .header("x-api-key", ROOT)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let denied_inventory = client
        .get(&inventory_url)
        .header("x-api-key", tenant_key.secret.as_str())
        .send()
        .await
        .unwrap();
    assert_eq!(denied_inventory.status(), StatusCode::FORBIDDEN);

    for id in [pending.id, active.id, Uuid::now_v7()] {
        let result: serde_json::Value = lookup(id)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(result["entry"].is_null());
        let discard = client
            .delete(format!("{}/parked", row_url(id)))
            .header("x-api-key", ROOT)
            .send()
            .await
            .unwrap();
        assert_eq!(discard.status(), StatusCode::CONFLICT);
    }
    for url in [row_url(older.id), group_url] {
        let response = client
            .get(url)
            .header("x-api-key", tenant_key.secret.as_str())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    let denied = client
        .delete(format!("{}/parked", row_url(older.id)))
        .header("x-api-key", tenant_key.secret.as_str())
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let discarded = client
        .delete(format!("{}/parked", row_url(older.id)))
        .header("x-api-key", ROOT)
        .send()
        .await
        .unwrap();
    assert_eq!(discarded.status(), StatusCode::NO_CONTENT);
    let result: serde_json::Value = lookup(older.id)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(result["entry"].is_null());
    assert!(
        storage
            .get_webhook_outbox(pending.id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        storage
            .get_webhook_outbox(active.id)
            .await
            .unwrap()
            .is_some()
    );
}
