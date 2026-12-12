//! Actual admitted HTTP writes signal the exact backend/wrapper scheduler.
use orch8_storage::testing::fixtures::SequenceBuilder;
use serde_json::json;
use std::time::Duration;

orch8_storage::backend_test!(async fn api_create_and_signal_commit_emit_local_wake_without_cross_backend_hint(b) {
    let sequence=SequenceBuilder::new("local-wake").step("work","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let wake=orch8_engine::scheduler_wake::subscribe(&b.storage);
    let unrelated:std::sync::Arc<dyn orch8_storage::StorageBackend>=std::sync::Arc::new(orch8_storage::sqlite::SqliteStorage::in_memory().await.unwrap());
    let other=orch8_engine::scheduler_wake::subscribe(&unrelated);
    let server=orch8_api::test_harness::spawn_test_server_on(b.storage.clone(),None).await;
    let client=reqwest::Client::new();
    let created=client.post(format!("{}/instances",server.v1_url())).header("X-Tenant-Id","local-wake")
        .json(&json!({"sequence_id":sequence.id,"tenant_id":"local-wake","namespace":"default"})).send().await.unwrap();
    assert_eq!(created.status(),reqwest::StatusCode::CREATED);
    let body:serde_json::Value=created.json().await.unwrap();
    tokio::time::timeout(Duration::ZERO,wake.notified()).await.expect("committed create must retain a wake permit");
    assert!(tokio::time::timeout(Duration::ZERO,other.notified()).await.is_err());
    let response=client.post(format!("{}/instances/{}/signals",server.v1_url(),body["id"].as_str().unwrap())).header("X-Tenant-Id","local-wake")
        .json(&json!({"signal_type":{"custom":"hint"},"payload":{}})).send().await.unwrap();
    assert_eq!(response.status(),reqwest::StatusCode::CREATED);
    tokio::time::timeout(Duration::ZERO,wake.notified()).await.expect("committed signal must retain a wake permit");
    let rejected=client.post(format!("{}/instances",server.v1_url())).header("X-Tenant-Id","local-wake")
        .json(&json!({"sequence_id":uuid::Uuid::now_v7(),"tenant_id":"local-wake","namespace":"default"})).send().await.unwrap();
    assert_eq!(rejected.status(),reqwest::StatusCode::NOT_FOUND);
    assert!(tokio::time::timeout(Duration::ZERO,wake.notified()).await.is_err(),"rejected create emitted a success hint");
    server.shutdown.cancel();
});
