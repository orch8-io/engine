use orch8_storage::testing::{
    backends::BackendKind,
    fixtures::{InstanceBuilder, SequenceBuilder},
};
use orch8_types::{
    instance::InstanceState,
    instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation},
};
use serde_json::json;
use uuid::Uuid;

orch8_storage::backend_test!(async fn committed_instance_events_page_and_stream_resume_are_tenant_scoped(b) {
    let sequence = SequenceBuilder::new("event-team").step("step","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).build();
    b.storage.create_instance(&instance).await.unwrap();
    for (from,to) in [(InstanceState::Scheduled,InstanceState::Paused),(InstanceState::Paused,InstanceState::Scheduled)] {
        b.storage.apply_instance_tx(&InstanceTx {
            instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),
            expect:TxExpectation::State(from),expected_updated_at:None,claim_token:None,
            changes:vec![InstanceChange::State{state:to,next_fire_at:None}],
            events:vec![(InstanceEventKind::StateChanged,json!({"from":from,"to":to}))],
        }).await.unwrap();
    }
    let server = orch8_api::test_harness::spawn_test_server_on(b.storage.clone(),None).await;
    let client = reqwest::Client::new();
    let url = format!("{}/instances/{}/events",server.v1_url(),instance.id);
    let page = client.get(&url).header("X-Tenant-Id","event-team").query(&[("after_seq",1)])
        .send().await.unwrap().error_for_status().unwrap();
    assert_eq!(page.headers()["cache-control"],"no-store");
    let events:Vec<serde_json::Value> = page.json().await.unwrap();
    assert_eq!(events.len(),1);
    assert_eq!(events[0]["sequence"],2);
    assert_eq!(events[0]["payload"]["to"],"scheduled");
    assert_eq!(client.get(&url).header("X-Tenant-Id","other").send().await.unwrap().status(),reqwest::StatusCode::NOT_FOUND);
    assert_eq!(client.get(format!("{url}?after_seq=-1")).header("X-Tenant-Id","event-team").send().await.unwrap().status(),reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(client.get(format!("{url}?after_seq=3")).header("X-Tenant-Id","event-team").send().await.unwrap().status(),reqwest::StatusCode::BAD_REQUEST);
    let mut stream = client.get(&url).query(&[("after_seq",0)]).header("X-Tenant-Id","event-team").header("Accept","text/event-stream").header("Last-Event-ID","1")
        .send().await.unwrap().error_for_status().unwrap();
    let chunk = tokio::time::timeout(std::time::Duration::from_secs(5),stream.chunk()).await.unwrap().unwrap().unwrap();
    let body = String::from_utf8(chunk.to_vec()).unwrap();
    assert!(body.contains("id: 2"));
    assert!(!body.contains("id: 1\n"));
    drop(stream);

    match b.kind {
        BackendKind::Postgres | BackendKind::EncryptedPostgres => {
            sqlx::query("DELETE FROM instance_events WHERE instance_id=$1 AND sequence=1")
                .bind(instance.id.into_uuid()).execute(b.pg_pool()).await.unwrap();
        }
        BackendKind::Sqlite | BackendKind::EncryptedSqlite => {
            sqlx::query("DELETE FROM instance_events WHERE instance_id=? AND sequence=1")
                .bind(instance.id.to_string()).execute(b.sqlite_pool()).await.unwrap();
        }
    }
    let expired = client.get(&url).header("X-Tenant-Id","event-team").send().await.unwrap();
    assert_eq!(expired.status(),reqwest::StatusCode::GONE);
    let detail: serde_json::Value = expired.json().await.unwrap();
    assert_eq!(detail["error"]["code"],"event_cursor_expired");
    assert_eq!(detail["error"]["details"]["resume_after"],1);
});

orch8_storage::backend_test!(async fn state_patch_compatibility_writer_is_visible_in_events_and_sse(b) {
    let sequence=SequenceBuilder::new("api-state-events").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();
    let server=orch8_api::test_harness::spawn_test_server_on(b.storage.clone(),None).await;let client=reqwest::Client::new();let base=format!("{}/instances/{}",server.v1_url(),instance.id);
    client.patch(format!("{base}/state")).header("X-Tenant-Id","api-state-events").json(&json!({"state":"paused"})).send().await.unwrap().error_for_status().unwrap();
    let events:Vec<serde_json::Value>=client.get(format!("{base}/events")).header("X-Tenant-Id","api-state-events").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();assert_eq!(events.len(),1);assert_eq!(events[0]["kind"],"state_changed");assert_eq!(events[0]["payload"]["from"],"scheduled");assert_eq!(events[0]["payload"]["to"],"paused");
    let mut stream=client.get(format!("{base}/events")).header("X-Tenant-Id","api-state-events").header("Accept","text/event-stream").send().await.unwrap().error_for_status().unwrap();let chunk=tokio::time::timeout(std::time::Duration::from_secs(5),stream.chunk()).await.unwrap().unwrap().unwrap();let text=String::from_utf8(chunk.to_vec()).unwrap();assert!(text.contains("id: 1"));assert!(text.contains("state_changed"));
    assert_eq!(client.get(format!("{base}/events")).header("X-Tenant-Id","foreign").send().await.unwrap().status(),reqwest::StatusCode::NOT_FOUND);
});
