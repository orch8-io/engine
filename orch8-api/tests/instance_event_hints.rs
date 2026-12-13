//! Committed event streams replay promptly and share backend commit hints.
use orch8_storage::{
    StorageBackend,
    sqlite::SqliteStorage,
    testing::{
        faulty::{FaultHandle, FaultStorage},
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    instance::{InstanceState, TaskInstance},
    instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation},
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

async fn fixture() -> (Arc<dyn StorageBackend>, FaultHandle, TaskInstance) {
    let native: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let (storage, faults) = FaultStorage::wrap(native);
    let sequence = SequenceBuilder::new("event-hints").build();
    storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).build();
    storage.create_instance(&instance).await.unwrap();
    (storage, faults, instance)
}
async fn transition(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    from: InstanceState,
    to: InstanceState,
) {
    storage
        .apply_instance_tx(&InstanceTx {
            instance_id: instance.id,
            tenant_id: instance.tenant_id.clone(),
            operation_id: Uuid::now_v7(),
            expect: TxExpectation::State(from),
            expected_updated_at: None,
            claim_token: None,
            changes: vec![InstanceChange::State {
                state: to,
                next_fire_at: None,
            }],
            events: vec![(
                InstanceEventKind::StateChanged,
                json!({"from":from,"to":to}),
            )],
        })
        .await
        .unwrap();
}
async fn read_through(response: &mut reqwest::Response, id: u64, timeout: Duration) -> String {
    tokio::time::timeout(timeout, async {
        let mut text = String::new();
        let target = format!("id: {id}\n");
        while !text.contains(&target) {
            let chunk = response.chunk().await.unwrap().expect("SSE remains open");
            text.push_str(&String::from_utf8_lossy(&chunk));
        }
        text
    })
    .await
    .expect("committed SSE event must arrive before the missed-hint fallback")
}
#[tokio::test]
async fn full_event_pages_drain_without_a_poll_sleep_between_each_page() {
    let (storage, _faults, instance) = fixture().await;
    let mut from = InstanceState::Scheduled;
    for _ in 0..40 {
        let to = if from == InstanceState::Scheduled {
            InstanceState::Paused
        } else {
            InstanceState::Scheduled
        };
        transition(storage.as_ref(), &instance, from, to).await;
        from = to;
    }
    let server = orch8_api::test_harness::spawn_test_server_on(storage, None).await;
    let mut response = reqwest::Client::new()
        .get(format!(
            "{}/instances/{}/events?limit=1",
            server.v1_url(),
            instance.id
        ))
        .header("X-Tenant-Id", "event-hints")
        .header("Accept", "text/event-stream")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let text = read_through(&mut response, 40, Duration::from_secs(2)).await;
    assert_eq!(
        text.lines().filter(|line| line.starts_with("id: ")).count(),
        40
    );
    server.shutdown.cancel();
}
#[tokio::test]
async fn idle_clients_stop_polling_and_share_one_backend_commit_subscription() {
    let (storage, faults, instance) = fixture().await;
    transition(
        storage.as_ref(),
        &instance,
        InstanceState::Scheduled,
        InstanceState::Paused,
    )
    .await;
    let server = orch8_api::test_harness::spawn_test_server_on(storage.clone(), None).await;
    let client = reqwest::Client::new();
    let url = format!("{}/instances/{}/events", server.v1_url(), instance.id);
    let request = || {
        client
            .get(&url)
            .header("X-Tenant-Id", "event-hints")
            .header("Accept", "text/event-stream")
    };
    let mut first = request().send().await.unwrap().error_for_status().unwrap();
    let mut second = request().send().await.unwrap().error_for_status().unwrap();
    read_through(&mut first, 1, Duration::from_secs(1)).await;
    read_through(&mut second, 1, Duration::from_secs(1)).await;
    // Allow the initial replay/race-closing reads to finish before observing
    // the steady idle window, which is shorter than the durable fallback.
    tokio::time::sleep(Duration::from_millis(75)).await;
    let reads = faults.calls("list_instance_events");
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        faults.calls("list_instance_events"),
        reads,
        "idle clients must wait for hints instead of polling every100ms"
    );
    assert_eq!(
        faults.calls("subscribe_scheduler_wakes"),
        1,
        "clients on one backend share one notification listener"
    );
    // Unrelated backend activity must not produce a query per hint.
    for _ in 0..20 {
        orch8_engine::scheduler_wake::notify(&storage);
        tokio::time::sleep(Duration::from_millis(4)).await;
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(faults.calls("list_instance_events") <= reads + 4);
    transition(
        storage.as_ref(),
        &instance,
        InstanceState::Paused,
        InstanceState::Scheduled,
    )
    .await;
    orch8_engine::scheduler_wake::notify(&storage);
    read_through(&mut first, 2, Duration::from_secs(1)).await;
    read_through(&mut second, 2, Duration::from_secs(1)).await;
    server.shutdown.cancel();
}
#[tokio::test]
async fn a_commit_between_replay_and_wait_is_not_lost() {
    let (storage, faults, instance) = fixture().await;
    transition(
        storage.as_ref(),
        &instance,
        InstanceState::Scheduled,
        InstanceState::Paused,
    )
    .await;
    let paused = faults.on("list_instance_events").nth(2).pause();
    let server = orch8_api::test_harness::spawn_test_server_on(storage.clone(), None).await;
    let mut response = reqwest::Client::new()
        .get(format!(
            "{}/instances/{}/events",
            server.v1_url(),
            instance.id
        ))
        .header("X-Tenant-Id", "event-hints")
        .header("Accept", "text/event-stream")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    read_through(&mut response, 1, Duration::from_secs(1)).await;
    tokio::time::timeout(Duration::from_secs(1), paused.entered())
        .await
        .unwrap();
    transition(
        storage.as_ref(),
        &instance,
        InstanceState::Paused,
        InstanceState::Scheduled,
    )
    .await;
    orch8_engine::scheduler_wake::notify(&storage);
    paused.release();
    read_through(&mut response, 2, Duration::from_secs(1)).await;
    server.shutdown.cancel();
}
