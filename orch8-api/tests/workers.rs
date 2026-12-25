//! E2E tests for the Workers API.

use orch8_api::test_harness::spawn_test_server;
use orch8_storage::{InstanceStore, WorkerStore};
use reqwest::StatusCode;
use serde_json::json;
use uuid::Uuid;

async fn poll_tasks(response: reqwest::Response) -> Vec<serde_json::Value> {
    let body: serde_json::Value = response.json().await.unwrap();
    assert!(body["lease_secs"].as_u64().is_some());
    assert!(body["heartbeat_interval_secs"].as_u64().is_some());
    assert!(body["poll_after_ms"].as_u64().is_some());
    body["tasks"].as_array().unwrap().clone()
}

fn mk_sequence_body(id: Uuid) -> serde_json::Value {
    json!({
        "id": id,
        "tenant_id": "t1",
        "namespace": "ns1",
        "name": "worker-seq",
        "version": 1,
        "deprecated": false,
        "blocks": [
            {
                "type": "step",
                "id": "s1",
                "handler": "external_handler",
                "params": {},
                "cancellable": true,
                "queue_name": "q1"
            }
        ],
        "interceptors": null,
        "created_at": chrono::Utc::now().to_rfc3339()
    })
}

async fn create_sequence(client: &reqwest::Client, base_url: &str) -> Uuid {
    let seq_id = Uuid::now_v7();
    let resp = client
        .post(format!("{base_url}/sequences"))
        .header("X-Tenant-Id", "t1")
        .json(&mk_sequence_body(seq_id))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    seq_id
}

async fn create_instance(client: &reqwest::Client, base_url: &str, seq_id: Uuid) -> Uuid {
    let body = json!({
        "sequence_id": seq_id,
        "tenant_id": "t1",
        "namespace": "ns1",
        "context": { "data": {}, "config": {}, "audit": [] }
    });
    let resp = client
        .post(format!("{base_url}/instances"))
        .header("X-Tenant-Id", "t1")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let created: serde_json::Value = resp.json().await.unwrap();
    Uuid::parse_str(created["id"].as_str().unwrap()).unwrap()
}

/// Create a worker task directly via storage so we can test the API surface
/// without spinning up the full engine scheduler.
async fn seed_worker_task(srv: &orch8_api::test_harness::TestServer, instance_id: Uuid) -> Uuid {
    seed_worker_task_at(srv, instance_id, chrono::Utc::now()).await
}

async fn seed_worker_task_at(
    srv: &orch8_api::test_harness::TestServer,
    instance_id: Uuid,
    created_at: chrono::DateTime<chrono::Utc>,
) -> Uuid {
    seed_worker_task_in_queue(srv, instance_id, created_at, Some("q1")).await
}

async fn seed_worker_task_in_queue(
    srv: &orch8_api::test_harness::TestServer,
    instance_id: Uuid,
    created_at: chrono::DateTime<chrono::Utc>,
    queue_name: Option<&str>,
) -> Uuid {
    use orch8_types::worker::{WorkerTask, WorkerTaskState};
    let native_id = orch8_types::ids::InstanceId::from_uuid(instance_id);
    let mut parent = srv.storage.get_instance(native_id).await.unwrap().unwrap();
    // Queue a real flat-step identity: a bare task cannot advance an unknown run.
    parent.context.runtime.run_id = Some(Uuid::now_v7().to_string());
    parent.context.runtime.current_step = Some(orch8_types::ids::BlockId::new("s1"));
    parent.context.runtime.current_step_started_at = Some(chrono::Utc::now());
    srv.storage
        .update_instance_context(native_id, &parent.context)
        .await
        .unwrap();
    srv.storage
        .update_instance_state(
            native_id,
            orch8_types::instance::InstanceState::Waiting,
            None,
        )
        .await
        .unwrap();
    let task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: orch8_types::ids::InstanceId::from_uuid(instance_id),
        block_id: orch8_types::ids::BlockId::new("s1"),
        handler_name: "external_handler".into(),
        queue_name: queue_name.map(str::to_owned),
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: serde_json::to_value(&parent.context).unwrap(),
        attempt: 0,
        timeout_ms: None,
        state: WorkerTaskState::Pending,
        worker_id: None,
        claimed_at: None,
        heartbeat_at: None,
        claim_epoch: 0,
        resume_checkpoint: None,
        checkpoint_seq: 0,
        completed_at: None,
        output: None,
        error_message: None,
        error_retryable: None,
        created_at,
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    srv.storage.create_worker_task(&task).await.unwrap();
    task.id
}

#[tokio::test]
async fn list_tasks_filters_the_default_queue_before_paging() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let first_instance = create_instance(&client, &srv.base_url, seq_id).await;
    let second_instance = create_instance(&client, &srv.base_url, seq_id).await;
    let named_instance = create_instance(&client, &srv.base_url, seq_id).await;
    let now = chrono::Utc::now();
    let first = seed_worker_task_in_queue(
        &srv,
        first_instance,
        now - chrono::Duration::seconds(2),
        None,
    )
    .await;
    let second = seed_worker_task_in_queue(
        &srv,
        second_instance,
        now - chrono::Duration::seconds(1),
        None,
    )
    .await;
    seed_worker_task_in_queue(&srv, named_instance, now, Some("q1")).await;
    let base = format!("{}/workers/tasks", srv.base_url);
    for (offset, expected) in [second, first].iter().enumerate() {
        let response = client
            .get(format!("{base}?default_queue=true&handler_name=external_handler&state=pending&limit=1&offset={offset}"))
            .header("X-Tenant-Id", "t1")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["x-orch8-worker-task-queue-filter"],
            "default"
        );
        let page: serde_json::Value = response.json().await.unwrap();
        let tasks = page["items"].as_array().expect("paginated items");
        assert_eq!(page["has_more"], offset == 0);
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0]["id"], expected.to_string());
        assert!(tasks[0].get("queue_name").is_none());
    }
    let conflicting = client
        .get(format!("{base}?default_queue=true&queue_name=q1"))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(conflicting.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn poll_tasks_returns_claimed_task() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "handler_name": "external_handler",
            "worker_id": "worker-1",
            "limit": 10
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let tasks = poll_tasks(resp).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["id"], task_id.to_string());
    // The claim API returns the task as it was selected (pending) even though
    // the DB row is updated to claimed immediately after. Verify via storage.
    let task = srv.storage.get_worker_task(task_id).await.unwrap().unwrap();
    assert_eq!(task.state.to_string(), "claimed");
}

#[tokio::test]
async fn complete_task_transitions_instance() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    // Claim the task first.
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "handler_name": "external_handler",
            "worker_id": "worker-1",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Complete it.
    let resp = client
        .post(format!("{}/workers/tasks/{task_id}/complete", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "output": { "result": "ok" }
        }))
        .send()
        .await
        .unwrap();
    if resp.status() != StatusCode::OK {
        let text = resp.text().await.unwrap();
        panic!("complete_task failed: {text}");
    }

    // Task should now be completed.
    let resp = client
        .get(format!(
            "{}/workers/tasks?state=completed&handler_name=external_handler",
            srv.base_url
        ))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    if resp.status() != StatusCode::OK {
        let text = resp.text().await.unwrap();
        panic!("list tasks failed: {text}");
    }
    let page: serde_json::Value = resp.json().await.unwrap();
    let tasks = page["items"].as_array().expect("paginated items");
    assert_eq!(tasks.len(), 1);
}

#[tokio::test]
async fn fail_task_with_retryable_false_fails_instance() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    // Claim.
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "handler_name": "external_handler",
            "worker_id": "worker-1",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Fail permanently.
    let resp = client
        .post(format!("{}/workers/tasks/{task_id}/fail", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "message": "boom",
            "retryable": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Instance should be failed.
    let resp = client
        .get(format!("{}/instances/{inst_id}", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    let inst: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(inst["state"], "failed");
}

#[tokio::test]
async fn heartbeat_extends_task_claim() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    // Claim.
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "handler_name": "external_handler",
            "worker_id": "worker-1",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Heartbeat.
    let resp = client
        .post(format!(
            "{}/workers/tasks/{task_id}/heartbeat",
            srv.base_url
        ))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "worker_id": "worker-1", "claim_epoch": 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Persist resumable progress using the sequence returned by the prior
    // heartbeat/poll contract.
    let resp = client
        .post(format!(
            "{}/workers/tasks/{task_id}/heartbeat",
            srv.base_url
        ))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "checkpoint_seq": 0,
            "checkpoint": { "page": 7, "cursor": "abc" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["checkpoint_seq"], 1);

    let stored = srv.storage.get_worker_task(task_id).await.unwrap().unwrap();
    assert_eq!(
        stored.resume_checkpoint,
        Some(json!({"page": 7, "cursor": "abc"}))
    );
    assert_eq!(stored.checkpoint_seq, 1);

    // Replaying an old checkpoint version cannot clobber progress.
    let stale = client
        .post(format!(
            "{}/workers/tasks/{task_id}/heartbeat",
            srv.base_url
        ))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "checkpoint_seq": 0,
            "checkpoint": { "page": 999 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn reclaimed_task_fences_same_worker_process_and_explains_recovery() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    for expected_epoch in [1_u64, 2] {
        let response = client
            .post(format!("{}/workers/tasks/poll", srv.base_url))
            .header("X-Tenant-Id", "t1")
            .json(&json!({"handler_name":"external_handler","worker_id":"stable-worker","limit":1}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let tasks = poll_tasks(response).await;
        assert_eq!(tasks[0]["claim_epoch"], expected_epoch);
        if expected_epoch == 1 {
            srv.storage
                .reap_stale_worker_tasks(std::time::Duration::ZERO)
                .await
                .unwrap();
        }
    }

    let stale = client
        .post(format!(
            "{}/workers/tasks/{task_id}/heartbeat",
            srv.base_url
        ))
        .header("X-Tenant-Id", "t1")
        .json(&json!({"worker_id":"stable-worker","claim_epoch":1}))
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);

    let current = client
        .post(format!(
            "{}/workers/tasks/{task_id}/heartbeat",
            srv.base_url
        ))
        .header("X-Tenant-Id", "t1")
        .json(&json!({"worker_id":"stable-worker","claim_epoch":2}))
        .send()
        .await
        .unwrap();
    assert_eq!(current.status(), StatusCode::OK);

    let attempts: Vec<serde_json::Value> = client
        .get(format!("{}/workers/tasks/{task_id}/attempts", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let kinds: Vec<_> = attempts
        .iter()
        .map(|event| event["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        ["claimed", "reclaimed", "claimed", "stale_mutation_rejected"]
    );
    assert_eq!(attempts[1]["worker_id"], "stable-worker");
}

#[tokio::test]
async fn poll_from_named_queue_isolates_tasks() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    let resp = client
        .post(format!("{}/workers/tasks/poll/queue", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "queue_name": "q1",
            "handler_name": "external_handler",
            "worker_id": "worker-1",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let tasks = poll_tasks(resp).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["id"], task_id.to_string());

    // Different queue returns nothing.
    let resp = client
        .post(format!("{}/workers/tasks/poll/queue", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "queue_name": "q2",
            "handler_name": "external_handler",
            "worker_id": "worker-1",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let tasks = poll_tasks(resp).await;
    assert_eq!(tasks.len(), 0);
}

#[tokio::test]
async fn poll_registers_worker_even_with_no_tasks() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();

    // Poll for a handler that has no pending tasks — the worker must still
    // appear on the registry (liveness is poll recency, not task claims).
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .json(&json!({
            "handler_name": "idle_handler",
            "worker_id": "idle-worker",
            "limit": 1,
            "version": "1.2.3"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = client
        .get(format!("{}/workers", srv.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let workers: Vec<serde_json::Value> = resp.json().await.unwrap();
    let w = workers
        .iter()
        .find(|w| w["worker_id"] == "idle-worker")
        .expect("idle worker registered");
    assert_eq!(w["alive"], true);
    assert_eq!(w["version"], "1.2.3");
    assert_eq!(w["in_flight"], 0);
    assert!(
        w["handlers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h == "idle_handler")
    );
}

#[tokio::test]
async fn get_workers_reports_in_flight_and_queue() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    seed_worker_task(&srv, inst_id).await;

    // Claim via queue-scoped poll so queue_name lands on the registration.
    let resp = client
        .post(format!("{}/workers/tasks/poll/queue", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "queue_name": "q1",
            "handler_name": "external_handler",
            "worker_id": "queue-worker",
            "limit": 10
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let tasks = poll_tasks(resp).await;
    assert_eq!(tasks.len(), 1);

    let resp = client
        .get(format!("{}/workers", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let workers: Vec<serde_json::Value> = resp.json().await.unwrap();
    let w = workers
        .iter()
        .find(|w| w["worker_id"] == "queue-worker")
        .expect("queue worker registered");
    assert_eq!(w["in_flight"], 1);
    assert!(w["queues"].as_array().unwrap().iter().any(|q| q == "q1"));
}

#[tokio::test]
async fn get_workers_scopes_by_tenant() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();

    // Worker registered under tenant t1 (tenant-scoped poll).
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "handler_name": "h_t1",
            "worker_id": "tenant1-worker",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // A t2-scoped caller must not see t1's worker.
    let resp = client
        .get(format!("{}/workers", srv.base_url))
        .header("X-Tenant-Id", "t2")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let workers: Vec<serde_json::Value> = resp.json().await.unwrap();
    assert!(
        !workers.iter().any(|w| w["worker_id"] == "tenant1-worker"),
        "t1 worker must be invisible to t2"
    );

    // The owning tenant sees it.
    let resp = client
        .get(format!("{}/workers", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    let workers: Vec<serde_json::Value> = resp.json().await.unwrap();
    assert!(workers.iter().any(|w| w["worker_id"] == "tenant1-worker"));
}

#[tokio::test]
async fn get_handlers_lists_builtin_and_external() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .json(&json!({
            "handler_name": "my_external_handler",
            "worker_id": "w1",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = client
        .get(format!("{}/handlers", srv.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let catalog: serde_json::Value = resp.json().await.unwrap();
    let builtin = catalog["builtin"].as_array().unwrap();
    assert!(builtin.iter().any(|h| h == "noop"));
    assert!(builtin.iter().any(|h| h == "http_request"));
    let external = catalog["external"].as_array().unwrap();
    assert!(external.iter().any(|h| h == "my_external_handler"));
}

#[tokio::test]
async fn version_pin_blocks_old_worker_and_allows_new() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    seed_worker_task(&srv, inst_id).await;

    // Pin external_handler to >= 2.0.0 for tenant t1.
    let resp = client
        .post(format!("{}/workers/version-pins", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "tenant_id": "t1", "handler_name": "external_handler", "min_version": "2.0.0" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // A 1.x worker is blocked → no tasks.
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "handler_name": "external_handler", "worker_id": "old", "limit": 10, "version": "1.9.0" }))
        .send()
        .await
        .unwrap();
    let tasks = poll_tasks(resp).await;
    assert_eq!(tasks.len(), 0, "old worker must be blocked by the pin");

    // A worker with no version is also blocked.
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "handler_name": "external_handler", "worker_id": "nover", "limit": 10 }))
        .send()
        .await
        .unwrap();
    assert_eq!(poll_tasks(resp).await.len(), 0);

    // A 2.1 worker satisfies the pin and claims the task.
    let resp = client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "handler_name": "external_handler", "worker_id": "new", "limit": 10, "version": "2.1.0" }))
        .send()
        .await
        .unwrap();
    let tasks = poll_tasks(resp).await;
    assert_eq!(tasks.len(), 1, "new worker must satisfy the pin");
}

#[tokio::test]
async fn version_pin_crud() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();

    client
        .post(format!("{}/workers/version-pins", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "tenant_id": "t1", "handler_name": "h", "min_version": "1.0.0" }))
        .send()
        .await
        .unwrap();

    // Upsert overwrites min_version.
    client
        .post(format!("{}/workers/version-pins", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "tenant_id": "t1", "handler_name": "h", "min_version": "3.0.0" }))
        .send()
        .await
        .unwrap();

    let resp = client
        .get(format!(
            "{}/workers/version-pins?tenant_id=t1",
            srv.base_url
        ))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    let pins: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(pins.as_array().unwrap().len(), 1);
    assert_eq!(pins[0]["min_version"], "3.0.0");

    let resp = client
        .delete(format!("{}/workers/version-pins/t1/h", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let resp = client
        .get(format!("{}/workers/version-pins", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.json::<serde_json::Value>()
            .await
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn worker_reported_logs_persist_and_list() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    // Claim the task first so completion is accepted.
    client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "handler_name": "external_handler", "worker_id": "worker-1", "limit": 1 }))
        .send()
        .await
        .unwrap();

    // Complete the task with attached logs.
    let resp = client
        .post(format!("{}/workers/tasks/{task_id}/complete", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "output": { "ok": true },
            "logs": [
                { "ts": "2026-01-01T00:00:00Z", "level": "info", "message": "started" },
                { "ts": "2026-01-01T00:00:01Z", "level": "warn", "message": "slow upstream" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // The logs are retrievable, oldest first, annotated with the block id.
    let resp = client
        .get(format!("{}/instances/{inst_id}/logs", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let logs: serde_json::Value = resp.json().await.unwrap();
    let arr = logs.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["message"], "started");
    assert_eq!(arr[0]["level"], "info");
    assert_eq!(arr[0]["block_id"], "s1");
    assert_eq!(arr[1]["message"], "slow upstream");
}

#[tokio::test]
async fn worker_reported_logs_persist_on_fail_path() {
    // The fail endpoint shares `persist_reported_logs` with complete — a worker
    // that dies should still leave its breadcrumbs in the instance log.
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;

    // Claim the task first so the failure is accepted.
    client
        .post(format!("{}/workers/tasks/poll", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({ "handler_name": "external_handler", "worker_id": "worker-1", "limit": 1 }))
        .send()
        .await
        .unwrap();

    // Fail permanently, attaching diagnostic logs.
    let resp = client
        .post(format!("{}/workers/tasks/{task_id}/fail", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "message": "boom",
            "retryable": false,
            "logs": [
                { "ts": "2026-01-01T00:00:00Z", "level": "error", "message": "connection refused" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // The failure logs are retrievable on the instance.
    let resp = client
        .get(format!("{}/instances/{inst_id}/logs", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let logs: serde_json::Value = resp.json().await.unwrap();
    let arr = logs.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["message"], "connection refused");
    assert_eq!(arr[0]["level"], "error");
    assert_eq!(arr[0]["block_id"], "s1");
}

#[tokio::test]
async fn instance_logs_empty_when_none() {
    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let resp = client
        .get(format!("{}/instances/{inst_id}/logs", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.json::<serde_json::Value>()
            .await
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        0
    );
}

async fn claim_one(client: &reqwest::Client, base_url: &str) {
    let resp = client
        .post(format!("{base_url}/workers/tasks/poll"))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "handler_name": "external_handler",
            "worker_id": "worker-1",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

/// The task row is committed as completed before the instance transition.
/// A crash in between used to strand the instance in Waiting and make the
/// worker's retry a 409; the same lease holder's retry must now finish the
/// transition.
#[tokio::test]
async fn complete_retry_after_partial_commit_finishes_transition() {
    use orch8_storage::{InstanceStore, OutputStore};
    use orch8_types::instance::InstanceState;

    let srv = spawn_test_server().await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;
    claim_one(&client, &srv.base_url).await;

    // Simulate the crash window: task committed, instance never moved.
    let claim = orch8_types::worker::WorkerClaim::new("worker-1".to_string(), 1);
    assert!(
        srv.storage
            .complete_worker_task(task_id, &claim, &json!({"result": "ok"}))
            .await
            .unwrap()
    );
    let iid = orch8_types::ids::InstanceId::from_uuid(inst_id);
    srv.storage
        .update_instance_state(iid, InstanceState::Waiting, None)
        .await
        .unwrap();

    let resp = client
        .post(format!("{}/workers/tasks/{task_id}/complete", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "output": { "result": "ok" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "{}",
        resp.text().await.unwrap()
    );

    let inst = srv.storage.get_instance(iid).await.unwrap().unwrap();
    assert_eq!(inst.state, InstanceState::Scheduled);
    let out = srv
        .storage
        .get_block_output(iid, &orch8_types::ids::BlockId::new("s1"))
        .await
        .unwrap()
        .expect("output saved by the retry");
    assert_eq!(out.output, json!({"result": "ok"}));

    // A further retry after the transition is a harmless no-op.
    let resp = client
        .post(format!("{}/workers/tasks/{task_id}/complete", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "output": { "result": "ok" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(srv.storage.get_all_outputs(iid).await.unwrap().len(), 1);
}

/// Worker output merged into `context.data` must respect `max_context_bytes`
/// like every other context writer; nothing is committed on rejection.
#[tokio::test]
async fn complete_rejects_output_exceeding_max_context_bytes() {
    let srv = orch8_api::test_harness::spawn_test_server_with_context_limit(512).await;
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let inst_id = create_instance(&client, &srv.base_url, seq_id).await;
    let task_id = seed_worker_task(&srv, inst_id).await;
    claim_one(&client, &srv.base_url).await;

    let resp = client
        .post(format!("{}/workers/tasks/{task_id}/complete", srv.base_url))
        .header("X-Tenant-Id", "t1")
        .json(&json!({
            "worker_id": "worker-1",
            "claim_epoch": 1,
            "output": { "blob": "x".repeat(4096) }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let task = srv.storage.get_worker_task(task_id).await.unwrap().unwrap();
    assert_eq!(task.state.to_string(), "claimed", "nothing committed");
}

#[tokio::test]
async fn staged_version_pin_previews_promotes_and_rolls_back() {
    let srv = spawn_test_server().await;
    let tenant = "t1";
    let handler = "external_handler";
    let client = reqwest::Client::new();
    let seq_id = create_sequence(&client, &srv.base_url).await;
    let instance = create_instance(&client, &srv.base_url, seq_id).await;
    let rollouts = format!("{}/workers/version-rollouts", srv.v1_url());
    let route = format!("{rollouts}/{tenant}/{handler}");
    let placement = format!("{}/placement/plan/{seq_id}", srv.v1_url());
    client
        .post(format!("{}/workers/version-pins", srv.base_url))
        .header("X-Tenant-Id", tenant)
        .json(&json!({ "tenant_id": tenant, "handler_name": handler, "min_version": "1.0.0" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let poll = || {
        client
            .post(format!("{}/workers/tasks/poll/queue", srv.base_url))
            .header("X-Tenant-Id", tenant)
            .json(&json!({
                "handler_name": handler, "queue_name": "q1",
                "worker_id": "rollout-old", "limit": 3, "version": "1.9.0"
            }))
    };
    assert!(poll_tasks(poll().send().await.unwrap()).await.is_empty());
    let task = seed_worker_task_at(
        &srv,
        instance,
        chrono::Utc::now() - chrono::Duration::seconds(30),
    )
    .await;

    let stage = |min_version: &str| {
        client.post(&rollouts).header("X-Tenant-Id", tenant).json(
            &json!({ "tenant_id": tenant, "handler_name": handler, "min_version": min_version }),
        )
    };
    let first: serde_json::Value = stage("1.10.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let staged: serde_json::Value = stage("2.0.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(staged["active_min_version"], "1.0.0");
    assert_eq!(staged["staged_min_version"], "2.0.0");

    let preview = || client.get(&placement).header("X-Tenant-Id", tenant);
    let current: serde_json::Value = preview()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(current["ready"], true);
    let step = &current["steps"][0];
    assert_eq!(step["minimum_worker_version"], "1.0.0");
    assert_eq!(step["staged_worker_version"], "2.0.0");
    assert_eq!(step["queue_name"], "q1");
    assert_eq!(step["pending_tasks"], 1);
    assert!(step["oldest_pending_age_secs"].as_i64().unwrap() >= 30);
    assert_eq!(step["available_poll_slots"], 3);
    assert_eq!(step["estimated_params_bytes"], 2);

    let candidate: serde_json::Value = preview()
        .query(&[("staged_pins", "true")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(candidate["ready"], false);
    assert_eq!(candidate["steps"][0]["minimum_worker_version"], "2.0.0");
    assert_eq!(candidate["steps"][0]["available_poll_slots"], 0);

    let change = |action: &str, revision: &serde_json::Value| {
        client
            .post(&route)
            .header("X-Tenant-Id", tenant)
            .json(&json!({ "action": action, "revision": revision }))
    };
    assert_eq!(
        change("promote", &first["revision"])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let promoted: serde_json::Value = change("promote", &staged["revision"])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(promoted["active_min_version"], "2.0.0");
    assert_eq!(promoted["previous_min_version"], "1.0.0");
    assert_eq!(promoted["can_rollback"], true);
    assert!(poll_tasks(poll().send().await.unwrap()).await.is_empty());

    let rolled_back: serde_json::Value = change("rollback", &promoted["revision"])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rolled_back["active_min_version"], "1.0.0");
    assert_eq!(rolled_back["can_rollback"], false);
    assert_eq!(
        poll_tasks(poll().send().await.unwrap()).await[0]["id"],
        task.to_string()
    );
}

#[tokio::test]
async fn first_version_rollout_can_restore_unpinned_state() {
    use orch8_types::worker::WorkerVersionRolloutAction;

    let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
        .await
        .unwrap();
    let staged = storage
        .stage_worker_version_pin("t1", "worker", "2")
        .await
        .unwrap();
    assert!(
        storage
            .get_worker_version_pin("t1", "worker")
            .await
            .unwrap()
            .is_none()
    );
    let promoted = storage
        .change_worker_version_rollout(
            "t1",
            "worker",
            staged.revision.unwrap(),
            WorkerVersionRolloutAction::Promote,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(promoted.can_rollback);
    assert_eq!(promoted.previous_min_version, None);
    let rolled_back = storage
        .change_worker_version_rollout(
            "t1",
            "worker",
            promoted.revision.unwrap(),
            WorkerVersionRolloutAction::Rollback,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rolled_back.active_min_version, None);
    assert!(
        storage
            .get_worker_version_pin("t1", "worker")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        storage
            .list_worker_version_rollouts(Some("t1"))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn concurrent_rollout_actions_consume_the_revision_once() {
    let server = spawn_test_server().await;
    let client = reqwest::Client::new();
    let rollouts = format!("{}/workers/version-rollouts", server.v1_url());
    let staged: serde_json::Value = client
        .post(&rollouts)
        .header("X-Tenant-Id", "tenant-a")
        .json(&json!({"tenant_id":"tenant-a", "handler_name":"echo", "min_version":"2.0.0"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let route = format!("{rollouts}/tenant-a/echo");
    let action = |tenant: &str, action: &str| {
        client
            .post(&route)
            .header("X-Tenant-Id", tenant)
            .json(&json!({"revision":staged["revision"], "action":action}))
            .send()
    };
    assert_eq!(
        action("tenant-b", "promote").await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    let (promotion, discard) =
        tokio::join!(action("tenant-a", "promote"), action("tenant-a", "discard"));
    let statuses = [promotion.unwrap().status(), discard.unwrap().status()];
    assert!(statuses.contains(&StatusCode::OK));
    assert!(statuses.contains(&StatusCode::CONFLICT));
    let active = server
        .storage
        .get_worker_version_pin("tenant-a", "echo")
        .await
        .unwrap();
    assert_eq!(active.is_some(), statuses[0] == StatusCode::OK);
    assert_eq!(
        action("tenant-a", "promote").await.unwrap().status(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn worker_polls_leave_tasks_pending_when_version_pin_lookup_fails() {
    let server = spawn_test_server().await;
    let client = reqwest::Client::new();
    let sequence = create_sequence(&client, &server.base_url).await;
    let instance = create_instance(&client, &server.base_url, sequence).await;
    let task = seed_worker_task(&server, instance).await;
    sqlx::query("DROP TABLE worker_version_pins")
        .execute(server.storage.pool())
        .await
        .unwrap();
    for (path, queue) in [
        ("/workers/tasks/poll", None),
        ("/workers/tasks/poll/queue", Some("q1")),
    ] {
        let mut body = json!({"worker_id":"worker-without-a-version","handler_name":"external_handler", "limit":1});
        if let Some(queue) = queue {
            body["queue_name"] = json!(queue);
        }
        let response = client
            .post(format!("{}{path}", server.v1_url()))
            .header("X-Tenant-Id", "t1")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let pending = server.storage.get_worker_task(task).await.unwrap().unwrap();
        assert_eq!(pending.state, orch8_types::worker::WorkerTaskState::Pending);
        assert!(pending.worker_id.is_none());
    }
}
