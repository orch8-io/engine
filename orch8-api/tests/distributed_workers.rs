use chrono::Utc;
use orch8_api::test_harness::{TestServer, spawn_test_server_with_artifacts};
use orch8_storage::OptionalCapabilities as _;
use orch8_storage::{InstanceStore, OutputStore, WorkerStore};
use orch8_types::continuity::CapsuleRequirements;
use orch8_types::ids::{BlockId, InstanceId, TenantId};
use orch8_types::worker::{WorkerTask, WorkerTaskState};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

async fn poll_tasks(response: reqwest::Response) -> Vec<Value> {
    let body: Value = response.json().await.unwrap();
    body["tasks"].as_array().unwrap().clone()
}

fn sequence_body(id: Uuid, tenant: &str) -> Value {
    json!({
        "id": id,
        "tenant_id": tenant,
        "namespace": "distributed-tests",
        "name": format!("distributed-sequence-{id}"),
        "version": 1,
        "deprecated": false,
        "blocks": [{
            "type": "step", "id": "device-file", "handler": "device_file",
            "params": {}, "cancellable": true
        }],
        "interceptors": null,
        "created_at": Utc::now().to_rfc3339()
    })
}

async fn create_instance(server: &TestServer, client: &Client, tenant: &str) -> Uuid {
    let sequence_id = Uuid::now_v7();
    let response = client
        .post(format!("{}/sequences", server.v1_url()))
        .header("X-Tenant-Id", tenant)
        .json(&sequence_body(sequence_id, tenant))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = client
        .post(format!("{}/instances", server.v1_url()))
        .header("X-Tenant-Id", tenant)
        .json(&json!({
            "sequence_id": sequence_id,
            "tenant_id": tenant,
            "namespace": "distributed-tests",
            "context": { "data": {}, "config": {}, "audit": [] }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    response.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

fn worker_task(
    instance: Uuid,
    block_id: &str,
    requirements: CapsuleRequirements,
    queue_name: Option<&str>,
    state: WorkerTaskState,
    worker_id: Option<&str>,
    claim_epoch: u64,
) -> WorkerTask {
    let now = Utc::now();
    WorkerTask {
        id: Uuid::now_v7(),
        instance_id: InstanceId::from_uuid(instance),
        block_id: BlockId::new(block_id),
        handler_name: "device_file".into(),
        queue_name: queue_name.map(String::from),
        requirements,
        params: json!({"prompt": "select a private file"}),
        context: json!({}),
        attempt: 0,
        timeout_ms: None,
        state,
        worker_id: worker_id.map(String::from),
        claimed_at: worker_id.map(|_| now),
        heartbeat_at: worker_id.map(|_| now),
        claim_epoch,
        resume_checkpoint: None,
        checkpoint_seq: 0,
        completed_at: None,
        output: None,
        error_message: None,
        error_retryable: None,
        created_at: now,
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    }
}

fn runtime_capabilities(runtime_id: Uuid, handler: &str, region: &str) -> Value {
    let now = Utc::now();
    json!({
        "runtime_id": runtime_id,
        "kind": "mobile",
        "trust": "registered",
        "handlers": [handler],
        "plugins": ["chrome"],
        "regions": [region],
        "hardware": ["secure_enclave"],
        "connectivity": "wifi",
        "observed_at": now.to_rfc3339(),
        "expires_at": (now + chrono::Duration::minutes(4)).to_rfc3339()
    })
}

fn norway_requirements() -> CapsuleRequirements {
    CapsuleRequirements {
        handlers: vec!["device_file".into()],
        plugins: vec!["chrome".into()],
        regions: vec!["norway".into()],
        hardware: vec!["secure_enclave".into()],
        requires_network: true,
        requires_human_ui: true,
        ..Default::default()
    }
}

async fn seed_claimed_task(
    server: &TestServer,
    client: &Client,
    tenant: &str,
    worker_id: &str,
    claim_epoch: u64,
) -> WorkerTask {
    let instance = create_instance(server, client, tenant).await;
    // Model a dispatched flat activity, including the durable identity used
    // by failure/release fencing rather than an unidentified synthetic row.
    let native_id = InstanceId::from_uuid(instance);
    let mut parent = server
        .storage
        .get_instance(native_id)
        .await
        .unwrap()
        .unwrap();
    parent.context.runtime.run_id = Some(Uuid::now_v7().to_string());
    parent.context.runtime.current_step = Some(BlockId::new("device-file"));
    parent.context.runtime.current_step_started_at = Some(Utc::now());
    server
        .storage
        .update_instance_context(native_id, &parent.context)
        .await
        .unwrap();
    server
        .storage
        .update_instance_state(
            native_id,
            orch8_types::instance::InstanceState::Waiting,
            None,
        )
        .await
        .unwrap();
    let mut task = worker_task(
        instance,
        "device-file",
        CapsuleRequirements::default(),
        None,
        WorkerTaskState::Claimed,
        Some(worker_id),
        claim_epoch,
    );
    task.context = serde_json::to_value(&parent.context).unwrap();
    server.storage.create_worker_task(&task).await.unwrap();
    task
}

#[tokio::test]
async fn capability_poll_claims_only_compatible_queue_task_and_records_runtime() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "device-tenant";
    let instance = create_instance(&server, &client, tenant).await;
    let matching = worker_task(
        instance,
        "norway-file",
        norway_requirements(),
        Some("trusted-devices"),
        WorkerTaskState::Pending,
        None,
        0,
    );
    let mut wrong_requirements = norway_requirements();
    wrong_requirements.regions = vec!["sweden".into()];
    let incompatible = worker_task(
        instance,
        "sweden-file",
        wrong_requirements,
        Some("trusted-devices"),
        WorkerTaskState::Pending,
        None,
        0,
    );
    server.storage.create_worker_task(&matching).await.unwrap();
    server
        .storage
        .create_worker_task(&incompatible)
        .await
        .unwrap();
    let runtime_id = Uuid::now_v7();

    let response = client
        .post(format!("{}/workers/tasks/poll/queue", server.v1_url()))
        .header("X-Tenant-Id", tenant)
        .json(&json!({
            "queue_name": "trusted-devices",
            "handler_name": "device_file",
            "worker_id": runtime_id,
            "limit": 10,
            "capabilities": runtime_capabilities(runtime_id, "device_file", "norway")
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let tasks = poll_tasks(response).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["id"], matching.id.to_string());
    assert_eq!(tasks[0]["claim_epoch"], 1);
    assert_eq!(
        server
            .storage
            .get_worker_task(incompatible.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        WorkerTaskState::Pending
    );
    let advertisements = async {
        server
            .storage
            .continuity()?
            .list_runtime_capabilities(&TenantId::unchecked(tenant), Utc::now(), 10)
            .await
    }
    .await
    .unwrap();
    assert_eq!(advertisements.len(), 1);
    assert_eq!(
        advertisements[0].runtime_id.to_string(),
        runtime_id.to_string()
    );
}

#[tokio::test]
async fn legacy_poll_cannot_claim_capability_constrained_task() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "device-tenant";
    let instance = create_instance(&server, &client, tenant).await;
    let constrained = worker_task(
        instance,
        "constrained",
        norway_requirements(),
        None,
        WorkerTaskState::Pending,
        None,
        0,
    );
    server
        .storage
        .create_worker_task(&constrained)
        .await
        .unwrap();

    let response = client
        .post(format!("{}/workers/tasks/poll", server.v1_url()))
        .header("X-Tenant-Id", tenant)
        .json(&json!({
            "handler_name": "device_file",
            "worker_id": "legacy-worker",
            "limit": 1
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(poll_tasks(response).await.is_empty());
    assert_eq!(
        server
            .storage
            .get_worker_task(constrained.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        WorkerTaskState::Pending
    );
}

#[tokio::test]
async fn capability_poll_rejects_worker_runtime_identity_mismatch() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let advertised_runtime = Uuid::now_v7();

    let response = client
        .post(format!("{}/workers/tasks/poll", server.v1_url()))
        .header("X-Tenant-Id", "device-tenant")
        .json(&json!({
            "handler_name": "device_file",
            "worker_id": Uuid::now_v7(),
            "capabilities": runtime_capabilities(advertised_runtime, "device_file", "norway")
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response.text().await.unwrap().contains("runtime_id"));
}

#[tokio::test]
async fn capability_poll_rejects_advertisement_without_requested_handler() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let runtime_id = Uuid::now_v7();

    let response = client
        .post(format!("{}/workers/tasks/poll", server.v1_url()))
        .header("X-Tenant-Id", "device-tenant")
        .json(&json!({
            "handler_name": "device_file",
            "worker_id": runtime_id,
            "capabilities": runtime_capabilities(runtime_id, "another_handler", "norway")
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response.text().await.unwrap().contains("handlers"));
}

#[tokio::test]
async fn capability_poll_rejects_expired_advertisement() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let runtime_id = Uuid::now_v7();
    let mut capabilities = runtime_capabilities(runtime_id, "device_file", "norway");
    capabilities["expires_at"] = json!((Utc::now() - chrono::Duration::seconds(1)).to_rfc3339());

    let response = client
        .post(format!("{}/workers/tasks/poll", server.v1_url()))
        .header("X-Tenant-Id", "device-tenant")
        .json(&json!({
            "handler_name": "device_file",
            "worker_id": runtime_id,
            "capabilities": capabilities
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response.text().await.unwrap().contains("expiry"));
}

#[tokio::test]
async fn leased_artifact_upload_is_tenant_scoped_and_idempotent() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "device-tenant";
    let instance = create_instance(&server, &client, tenant).await;
    let task_id = Uuid::now_v7();
    let worker_id = Uuid::now_v7().to_string();
    server
        .storage
        .create_worker_task(&WorkerTask {
            id: task_id,
            instance_id: InstanceId::from_uuid(instance),
            block_id: BlockId::new("device-file"),
            handler_name: "device_file".into(),
            queue_name: None,
            requirements: orch8_types::continuity::CapsuleRequirements::default(),
            params: json!({}),
            context: json!({}),
            attempt: 0,
            timeout_ms: None,
            state: WorkerTaskState::Claimed,
            worker_id: Some(worker_id.clone()),
            claimed_at: Some(Utc::now()),
            heartbeat_at: Some(Utc::now()),
            claim_epoch: 7,
            resume_checkpoint: None,
            checkpoint_seq: 0,
            completed_at: None,
            output: None,
            error_message: None,
            error_retryable: None,
            created_at: Utc::now(),
            effect_id: None,
            continuity_epoch: None,
            heartbeat_timeout_secs: None,
            wait_for_callback: false,
            lease_secs: None,
            carries_credentials: false,
            claimed_runtime_kind: None,
        })
        .await
        .unwrap();
    let upload_id = Uuid::now_v7();
    let url = format!(
        "{}/workers/tasks/{task_id}/artifacts/{upload_id}?worker_id={worker_id}&claim_epoch=7&file_name=private.txt",
        server.v1_url()
    );

    let upload = |bytes: &'static str, tenant: &'static str| {
        client
            .post(&url)
            .header("X-Tenant-Id", tenant)
            .header("Content-Type", "text/plain")
            .body(bytes)
            .send()
    };
    let response = upload("private bytes", tenant).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let first = response.json::<Value>().await.unwrap();
    assert_eq!(first["upload_id"], upload_id.to_string());
    assert_eq!(first["size"], 13);

    let response = upload("private bytes", tenant).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(
        response.json::<Value>().await.unwrap()["artifact"]["key"],
        first["artifact"]["key"]
    );

    let response = upload("changed", tenant).await.unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = upload("private bytes", "other-tenant").await.unwrap();
    assert!(matches!(
        response.status(),
        StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
    ));
}

#[tokio::test]
async fn artifact_upload_rejects_sha256_mismatch_without_storing_bytes() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "device-tenant";
    let worker_id = Uuid::now_v7().to_string();
    let task = seed_claimed_task(&server, &client, tenant, &worker_id, 3).await;
    let upload_id = Uuid::now_v7();

    let response = client
        .post(format!(
            "{}/workers/tasks/{}/artifacts/{upload_id}?worker_id={worker_id}&claim_epoch=3&sha256={}",
            server.v1_url(),
            task.id,
            "0".repeat(64)
        ))
        .header("X-Tenant-Id", tenant)
        .body("private bytes")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response.text().await.unwrap().contains("sha256 mismatch"));
    assert!(
        async {
            server
                .storage
                .resources()?
                .get_artifact(&format!("{}/{upload_id}", task.instance_id))
                .await
        }
        .await
        .unwrap()
        .is_none()
    );
}

#[tokio::test]
async fn artifact_upload_obeys_the_global_ten_mebibyte_limit() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "device-tenant";
    let worker_id = Uuid::now_v7().to_string();
    let task = seed_claimed_task(&server, &client, tenant, &worker_id, 3).await;
    let upload_id = Uuid::now_v7();

    let response = client
        .post(format!(
            "{}/workers/tasks/{}/artifacts/{upload_id}?worker_id={worker_id}&claim_epoch=3",
            server.v1_url(),
            task.id
        ))
        .header("X-Tenant-Id", tenant)
        .header(reqwest::header::EXPECT, "100-continue")
        .body(vec![0_u8; 10 * 1024 * 1024 + 1])
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(
        async {
            server
                .storage
                .resources()?
                .get_artifact(&format!("{}/{upload_id}", task.instance_id))
                .await
        }
        .await
        .unwrap()
        .is_none()
    );
}

#[tokio::test]
async fn artifact_upload_rejects_stale_claim_epoch_without_storing_bytes() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "device-tenant";
    let worker_id = Uuid::now_v7().to_string();
    let task = seed_claimed_task(&server, &client, tenant, &worker_id, 9).await;
    let upload_id = Uuid::now_v7();

    let response = client
        .post(format!(
            "{}/workers/tasks/{}/artifacts/{upload_id}?worker_id={worker_id}&claim_epoch=8",
            server.v1_url(),
            task.id
        ))
        .header("X-Tenant-Id", tenant)
        .body("private bytes")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(
        async {
            server
                .storage
                .resources()?
                .get_artifact(&format!("{}/{upload_id}", task.instance_id))
                .await
        }
        .await
        .unwrap()
        .is_none()
    );
    let attempts = server
        .storage
        .list_worker_task_attempt_events(task.id, 10)
        .await
        .unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].event.as_str(), "stale_mutation_rejected");
}

#[tokio::test]
async fn uploaded_receipt_can_complete_task_and_resume_server_workflow() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "device-tenant";
    let worker_id = Uuid::now_v7().to_string();
    let task = seed_claimed_task(&server, &client, tenant, &worker_id, 4).await;
    let upload_id = Uuid::now_v7();
    let upload = client
        .post(format!(
            "{}/workers/tasks/{}/artifacts/{upload_id}?worker_id={worker_id}&claim_epoch=4&file_name=private.txt",
            server.v1_url(),
            task.id
        ))
        .header("X-Tenant-Id", tenant)
        .header("Content-Type", "text/plain")
        .body("private bytes")
        .send()
        .await
        .unwrap();
    assert_eq!(upload.status(), StatusCode::CREATED);
    let receipt = upload.json::<Value>().await.unwrap();
    let output = json!({
        "artifact": receipt["artifact"].clone(),
        "sha256": receipt["sha256"].clone()
    });

    let response = client
        .post(format!(
            "{}/workers/tasks/{}/complete",
            server.v1_url(),
            task.id
        ))
        .header("X-Tenant-Id", tenant)
        .json(&json!({
            "worker_id": worker_id,
            "claim_epoch": 4,
            "output": output.clone()
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let completed = server
        .storage
        .get_worker_task(task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, WorkerTaskState::Completed);
    assert_eq!(completed.output, Some(output.clone()));
    let stored_output = server
        .storage
        .get_block_output(task.instance_id, &task.block_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_output.output, output);
}

#[tokio::test]
async fn worker_completion_is_fenced_on_continuity_ownership_epoch() {
    use orch8_types::continuity::{
        ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId,
    };
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "fence-tenant";
    let instance = create_instance(&server, &client, tenant).await;
    let execution = ContinuityExecution {
        continuity_id: ContinuityId::new(),
        tenant_id: TenantId::unchecked(tenant),
        current_instance_id: InstanceId::from_uuid(instance),
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: Utc::now(),
    };
    async {
        server
            .storage
            .continuity()?
            .create_continuity_execution(&execution)
            .await
    }
    .await
    .unwrap();
    let mut task = worker_task(
        instance,
        "fenced",
        CapsuleRequirements::default(),
        None,
        WorkerTaskState::Pending,
        None,
        0,
    );
    task.continuity_epoch = Some(0);
    server.storage.create_worker_task(&task).await.unwrap();

    let claimed = poll_tasks(
        client
            .post(format!("{}/workers/tasks/poll", server.v1_url()))
            .header("X-Tenant-Id", tenant)
            .json(&json!({"handler_name": "device_file", "worker_id": "w1"}))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(claimed.len(), 1);
    let epoch = claimed[0]["claim_epoch"].as_u64().unwrap();

    // A handoff advanced the owner epoch while the node was working.
    let mut moved = execution.clone();
    moved.epoch = ExecutionEpoch::from_u64(1);
    assert!(
        async {
            server
                .storage
                .continuity()?
                .cas_continuity_owner(
                    &execution.tenant_id,
                    execution.continuity_id,
                    execution.epoch,
                    execution.owner_runtime_id,
                    &moved,
                )
                .await
        }
        .await
        .unwrap()
    );
    for op in ["heartbeat", "complete", "fail"] {
        let response = client
            .post(format!(
                "{}/workers/tasks/{}/{op}",
                server.v1_url(),
                task.id
            ))
            .header("X-Tenant-Id", tenant)
            .json(&json!({
                "worker_id": "w1",
                "claim_epoch": epoch,
                "output": {"ok": true},
                "message": "boom"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT, "{op}");
    }
    let stored = server
        .storage
        .get_worker_task(task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.state,
        WorkerTaskState::Claimed,
        "stale result never landed"
    );
}

#[tokio::test]
async fn browser_claimant_receives_filtered_context_and_per_task_lease() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "browser-tenant";
    let instance = create_instance(&server, &client, tenant).await;
    let mut task = worker_task(
        instance,
        "page-read",
        CapsuleRequirements::default(),
        None,
        WorkerTaskState::Pending,
        None,
        0,
    );
    task.context = json!({
        "data": {"order": {"id": 7}, "api_token": "tok", "cred": "credentials://vault"},
        "config": {"stripe": "sk_live_x"},
        "audit": [{"event": "created"}],
        "runtime": {"current_step": "page-read"}
    });
    server.storage.create_worker_task(&task).await.unwrap();
    let runtime_id = Uuid::now_v7();
    let mut capabilities = runtime_capabilities(runtime_id, "device_file", "norway");
    capabilities["kind"] = json!("browser");

    let tasks = poll_tasks(
        client
            .post(format!("{}/workers/tasks/poll", server.v1_url()))
            .header("X-Tenant-Id", tenant)
            .json(&json!({
                "handler_name": "device_file",
                "worker_id": runtime_id,
                "capabilities": capabilities
            }))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(tasks.len(), 1);
    let context = &tasks[0]["context"];
    assert!(
        context.get("config").is_none(),
        "config never reaches a browser"
    );
    assert!(context.get("audit").is_none());
    assert!(context["data"].get("cred").is_none());
    assert_eq!(context["data"]["order"]["id"], 7);
    assert_ne!(
        context["data"]["api_token"], "tok",
        "secret-shaped keys redacted"
    );
    assert_eq!(tasks[0]["lease_secs"], 30, "browser lease");
    assert_eq!(tasks[0]["claimed_runtime_kind"], "browser");

    // The stored row keeps the full context for any later non-browser claim.
    let stored = server
        .storage
        .get_worker_task(task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.context["config"]["stripe"], "sk_live_x");
}

#[tokio::test]
async fn release_endpoint_gives_the_task_back_and_fences_stale_callers() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "release-tenant";
    let task = seed_claimed_task(&server, &client, tenant, "tab-1", 3).await;
    let url = format!("{}/workers/tasks/{}/release", server.v1_url(), task.id);

    let wrong = client
        .post(&url)
        .header("X-Tenant-Id", tenant)
        .json(&json!({"worker_id": "tab-1", "claim_epoch": 2, "started": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        wrong.status(),
        StatusCode::CONFLICT,
        "stale claim is 409, not 404"
    );

    let released = client
        .post(&url)
        .header("X-Tenant-Id", tenant)
        .json(&json!({"worker_id": "tab-1", "claim_epoch": 3, "started": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(released.status(), StatusCode::NO_CONTENT);
    let stored = server
        .storage
        .get_worker_task(task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, WorkerTaskState::Pending);
    assert!(stored.worker_id.is_none());

    let again = client
        .post(&url)
        .header("X-Tenant-Id", tenant)
        .json(&json!({"worker_id": "tab-1", "claim_epoch": 3, "started": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(again.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn repeated_fail_by_the_same_lease_is_idempotent() {
    let server = spawn_test_server_with_artifacts().await;
    let client = Client::new();
    let tenant = "idempotent-tenant";
    let task = seed_claimed_task(&server, &client, tenant, "phone-1", 1).await;
    let url = format!("{}/workers/tasks/{}/fail", server.v1_url(), task.id);
    let body = json!({"worker_id": "phone-1", "claim_epoch": 1, "message": "no camera"});
    for _ in 0..2 {
        let response = client
            .post(&url)
            .header("X-Tenant-Id", tenant)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    server.storage.delete_worker_task(task.id).await.unwrap();
    server
        .storage
        .update_instance_state(
            task.instance_id,
            orch8_types::instance::InstanceState::Cancelled,
            None,
        )
        .await
        .unwrap();
    orch8_storage::testing::fixtures::acknowledge_terminal_policies(server.storage.as_ref()).await;
    assert_eq!(
        async {
            server
                .storage
                .resources()?
                .purge_terminal_instances(&[task.instance_id])
                .await
        }
        .await
        .unwrap(),
        1
    );
    let replay =
        json!({"worker_id":"phone-1","claim_epoch":1,"message":"changed report","retryable":true});
    assert_eq!(
        client
            .post(&url)
            .header("X-Tenant-Id", tenant)
            .json(&replay)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    for (scope, worker, epoch) in [
        (tenant, "other-worker", 1),
        (tenant, "phone-1", 2),
        ("other-tenant", "phone-1", 1),
    ] {
        let response = client
            .post(&url)
            .header("X-Tenant-Id", scope)
            .json(&json!({"worker_id":worker,"claim_epoch":epoch,"message":"changed"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    let report = server
        .storage
        .get_worker_resolution_outcome(
            Some(&TenantId::unchecked(tenant)),
            task.id,
            Some(&orch8_types::worker::WorkerClaim::new("phone-1", 1)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.reason, json!("no camera"));
    assert!(!report.retryable);
}
