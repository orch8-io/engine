//! Comprehensive integration tests for `StorageBackend` via `SQLite` in-memory.
//!
//! Tests complex scenarios, multi-domain interactions, and edge cases
//! that unit tests inside individual modules don't cover.

use chrono::{Duration, Utc};
use orch8_storage::OptionalCapabilities as _;
use serde_json::json;
use uuid::Uuid;

use orch8_storage::sqlite::SqliteStorage;
use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder};
use orch8_storage::{
    AdminStore, ExecutionTreeStore, InstanceStore, OutputStore, SchedulingStore, SequenceStore,
    SignalStore, WorkerStore,
};
use orch8_types::audit::AuditLogEntry;
use orch8_types::checkpoint::Checkpoint;
use orch8_types::cluster::{ClusterNode, NodeStatus};
use orch8_types::context::{AuditEntry, ExecutionContext, RuntimeContext};
use orch8_types::continuity::{
    CapsuleRequirements, RuntimeCapabilities, RuntimeConnectivity, RuntimeId, RuntimeKind,
    RuntimeTrustLevel,
};
use orch8_types::cron::CronSchedule;
use orch8_types::error::StorageError;
use orch8_types::execution::{BlockType, ExecutionNode, NodeState};
use orch8_types::filter::{InstanceFilter, Pagination};
use orch8_types::ids::*;
use orch8_types::instance::{InstanceState, Priority, TaskInstance};
use orch8_types::output::BlockOutput;
use orch8_types::pool::{PoolResource, ResourcePool, RotationStrategy};
use orch8_types::queue_dispatch::{DispatchMode, QueueDispatchConfig};
use orch8_types::rate_limit::RateLimit;
use orch8_types::rate_limit::RateLimitCheck;
use orch8_types::sequence::SequenceDefinition;
use orch8_types::session::{Session, SessionState};
use orch8_types::signal::{Signal, SignalType};
use orch8_types::worker::{WorkerClaim, WorkerTask, WorkerTaskState};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async fn store() -> SqliteStorage {
    SqliteStorage::in_memory().await.unwrap()
}

#[tokio::test]
async fn legacy_plugin_table_upgrades_to_tenant_aliases() {
    use sqlx::Connection as _;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legacy-plugins.db");
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let mut legacy = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    sqlx::raw_sql(r"
        CREATE TABLE plugins (name TEXT PRIMARY KEY, plugin_type TEXT NOT NULL DEFAULT 'wasm',
            source TEXT NOT NULL, tenant_id TEXT NOT NULL DEFAULT '', enabled INTEGER NOT NULL DEFAULT 1,
            config TEXT NOT NULL DEFAULT '{}', description TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
        INSERT INTO plugins (name, source, tenant_id, description, created_at, updated_at)
            VALUES ('score', '/old.wasm', 'north', 'kept', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
    ").execute(&mut legacy).await.unwrap();
    legacy.close().await.unwrap();

    let target = path.to_str().unwrap();
    let storage = SqliteStorage::file_path(target).await.unwrap();
    let north = TenantId::new("north").unwrap();
    let south = TenantId::new("south").unwrap();
    let original = storage
        .get_plugin(Some(&north), "score")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.description.as_deref(), Some("kept"));
    let mut second = original.clone();
    second.tenant_id = south.as_str().into();
    second.source = "/south.wasm".into();
    storage.create_plugin(&second).await.unwrap();
    assert!(matches!(
        storage.get_plugin(None, "score").await,
        Err(StorageError::Conflict(_))
    ));
    let mut shared = original;
    shared.tenant_id.clear();
    shared.source = "/shared.wasm".into();
    storage.create_plugin(&shared).await.unwrap();
    let listed = storage.list_plugins(Some(&north)).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].source, "/old.wasm");
    storage
        .delete_plugin_exact(north.as_str(), "score")
        .await
        .unwrap();
    storage.close().await;

    let reopened = SqliteStorage::file_path(target).await.unwrap();
    assert_eq!(
        reopened
            .get_plugin(Some(&north), "score")
            .await
            .unwrap()
            .unwrap()
            .source,
        "/shared.wasm"
    );
    assert_eq!(
        reopened
            .get_plugin(Some(&south), "score")
            .await
            .unwrap()
            .unwrap()
            .source,
        "/south.wasm"
    );
}

#[tokio::test]
async fn queue_dispatch_preserve_secret_uses_current_row_atomically() {
    let s = store().await;
    let created_at = Utc::now() - Duration::seconds(10);
    let mut config = QueueDispatchConfig {
        tenant_id: "tenant-a".into(),
        queue_name: "jobs".into(),
        mode: DispatchMode::Push,
        push_url: Some("https://example.invalid/first".into()),
        secret: Some("first".into()),
        created_at,
        updated_at: created_at,
    };
    s.upsert_queue_dispatch(&config).await.unwrap();

    // Construct the secret-preserving write before another writer rotates the
    // secret. It must retain the secret that is current at commit time.
    let mut stale_update = config.clone();
    stale_update.secret = None;
    stale_update.push_url = Some("https://example.invalid/second".into());
    stale_update.updated_at = Utc::now();
    config.secret = Some("rotated".into());
    s.upsert_queue_dispatch(&config).await.unwrap();

    let returned = s.set_queue_dispatch(&stale_update, true).await.unwrap();
    assert_eq!(returned.secret.as_deref(), Some("rotated"));
    assert_eq!(returned.created_at, created_at);
    assert_eq!(
        returned.push_url.as_deref(),
        Some("https://example.invalid/second")
    );
    assert_eq!(
        s.get_queue_dispatch("tenant-a", "jobs")
            .await
            .unwrap()
            .unwrap()
            .secret
            .as_deref(),
        Some("rotated")
    );

    let cleared = s.set_queue_dispatch(&stale_update, false).await.unwrap();
    assert!(cleared.secret.is_none());
    assert_eq!(cleared.created_at, created_at);
}

/// Create the parent `task_instances` row so the `externalized_state.instance_id`
/// FK (`ON DELETE CASCADE`) is satisfied. Tests that exercise `externalized_state`
/// directly (without going through `create_instance`) must seed the parent first
/// now that `SQLite` has FK enforcement enabled.
async fn seed_instance(s: &SqliteStorage, inst_id: InstanceId) {
    let mut inst = make_instance("test", SequenceId::new());
    inst.id = inst_id;
    s.create_instance(&inst).await.unwrap();
}

fn make_sequence(tenant: &str) -> SequenceDefinition {
    SequenceBuilder::new(tenant)
        .name("seq")
        .step("s1", "noop")
        .build()
}

fn distributed_runtime(now: chrono::DateTime<Utc>, region: &str) -> RuntimeCapabilities {
    RuntimeCapabilities {
        delegation_protocol: None,
        runtime_id: RuntimeId::new(),
        kind: RuntimeKind::Desktop,
        trust: RuntimeTrustLevel::Registered,
        handlers: vec!["render".into()],
        plugins: vec!["chrome".into()],
        credentials: Vec::new(),
        regions: vec![region.into()],
        hardware: vec!["cuda".into()],
        offline_capable: false,
        connectivity: Some(RuntimeConnectivity::Ethernet),
        battery_percent: None,
        estimated_cost_microunits: None,
        estimated_latency_ms: None,
        draining: false,
        capsule_signing_public_key: None,
        labels: std::collections::BTreeMap::new(),
        observed_at: now,
        expires_at: now + Duration::minutes(4),
    }
}

fn distributed_task(
    instance_id: InstanceId,
    block_id: impl Into<String>,
    region: &str,
    queue_name: Option<&str>,
    created_at: chrono::DateTime<Utc>,
) -> WorkerTask {
    WorkerTask {
        id: Uuid::now_v7(),
        instance_id,
        block_id: BlockId::new(block_id.into()),
        handler_name: "render".into(),
        queue_name: queue_name.map(String::from),
        requirements: CapsuleRequirements {
            handlers: vec!["render".into()],
            plugins: vec!["chrome".into()],
            regions: vec![region.into()],
            hardware: vec!["cuda".into()],
            ..Default::default()
        },
        params: json!({"input": "report"}),
        context: json!({}),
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
    }
}

fn make_instance(tenant: &str, seq_id: SequenceId) -> TaskInstance {
    InstanceBuilder::new(tenant, "default", seq_id)
        .due_at(Utc::now() - Duration::seconds(10))
        .build()
}

fn make_instance_in_state(tenant: &str, state: InstanceState) -> TaskInstance {
    let mut inst = make_instance(tenant, SequenceId::new());
    inst.state = state;
    inst
}

// ===========================================================================
// Execution Tree
// ===========================================================================

#[tokio::test]
async fn execution_tree_crud() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;
    let root_id = ExecutionNodeId::new();
    let child_id = ExecutionNodeId::new();

    let root = ExecutionNode {
        id: root_id,
        instance_id: inst_id,
        block_id: BlockId::new("root"),
        parent_id: None,
        block_type: BlockType::Parallel,
        branch_index: None,
        state: NodeState::Pending,
        started_at: None,
        completed_at: None,
    };
    let child = ExecutionNode {
        id: child_id,
        instance_id: inst_id,
        block_id: BlockId::new("child_step"),
        parent_id: Some(root_id),
        block_type: BlockType::Step,
        branch_index: Some(0),
        state: NodeState::Pending,
        started_at: None,
        completed_at: None,
    };

    s.create_execution_node(&root).await.unwrap();
    s.create_execution_node(&child).await.unwrap();

    // Get full tree.
    let tree = s.get_execution_tree(inst_id).await.unwrap();
    assert_eq!(tree.len(), 2);

    // Get children of root.
    let children = s.get_children(root_id).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].block_id.as_str(), "child_step");

    // Update node state.
    s.update_node_state(child_id, NodeState::Running)
        .await
        .unwrap();
    let tree2 = s.get_execution_tree(inst_id).await.unwrap();
    let updated_child = tree2.iter().find(|n| n.id == child_id).unwrap();
    assert_eq!(updated_child.state, NodeState::Running);
}

#[tokio::test]
async fn execution_tree_batch_create() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let nodes: Vec<ExecutionNode> = (0..5)
        .map(|i| ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id: inst_id,
            block_id: BlockId::new(format!("step_{i}")),
            parent_id: None,
            block_type: BlockType::Step,
            branch_index: Some(i),
            state: NodeState::Pending,
            started_at: None,
            completed_at: None,
        })
        .collect();

    s.create_execution_nodes_batch(&nodes).await.unwrap();
    let tree = s.get_execution_tree(inst_id).await.unwrap();
    assert_eq!(tree.len(), 5);
}

// ===========================================================================
// Signals
// ===========================================================================

#[tokio::test]
async fn signal_lifecycle() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let sig = Signal {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        signal_type: SignalType::Pause,
        payload: json!({"reason": "maintenance"}),
        delivered: false,
        created_at: Utc::now(),
        delivered_at: None,
    };
    s.enqueue_signal(&sig).await.unwrap();

    // Pending signals should include it.
    let pending = s.get_pending_signals(inst_id).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].signal_type, SignalType::Pause);

    // Mark delivered.
    s.mark_signal_delivered(sig.id).await.unwrap();
    let pending2 = s.get_pending_signals(inst_id).await.unwrap();
    assert_eq!(pending2.len(), 0);
}

#[tokio::test]
async fn signal_batch_operations() {
    let s = store().await;
    let inst1 = InstanceId::new();
    let inst2 = InstanceId::new();
    seed_instance(&s, inst1).await;
    seed_instance(&s, inst2).await;

    let sig1 = Signal {
        id: Uuid::now_v7(),
        instance_id: inst1,
        signal_type: SignalType::Cancel,
        payload: json!(null),
        delivered: false,
        created_at: Utc::now(),
        delivered_at: None,
    };
    let sig2 = Signal {
        id: Uuid::now_v7(),
        instance_id: inst2,
        signal_type: SignalType::Resume,
        payload: json!(null),
        delivered: false,
        created_at: Utc::now(),
        delivered_at: None,
    };
    let sig3 = Signal {
        id: Uuid::now_v7(),
        instance_id: inst1,
        signal_type: SignalType::Custom("wake".into()),
        payload: json!({"key": "val"}),
        delivered: false,
        created_at: Utc::now(),
        delivered_at: None,
    };
    s.enqueue_signal(&sig1).await.unwrap();
    s.enqueue_signal(&sig2).await.unwrap();
    s.enqueue_signal(&sig3).await.unwrap();

    // Batch fetch.
    let batch = s.get_pending_signals_batch(&[inst1, inst2]).await.unwrap();
    assert_eq!(batch.get(&inst1).map_or(0, Vec::len), 2);
    assert_eq!(batch.get(&inst2).map_or(0, Vec::len), 1);

    // Batch mark delivered.
    s.mark_signals_delivered(&[sig1.id, sig2.id, sig3.id])
        .await
        .unwrap();
    let remaining = s.get_pending_signals(inst1).await.unwrap();
    assert_eq!(remaining.len(), 0);
}

#[tokio::test]
async fn signal_batches_chunk_large_id_lists_without_duplicate_delivery() {
    let s = store().await;
    let first = InstanceId::new();
    let last = InstanceId::new();
    seed_instance(&s, first).await;
    seed_instance(&s, last).await;
    let make_signal = |instance_id| Signal {
        id: Uuid::now_v7(),
        instance_id,
        signal_type: SignalType::Resume,
        payload: json!(null),
        delivered: false,
        created_at: Utc::now(),
        delivered_at: None,
    };
    let first_signal = make_signal(first);
    let last_signal = make_signal(last);
    s.enqueue_signal(&first_signal).await.unwrap();
    s.enqueue_signal(&last_signal).await.unwrap();

    let mut instance_ids = Vec::with_capacity(33_003);
    instance_ids.push(first);
    instance_ids
        .extend((1..=33_000_u128).map(|value| InstanceId::from_uuid(Uuid::from_u128(value))));
    instance_ids.extend([first, last]);
    let pending = s.get_pending_signals_batch(&instance_ids).await.unwrap();
    assert_eq!(pending.len(), 33_002);
    assert_eq!(pending[&first].len(), 1);
    assert_eq!(pending[&last].len(), 1);

    let mut signal_ids = Vec::with_capacity(33_003);
    signal_ids.push(first_signal.id);
    signal_ids.extend((1..=33_000_u128).map(Uuid::from_u128));
    signal_ids.extend([last_signal.id, first_signal.id]);
    s.mark_signals_delivered(&signal_ids).await.unwrap();
    assert!(s.get_pending_signals(first).await.unwrap().is_empty());
    assert!(s.get_pending_signals(last).await.unwrap().is_empty());
}

// Fix #8: mark_signals_delivered uses a single batched query, not N individual ones.
// This test verifies the batch path works correctly for various sizes.
#[tokio::test]
async fn mark_signals_delivered_batch_various_sizes() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;

    // 0 signals — should be a no-op
    s.mark_signals_delivered(&[]).await.unwrap();

    // 1 signal
    let sig1 = Signal {
        id: Uuid::now_v7(),
        instance_id: inst,
        signal_type: SignalType::Pause,
        payload: json!(null),
        delivered: false,
        created_at: Utc::now(),
        delivered_at: None,
    };
    s.enqueue_signal(&sig1).await.unwrap();
    s.mark_signals_delivered(&[sig1.id]).await.unwrap();
    assert_eq!(s.get_pending_signals(inst).await.unwrap().len(), 0);

    // 5 signals at once
    let mut ids = Vec::new();
    for _ in 0..5 {
        let sig = Signal {
            id: Uuid::now_v7(),
            instance_id: inst,
            signal_type: SignalType::Custom("tick".into()),
            payload: json!(null),
            delivered: false,
            created_at: Utc::now(),
            delivered_at: None,
        };
        s.enqueue_signal(&sig).await.unwrap();
        ids.push(sig.id);
    }
    assert_eq!(s.get_pending_signals(inst).await.unwrap().len(), 5);
    s.mark_signals_delivered(&ids).await.unwrap();
    assert_eq!(s.get_pending_signals(inst).await.unwrap().len(), 0);
}

// Fix #3: idempotency_key should be unique per-tenant, not globally.
// Two different tenants can use the same idempotency key.
#[tokio::test]
async fn idempotency_key_unique_per_tenant_not_global() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();
    let seq2 = make_sequence("t2");
    s.create_sequence(&seq2).await.unwrap();

    let mut inst_a = make_instance("t1", seq.id);
    inst_a.idempotency_key = Some("order-123".into());
    s.create_instance(&inst_a).await.unwrap();

    // Same idempotency key in a different tenant should succeed.
    let mut inst_b = make_instance("t2", seq2.id);
    inst_b.idempotency_key = Some("order-123".into());
    s.create_instance(&inst_b).await.unwrap();

    // Same idempotency key in the SAME tenant should fail (or dedupe).
    let mut inst_c = make_instance("t1", seq.id);
    inst_c.idempotency_key = Some("order-123".into());
    let result = s.create_instance(&inst_c).await;
    assert!(result.is_err(), "same tenant + same key should conflict");
}

// ===========================================================================
// Worker Tasks
// ===========================================================================

#[tokio::test]
async fn worker_task_full_lifecycle() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step_1"),
        handler_name: "http_request".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({"url": "https://example.com"}),
        context: json!({}),
        attempt: 1,
        timeout_ms: Some(30_000),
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task).await.unwrap();

    // Claim.
    let claimed = s
        .claim_worker_tasks("http_request", "worker-1", 10)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, task.id);
    assert_eq!(claimed[0].claim_epoch, 1);

    // Should not be claimable again.
    let claimed2 = s
        .claim_worker_tasks("http_request", "worker-2", 10)
        .await
        .unwrap();
    assert_eq!(claimed2.len(), 0);

    // Heartbeat.
    let hb = s
        .heartbeat_worker_task(task.id, &WorkerClaim::new("worker-1", 1))
        .await
        .unwrap();
    assert!(hb);

    // Heartbeat from wrong worker fails.
    let hb_wrong = s
        .heartbeat_worker_task(task.id, &WorkerClaim::new("worker-X", 1))
        .await
        .unwrap();
    assert!(!hb_wrong);

    // Complete.
    let ok = s
        .complete_worker_task(
            task.id,
            &WorkerClaim::new("worker-1", 1),
            &json!({"status": 200}),
        )
        .await
        .unwrap();
    assert!(ok);

    // Verify completed.
    let fetched = s.get_worker_task(task.id).await.unwrap().unwrap();
    assert_eq!(fetched.state, WorkerTaskState::Completed);
    assert_eq!(fetched.output.unwrap()["status"], 200);
    let evidence = s
        .list_worker_task_attempt_events(task.id, 10)
        .await
        .unwrap();
    assert_eq!(
        evidence
            .iter()
            .map(|event| event.event.as_str())
            .collect::<Vec<_>>(),
        ["claimed", "completed"]
    );
}

#[tokio::test]
async fn constrained_worker_task_is_claimed_only_by_matching_runtime() {
    let s = store().await;
    let instance_id = InstanceId::new();
    seed_instance(&s, instance_id).await;
    let now = Utc::now();
    let task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id,
        block_id: BlockId::new("gpu_render"),
        handler_name: "render".into(),
        queue_name: None,
        requirements: CapsuleRequirements {
            handlers: vec!["render".into()],
            plugins: vec!["chrome".into()],
            regions: vec!["norway".into()],
            hardware: vec!["cuda".into()],
            ..Default::default()
        },
        params: json!({"input": "report"}),
        context: json!({}),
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
        created_at: now,
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task).await.unwrap();
    assert!(
        s.claim_worker_tasks("render", "legacy", 1)
            .await
            .unwrap()
            .is_empty()
    );

    let mut runtime = RuntimeCapabilities {
        delegation_protocol: None,
        runtime_id: RuntimeId::new(),
        kind: RuntimeKind::Desktop,
        trust: RuntimeTrustLevel::Registered,
        handlers: vec!["render".into()],
        plugins: vec!["chrome".into()],
        credentials: Vec::new(),
        regions: vec!["sweden".into()],
        hardware: vec!["cuda".into()],
        offline_capable: false,
        connectivity: Some(RuntimeConnectivity::Ethernet),
        battery_percent: None,
        estimated_cost_microunits: None,
        estimated_latency_ms: None,
        draining: false,
        capsule_signing_public_key: None,
        labels: std::collections::BTreeMap::new(),
        observed_at: now,
        expires_at: now + Duration::minutes(4),
    };
    assert!(
        s.claim_worker_tasks_matching("render", "wrong-region", None, None, &runtime, 1)
            .await
            .unwrap()
            .is_empty()
    );
    runtime.regions = vec!["norway".into()];
    let claimed = s
        .claim_worker_tasks_matching("render", "gpu-no", None, None, &runtime, 1)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, task.id);
}

#[tokio::test]
async fn capability_claim_respects_queue_inside_atomic_claim() {
    let s = store().await;
    let instance_id = InstanceId::new();
    seed_instance(&s, instance_id).await;
    let now = Utc::now();
    let priority = distributed_task(instance_id, "priority", "norway", Some("gpu"), now);
    let default = distributed_task(
        instance_id,
        "default",
        "norway",
        Some("default"),
        now + Duration::microseconds(1),
    );
    s.create_worker_task(&priority).await.unwrap();
    s.create_worker_task(&default).await.unwrap();

    let claimed = s
        .claim_worker_tasks_matching(
            "render",
            "gpu-worker",
            None,
            Some("gpu"),
            &distributed_runtime(now, "norway"),
            10,
        )
        .await
        .unwrap();

    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, priority.id);
    assert_eq!(
        s.get_worker_task(default.id).await.unwrap().unwrap().state,
        WorkerTaskState::Pending
    );
}

#[tokio::test]
async fn capability_claim_enforces_tenant_inside_atomic_claim() {
    let s = store().await;
    let now = Utc::now();
    let tenant_a = make_instance("tenant-a", SequenceId::new());
    let tenant_b = make_instance("tenant-b", SequenceId::new());
    s.create_instance(&tenant_a).await.unwrap();
    s.create_instance(&tenant_b).await.unwrap();
    let task_a = distributed_task(tenant_a.id, "a", "norway", None, now);
    let task_b = distributed_task(
        tenant_b.id,
        "b",
        "norway",
        None,
        now + Duration::microseconds(1),
    );
    s.create_worker_task(&task_a).await.unwrap();
    s.create_worker_task(&task_b).await.unwrap();

    let claimed = s
        .claim_worker_tasks_matching(
            "render",
            "tenant-a-worker",
            Some(&TenantId::unchecked("tenant-a")),
            None,
            &distributed_runtime(now, "norway"),
            10,
        )
        .await
        .unwrap();

    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, task_a.id);
    assert_eq!(
        s.get_worker_task(task_b.id).await.unwrap().unwrap().state,
        WorkerTaskState::Pending
    );
}

#[tokio::test]
async fn worker_claim_and_reap_roll_back_when_attempt_evidence_fails() {
    for mode in 0..4 {
        let s = store().await;
        let instance = make_instance("test", SequenceId::new());
        s.create_instance(&instance).await.unwrap();
        let now = Utc::now();
        let mut task = distributed_task(instance.id, "work", "norway", None, now);
        task.requirements = CapsuleRequirements::default();
        if mode == 3 {
            task.state = WorkerTaskState::Claimed;
            task.worker_id = Some("old-worker".into());
            task.claim_epoch = 1;
            task.heartbeat_at = Some(now - Duration::hours(1));
        }
        s.create_worker_task(&task).await.unwrap();
        sqlx::query(
            "CREATE TRIGGER fail_attempt_evidence BEFORE INSERT ON worker_task_attempt_events
             BEGIN SELECT RAISE(ABORT, 'injected evidence persistence failure'); END",
        )
        .execute(s.pool())
        .await
        .unwrap();

        let result = match mode {
            0 => s
                .claim_worker_tasks("render", "worker", 1)
                .await
                .map(|_| ()),
            1 => s
                .claim_worker_tasks_for_tenant("render", "worker", &instance.tenant_id, 1)
                .await
                .map(|_| ()),
            2 => s
                .claim_worker_tasks_matching(
                    "render",
                    "worker",
                    None,
                    None,
                    &distributed_runtime(now, "norway"),
                    1,
                )
                .await
                .map(|_| ()),
            _ => s
                .reap_stale_worker_tasks(std::time::Duration::from_secs(60))
                .await
                .map(|_| ()),
        };
        assert!(
            result.is_err(),
            "mode {mode} must report the evidence failure"
        );
        let stored = s.get_worker_task(task.id).await.unwrap().unwrap();
        assert_eq!(stored.state, task.state, "mode {mode}");
        assert_eq!(stored.worker_id, task.worker_id, "mode {mode}");
        assert_eq!(stored.claim_epoch, task.claim_epoch, "mode {mode}");
        assert!(
            s.list_worker_task_attempt_events(task.id, 10)
                .await
                .unwrap()
                .is_empty()
        );

        sqlx::query("DROP TRIGGER fail_attempt_evidence")
            .execute(s.pool())
            .await
            .unwrap();
        // A subsequent transaction on the same in-memory pool must remain usable.
        if mode == 3 {
            assert_eq!(
                s.reap_stale_worker_tasks(std::time::Duration::from_secs(60))
                    .await
                    .unwrap(),
                1
            );
        } else {
            assert_eq!(
                s.claim_worker_tasks("render", "worker", 1)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }
        assert_eq!(
            s.list_worker_task_attempt_events(task.id, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn capability_claim_scans_past_more_than_one_page_of_incompatible_tasks() {
    let s = store().await;
    let instance_id = InstanceId::new();
    seed_instance(&s, instance_id).await;
    let now = Utc::now();
    for index in 0..257 {
        let task = distributed_task(
            instance_id,
            format!("incompatible-{index}"),
            "sweden",
            None,
            now + Duration::microseconds(i64::from(index)),
        );
        s.create_worker_task(&task).await.unwrap();
    }
    let compatible = distributed_task(
        instance_id,
        "compatible",
        "norway",
        None,
        now + Duration::microseconds(258),
    );
    s.create_worker_task(&compatible).await.unwrap();

    let claimed = s
        .claim_worker_tasks_matching(
            "render",
            "norway-worker",
            None,
            None,
            &distributed_runtime(now, "norway"),
            1,
        )
        .await
        .unwrap();

    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, compatible.id);
}

#[tokio::test]
async fn worker_activity_checkpoint_survives_lease_recovery() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;
    let task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("resumable"),
        handler_name: "long_activity".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task).await.unwrap();
    s.claim_worker_tasks("long_activity", "worker-1", 1)
        .await
        .unwrap();

    assert_eq!(
        s.checkpoint_worker_task(
            task.id,
            &WorkerClaim::new("worker-1", 1),
            0,
            &json!({"offset": 42})
        )
        .await
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        s.checkpoint_worker_task(
            task.id,
            &WorkerClaim::new("worker-1", 1),
            0,
            &json!({"offset": 99})
        )
        .await
        .unwrap(),
        None,
        "stale checkpoint sequence must not overwrite newer progress"
    );

    s.reap_stale_worker_tasks(std::time::Duration::ZERO)
        .await
        .unwrap();
    let resumed = s
        .claim_worker_tasks("long_activity", "worker-2", 1)
        .await
        .unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].claim_epoch, 2);
    assert_eq!(resumed[0].resume_checkpoint, Some(json!({"offset": 42})));
    assert_eq!(resumed[0].checkpoint_seq, 1);
    assert_eq!(
        s.checkpoint_worker_task(
            task.id,
            &WorkerClaim::new("worker-1", 1),
            1,
            &json!({"offset": 50})
        )
        .await
        .unwrap(),
        None,
        "previous lease owner must not advance progress"
    );
    assert_eq!(
        s.checkpoint_worker_task(
            task.id,
            &WorkerClaim::new("worker-2", 2),
            1,
            &json!({"offset": 50})
        )
        .await
        .unwrap(),
        Some(2)
    );
}

#[tokio::test]
async fn worker_task_fail_and_cancel() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step_fail"),
        handler_name: "flaky_handler".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task).await.unwrap();

    // Claim then fail.
    s.claim_worker_tasks("flaky_handler", "w1", 1)
        .await
        .unwrap();
    let failed = s
        .fail_worker_task(
            task.id,
            &WorkerClaim::new("w1", 1),
            "timeout exceeded",
            true,
        )
        .await
        .unwrap();
    assert!(failed);

    let fetched = s.get_worker_task(task.id).await.unwrap().unwrap();
    assert_eq!(fetched.state, WorkerTaskState::Failed);
    assert_eq!(fetched.error_message.as_deref(), Some("timeout exceeded"));

    // Create another task and cancel by block.
    let task2 = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step_cancel"),
        handler_name: "slow".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task2).await.unwrap();
    let cancelled = s
        .cancel_worker_tasks_for_block(inst_id.into_uuid(), "step_cancel")
        .await
        .unwrap();
    assert_eq!(cancelled, 1);
    assert!(s.get_worker_task(task2.id).await.unwrap().is_none());
    let cancellation_evidence = s
        .list_worker_task_attempt_events(task2.id, 10)
        .await
        .unwrap();
    assert_eq!(cancellation_evidence.len(), 1);
    assert_eq!(cancellation_evidence[0].event.as_str(), "cancelled");
    assert_eq!(cancellation_evidence[0].claim_epoch, 0);
    assert_eq!(cancellation_evidence[0].worker_id, None);
}

/// Regression: `cancel_worker_tasks_for_block` must DELETE rows regardless of
/// state (including `completed`). The ForEach/Loop iteration-reset path relies
/// on this to purge the previous iteration's completed row so the next
/// iteration's INSERT isn't silently dropped by the
/// `UNIQUE(instance_id, block_id)` constraint (with `ON CONFLICT DO NOTHING`).
///
/// Prior behavior filtered `state IN ('pending', 'claimed')`, which left
/// `completed` rows in place and caused `ForEach` iterations past the first to
/// never dispatch to external workers.
#[tokio::test]
async fn cancel_worker_tasks_for_block_deletes_completed_rows() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Simulate iteration 0: task created, claimed, completed.
    let iter0 = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("loop_body"),
        handler_name: "external_handler".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&iter0).await.unwrap();
    s.claim_worker_tasks("external_handler", "w1", 1)
        .await
        .unwrap();
    let ok = s
        .complete_worker_task(iter0.id, &WorkerClaim::new("w1", 1), &json!({"ok": true}))
        .await
        .unwrap();
    assert!(ok);

    // Reset for next iteration: must delete the completed row.
    let deleted = s
        .cancel_worker_tasks_for_block(inst_id.into_uuid(), "loop_body")
        .await
        .unwrap();
    assert_eq!(
        deleted, 1,
        "completed rows must be deleted by cancel_worker_tasks_for_block"
    );

    // Iteration 1 INSERT must now succeed (UNIQUE constraint no longer holds).
    let iter1 = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("loop_body"),
        handler_name: "external_handler".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&iter1).await.unwrap();

    // Verify iter1 is the current row by claiming and checking the id.
    let claimed = s
        .claim_worker_tasks("external_handler", "w2", 1)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1, "iter1 row must be claimable");
    assert_eq!(claimed[0].id, iter1.id, "claimed task should be iter1");
}

/// Regression: `cancel_worker_tasks_for_block` must also delete rows in
/// `failed` state. Race cancellation and `ForEach` reset both rely on a clean
/// slate regardless of terminal state.
#[tokio::test]
async fn cancel_worker_tasks_for_block_deletes_failed_rows() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("race_branch"),
        handler_name: "external_handler".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task).await.unwrap();
    s.claim_worker_tasks("external_handler", "w1", 1)
        .await
        .unwrap();
    let failed = s
        .fail_worker_task(task.id, &WorkerClaim::new("w1", 1), "boom", false)
        .await
        .unwrap();
    assert!(failed);

    let deleted = s
        .cancel_worker_tasks_for_block(inst_id.into_uuid(), "race_branch")
        .await
        .unwrap();
    assert_eq!(
        deleted, 1,
        "failed rows must be deleted by cancel_worker_tasks_for_block"
    );

    // Subsequent INSERT for same (instance_id, block_id) must succeed.
    let task2 = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("race_branch"),
        handler_name: "external_handler".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task2).await.unwrap();
    let fetched = s.get_worker_task(task2.id).await.unwrap();
    assert!(
        fetched.is_some(),
        "new task for same block must be insertable after cancel"
    );
}

/// `cancel_worker_tasks_for_block` on a block with no matching rows must
/// return 0 without error. The `ForEach` / `Loop` reset path calls this for
/// every descendant, including composite descendants that never had
/// `worker_tasks` rows — those calls must be no-ops.
#[tokio::test]
async fn cancel_worker_tasks_for_block_noop_on_missing() {
    let s = store().await;
    let inst_id = InstanceId::new();

    let deleted = s
        .cancel_worker_tasks_for_block(inst_id.into_uuid(), "never_existed")
        .await
        .unwrap();
    assert_eq!(deleted, 0);
}

#[tokio::test]
async fn worker_task_queue_routing() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("q_step"),
        handler_name: "email_send".into(),
        queue_name: Some("priority_queue".into()),
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&task).await.unwrap();

    // Claiming from wrong queue returns nothing.
    let empty = s
        .claim_worker_tasks_from_queue("other_queue", "email_send", "w1", 10)
        .await
        .unwrap();
    assert_eq!(empty.len(), 0);

    // Claiming from correct queue works.
    let claimed = s
        .claim_worker_tasks_from_queue("priority_queue", "email_send", "w1", 10)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].claim_epoch, 1);
    let evidence = s
        .list_worker_task_attempt_events(task.id, 10)
        .await
        .unwrap();
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].event.as_str(), "claimed");
    assert_eq!(evidence[0].worker_id.as_deref(), Some("w1"));
}

// ===========================================================================
// Cron Schedules
// ===========================================================================

#[tokio::test]
async fn cron_schedule_lifecycle() {
    let s = store().await;
    let now = Utc::now();

    let schedule = CronSchedule {
        id: Uuid::now_v7(),
        tenant_id: TenantId::unchecked("t1"),
        namespace: Namespace::new("default"),
        sequence_id: SequenceId::new(),
        cron_expr: "0 9 * * MON-FRI".into(),
        timezone: "UTC".into(),
        enabled: true,
        metadata: json!({"env": "prod"}),
        overlap_policy: orch8_types::cron::OverlapPolicy::default(),
        skipped_fires: 0,
        last_skipped_at: None,
        last_triggered_at: None,
        next_fire_at: Some(now - Duration::seconds(5)),
        created_at: now,
        updated_at: now,
    };

    s.create_cron_schedule(&schedule).await.unwrap();

    // Get.
    let fetched = s.get_cron_schedule(schedule.id).await.unwrap().unwrap();
    assert_eq!(fetched.cron_expr, "0 9 * * MON-FRI");

    // List.
    let all = s
        .list_cron_schedules(Some(&TenantId::unchecked("t1")), 1000)
        .await
        .unwrap();
    assert_eq!(all.len(), 1);

    // Claim due.
    let due = s.claim_due_cron_schedules(now).await.unwrap();
    assert_eq!(due.len(), 1);

    // Update fire times.
    let next = now + Duration::hours(24);
    s.update_cron_fire_times(schedule.id, now, next)
        .await
        .unwrap();
    let updated = s.get_cron_schedule(schedule.id).await.unwrap().unwrap();
    assert!(updated.last_triggered_at.is_some());

    // Delete.
    s.delete_cron_schedule(schedule.id).await.unwrap();
    let gone = s.get_cron_schedule(schedule.id).await.unwrap();
    assert!(gone.is_none());
}

// ===========================================================================
// Sessions
// ===========================================================================

#[tokio::test]
async fn session_lifecycle() {
    let s = store().await;
    let now = Utc::now();

    let session = Session {
        id: Uuid::now_v7(),
        tenant_id: TenantId::unchecked("t1"),
        session_key: "user:42:onboarding".into(),
        data: json!({"step": 1}),
        state: SessionState::Active,
        created_at: now,
        updated_at: now,
        expires_at: None,
    };
    s.create_session(&session).await.unwrap();

    // Get by ID.
    let fetched = s.get_session(session.id).await.unwrap().unwrap();
    assert_eq!(fetched.session_key, "user:42:onboarding");

    // Get by key.
    let by_key = s
        .get_session_by_key(&TenantId::unchecked("t1"), "user:42:onboarding")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_key.id, session.id);

    // Update data.
    s.update_session_data(session.id, &json!({"step": 2, "completed_intro": true}))
        .await
        .unwrap();
    let updated = s.get_session(session.id).await.unwrap().unwrap();
    assert_eq!(updated.data["step"], 2);

    // Update state.
    s.update_session_state(session.id, SessionState::Completed)
        .await
        .unwrap();
    let completed = s.get_session(session.id).await.unwrap().unwrap();
    assert_eq!(completed.state, SessionState::Completed);
}

#[tokio::test]
async fn session_instances_link() {
    let s = store().await;
    let now = Utc::now();
    let session_id = Uuid::now_v7();

    let session = Session {
        id: session_id,
        tenant_id: TenantId::unchecked("t1"),
        session_key: "flow:99".into(),
        data: json!({}),
        state: SessionState::Active,
        created_at: now,
        updated_at: now,
        expires_at: None,
    };
    s.create_session(&session).await.unwrap();

    let seq_id = SequenceId::new();
    // Create instances linked to session.
    for _ in 0..3 {
        let mut inst = make_instance("t1", seq_id);
        inst.session_id = Some(session_id);
        s.create_instance(&inst).await.unwrap();
    }
    // Create instance NOT in session.
    let unlinked = make_instance("t1", seq_id);
    s.create_instance(&unlinked).await.unwrap();

    let session_insts = s.list_session_instances(session_id).await.unwrap();
    assert_eq!(session_insts.len(), 3);
}

// ===========================================================================
// Checkpoints
// ===========================================================================

#[tokio::test]
async fn checkpoint_save_and_prune() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Save 5 checkpoints.
    for i in 0..5 {
        let cp = Checkpoint {
            id: Uuid::now_v7(),
            instance_id: inst_id,
            checkpoint_data: json!({"step": i}),
            created_at: Utc::now() + Duration::seconds(i),
        };
        async { s.resources()?.save_checkpoint(&cp).await }
            .await
            .unwrap();
    }

    let all = async { s.resources()?.list_checkpoints(inst_id, 1000).await }
        .await
        .unwrap();
    assert_eq!(all.len(), 5);

    // Latest should be step 4.
    let latest = async { s.resources()?.get_latest_checkpoint(inst_id).await }
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.checkpoint_data["step"], 4);

    // Prune to keep only 2.
    let pruned = async { s.resources()?.prune_checkpoints(inst_id, 2).await }
        .await
        .unwrap();
    assert_eq!(pruned, 3);

    let remaining = async { s.resources()?.list_checkpoints(inst_id, 1000).await }
        .await
        .unwrap();
    assert_eq!(remaining.len(), 2);
}

// ===========================================================================
// Audit Log
// ===========================================================================

#[tokio::test]
async fn audit_log_append_and_query() {
    let s = store().await;
    let inst_id = InstanceId::new();
    let tenant = TenantId::unchecked("t_audit");

    for i in 0..3 {
        let entry = AuditLogEntry {
            id: Uuid::now_v7(),
            instance_id: inst_id,
            tenant_id: tenant.clone(),
            event_type: "state_transition".into(),
            from_state: Some("running".into()),
            to_state: Some(format!("state_{i}")),
            block_id: Some(format!("block_{i}")),
            details: json!({"attempt": i}),
            created_at: Utc::now(),
        };
        s.append_audit_log(&entry).await.unwrap();
    }

    let by_instance = s.list_audit_log(inst_id, 10).await.unwrap();
    assert_eq!(by_instance.len(), 3);

    let by_tenant = s.list_audit_log_by_tenant(&tenant, 2).await.unwrap();
    assert_eq!(by_tenant.len(), 2); // limited to 2
}

// ===========================================================================
// Resource Pools
// ===========================================================================

#[tokio::test]
async fn resource_pool_lifecycle() {
    let s = store().await;
    let resource_store = s.resources().unwrap();
    let now = Utc::now();
    let tenant = TenantId::unchecked("t_pool");

    let pool = ResourcePool {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        name: "email_senders".into(),
        strategy: RotationStrategy::RoundRobin,
        round_robin_index: 0,
        created_at: now,
        updated_at: now,
    };
    resource_store.create_resource_pool(&pool).await.unwrap();

    // Add resources.
    let res1 = PoolResource {
        id: Uuid::now_v7(),
        pool_id: pool.id,
        resource_key: ResourceKey::new("sender_a@acme.com"),
        name: "Sender A".into(),
        weight: 1,
        enabled: true,
        daily_cap: 100,
        daily_usage: 0,
        daily_usage_date: None,
        warmup_start: None,
        warmup_days: 0,
        warmup_start_cap: 0,
        created_at: now,
    };
    let res2 = PoolResource {
        id: Uuid::now_v7(),
        pool_id: pool.id,
        resource_key: ResourceKey::new("sender_b@acme.com"),
        name: "Sender B".into(),
        weight: 2,
        enabled: true,
        daily_cap: 200,
        daily_usage: 0,
        daily_usage_date: None,
        warmup_start: None,
        warmup_days: 0,
        warmup_start_cap: 0,
        created_at: now,
    };
    resource_store.add_pool_resource(&res1).await.unwrap();
    resource_store.add_pool_resource(&res2).await.unwrap();

    let resources = resource_store.list_pool_resources(pool.id).await.unwrap();
    assert_eq!(resources.len(), 2);

    // Update round robin index.
    resource_store
        .update_pool_round_robin_index(pool.id, 1)
        .await
        .unwrap();
    let updated_pool = resource_store
        .get_resource_pool(pool.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated_pool.round_robin_index, 1);

    // Increment usage.
    let today = Utc::now().date_naive();
    resource_store
        .increment_resource_usage(res1.id, today)
        .await
        .unwrap();
    resource_store
        .increment_resource_usage(res1.id, today)
        .await
        .unwrap();

    // List pools by tenant.
    let pools = resource_store.list_resource_pools(&tenant).await.unwrap();
    assert_eq!(pools.len(), 1);

    // Delete resource.
    resource_store.delete_pool_resource(res2.id).await.unwrap();
    let after_delete = resource_store.list_pool_resources(pool.id).await.unwrap();
    assert_eq!(after_delete.len(), 1);

    // Delete pool.
    resource_store.delete_resource_pool(pool.id).await.unwrap();
    assert!(
        resource_store
            .get_resource_pool(pool.id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn resource_pool_reads_reject_negative_persisted_limits() {
    let s = store().await;
    let now = Utc::now();
    let pool = ResourcePool {
        id: Uuid::now_v7(),
        tenant_id: TenantId::unchecked("t_pool"),
        name: "corrupt-pool".into(),
        strategy: RotationStrategy::RoundRobin,
        round_robin_index: 0,
        created_at: now,
        updated_at: now,
    };
    async { s.resources()?.create_resource_pool(&pool).await }
        .await
        .unwrap();
    let resource = PoolResource {
        id: Uuid::now_v7(),
        pool_id: pool.id,
        resource_key: ResourceKey::new("sender"),
        name: "sender".into(),
        weight: 1,
        enabled: true,
        daily_cap: 10,
        daily_usage: 0,
        daily_usage_date: None,
        warmup_start: None,
        warmup_days: 0,
        warmup_start_cap: 0,
        created_at: now,
    };
    async { s.resources()?.add_pool_resource(&resource).await }
        .await
        .unwrap();

    sqlx::query("UPDATE pool_resources SET daily_cap = -1 WHERE id = ?")
        .bind(resource.id.to_string())
        .execute(s.pool())
        .await
        .unwrap();
    assert!(matches!(
        async { s.resources()?.list_pool_resources(pool.id).await }.await,
        Err(StorageError::Constraint(message)) if message.contains("daily_cap")
    ));

    sqlx::query("UPDATE resource_pools SET round_robin_index = -1 WHERE id = ?")
        .bind(pool.id.to_string())
        .execute(s.pool())
        .await
        .unwrap();
    assert!(matches!(
        async { s.resources()?.get_resource_pool(pool.id).await }.await,
        Err(StorageError::Constraint(message)) if message.contains("round_robin_index")
    ));
}

// ===========================================================================
// Externalized State
// ===========================================================================

#[tokio::test]
async fn externalized_state_crud() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;
    let ref_key = format!("ext_{inst_id}");
    let payload = json!({"large": "data", "items": [1,2,3,4,5]});

    async {
        s.resources()?
            .save_externalized_state(inst_id, &ref_key, &payload)
            .await
    }
    .await
    .unwrap();

    let fetched = async {
        s.resources()?
            .get_externalized_state(inst_id, &ref_key)
            .await
    }
    .await
    .unwrap()
    .unwrap();
    assert_eq!(fetched, payload);

    async { s.resources()?.delete_externalized_state(&ref_key).await }
        .await
        .unwrap();
    assert!(
        async {
            s.resources()?
                .get_externalized_state(inst_id, &ref_key)
                .await
        }
        .await
        .unwrap()
        .is_none()
    );
}

#[tokio::test]
async fn batch_get_externalized_state_fetches_multiple_keys() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Mix small (uncompressed) and large (zstd) payloads to prove the batch
    // path handles both storage paths in a single query.
    let small = json!({"k": "v"});
    let big = json!({"blob": "y".repeat(5_000)});
    async {
        s.resources()?
            .save_externalized_state(inst_id, "batch_small", &small)
            .await
    }
    .await
    .unwrap();
    async {
        s.resources()?
            .save_externalized_state(inst_id, "batch_big", &big)
            .await
    }
    .await
    .unwrap();

    let key = |k: &str| (inst_id, k.to_string());
    let keys = vec![key("batch_small"), key("batch_big"), key("batch_missing")];
    let map = async { s.resources()?.batch_get_externalized_state(&keys).await }
        .await
        .unwrap();

    // Missing keys are absent (not errors, not Some(Null)).
    assert_eq!(map.len(), 2);
    assert_eq!(map.get(&key("batch_small")), Some(&small));
    assert_eq!(map.get(&key("batch_big")), Some(&big));
    assert!(!map.contains_key(&key("batch_missing")));
}

/// STO-N1: a ref is only readable by its owning instance — a forged marker
/// naming another instance's `ref_key` must resolve to nothing, on both the
/// single and the batched path.
#[tokio::test]
async fn externalized_state_is_scoped_to_owner_instance() {
    let s = store().await;
    let owner = InstanceId::new();
    let other = InstanceId::new();
    seed_instance(&s, owner).await;
    seed_instance(&s, other).await;
    let ref_key = format!("{owner}:ctx:data:secret");
    let payload = json!({"secret": "victim"});
    async {
        s.resources()?
            .save_externalized_state(owner, &ref_key, &payload)
            .await
    }
    .await
    .unwrap();

    assert_eq!(
        async { s.resources()?.get_externalized_state(owner, &ref_key).await }
            .await
            .unwrap(),
        Some(payload.clone())
    );
    assert!(
        async { s.resources()?.get_externalized_state(other, &ref_key).await }
            .await
            .unwrap()
            .is_none()
    );
    let map = async {
        s.resources()?
            .batch_get_externalized_state(&[(other, ref_key.clone()), (owner, ref_key.clone())])
            .await
    }
    .await
    .unwrap();
    assert_eq!(map.len(), 1);
    assert_eq!(map.get(&(owner, ref_key.clone())), Some(&payload));
    assert!(!map.contains_key(&(other, ref_key)));
}

#[tokio::test]
async fn batch_get_externalized_state_chunks_more_than_sqlite_bind_limit() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;
    async {
        s.resources()?
            .save_externalized_state(inst_id, "first", &json!({"position": 0}))
            .await
    }
    .await
    .unwrap();
    async {
        s.resources()?
            .save_externalized_state(inst_id, "last", &json!({"position": 1}))
            .await
    }
    .await
    .unwrap();

    let mut keys = Vec::with_capacity(33_002);
    keys.push((inst_id, "first".to_string()));
    keys.extend((0..33_000).map(|index| (inst_id, format!("missing-{index}"))));
    keys.push((inst_id, "last".to_string()));
    let found = async { s.resources()?.batch_get_externalized_state(&keys).await }
        .await
        .unwrap();
    assert_eq!(found.len(), 2);
    assert_eq!(
        found[&(inst_id, "first".to_string())],
        json!({"position": 0})
    );
    assert_eq!(
        found[&(inst_id, "last".to_string())],
        json!({"position": 1})
    );
}

#[tokio::test]
async fn batch_get_externalized_state_empty_input_returns_empty_map() {
    let s = store().await;
    let map = async { s.resources()?.batch_get_externalized_state(&[]).await }
        .await
        .unwrap();
    assert!(map.is_empty());
}

#[tokio::test]
async fn batch_save_externalized_state_persists_all_entries() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;
    let entries = vec![
        ("bs_a".to_string(), json!({"a": 1})),
        ("bs_b".to_string(), json!({"b": "x".repeat(5_000)})), // crosses compression threshold
        ("bs_c".to_string(), json!([1, 2, 3])),
    ];

    InstanceStore::batch_save_externalized_state(&s, inst_id, &entries)
        .await
        .unwrap();

    // Every entry should be readable in both feature configurations.
    for (key, expected) in &entries {
        let got = async { s.resources()?.get_externalized_state(inst_id, key).await }
            .await
            .unwrap();
        assert_eq!(got.as_ref(), Some(expected), "key {key} mismatch");
    }
    let codec: Option<String> =
        sqlx::query_scalar("SELECT compression FROM externalized_state WHERE ref_key = ?")
            .bind("bs_b")
            .fetch_one(s.pool())
            .await
            .unwrap();
    assert_eq!(
        codec.as_deref(),
        cfg!(feature = "compression").then_some("zstd")
    );
}

#[tokio::test]
async fn batch_save_externalized_state_empty_input_is_noop() {
    let s = store().await;
    InstanceStore::batch_save_externalized_state(&s, InstanceId::new(), &[])
        .await
        .unwrap();
}

#[tokio::test]
async fn batch_save_externalized_state_upserts_existing_keys() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Seed.
    InstanceStore::batch_save_externalized_state(
        &s,
        inst_id,
        &[("bs_up".to_string(), json!({"v": 1}))],
    )
    .await
    .unwrap();

    // Re-save with a different value — ON CONFLICT DO UPDATE path.
    InstanceStore::batch_save_externalized_state(
        &s,
        inst_id,
        &[("bs_up".to_string(), json!({"v": 2}))],
    )
    .await
    .unwrap();

    assert_eq!(
        async {
            s.resources()?
                .get_externalized_state(inst_id, "bs_up")
                .await
        }
        .await
        .unwrap(),
        Some(json!({"v": 2}))
    );
}

#[tokio::test]
async fn externalized_state_roundtrip_across_compression_threshold() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Small payload (<1 KiB): written uncompressed, returned verbatim.
    let small = json!({"k": "v"});
    async {
        s.resources()?
            .save_externalized_state(inst_id, "ext_small", &small)
            .await
    }
    .await
    .unwrap();
    assert_eq!(
        async {
            s.resources()?
                .get_externalized_state(inst_id, "ext_small")
                .await
        }
        .await
        .unwrap(),
        Some(small)
    );

    // Large payload (>1 KiB): compressed when enabled, inline otherwise.
    let big = json!({"blob": "x".repeat(5_000)});
    async {
        s.resources()?
            .save_externalized_state(inst_id, "ext_big", &big)
            .await
    }
    .await
    .unwrap();
    assert_eq!(
        async {
            s.resources()?
                .get_externalized_state(inst_id, "ext_big")
                .await
        }
        .await
        .unwrap(),
        Some(big)
    );
    let codec: Option<String> =
        sqlx::query_scalar("SELECT compression FROM externalized_state WHERE ref_key = ?")
            .bind("ext_big")
            .fetch_one(s.pool())
            .await
            .unwrap();
    assert_eq!(
        codec.as_deref(),
        cfg!(feature = "compression").then_some("zstd")
    );
}

#[tokio::test]
async fn externalized_state_rejects_payload_above_reader_limit() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;
    let oversized = json!({"blob": "x".repeat(orch8_storage::compression::MAX_PAYLOAD_BYTES)});
    assert!(matches!(
        async {
            s.resources()?
                .save_externalized_state(inst_id, "too_big", &oversized)
                .await
        }
        .await,
        Err(StorageError::Constraint(_))
    ));
    assert!(
        async {
            s.resources()?
                .get_externalized_state(inst_id, "too_big")
                .await
        }
        .await
        .unwrap()
        .is_none()
    );
    let batch = vec![
        ("would_be_written".to_string(), json!({"ok": true})),
        ("too_big_batch".to_string(), oversized),
    ];
    assert!(matches!(
        InstanceStore::batch_save_externalized_state(&s, inst_id, &batch).await,
        Err(StorageError::Constraint(_))
    ));
    assert!(
        async {
            s.resources()?
                .get_externalized_state(inst_id, "would_be_written")
                .await
        }
        .await
        .unwrap()
        .is_none()
    );
}

// ===========================================================================
// Cluster Nodes
// ===========================================================================

#[tokio::test]
async fn cluster_node_lifecycle() {
    let s = store().await;
    let now = Utc::now();

    let node = ClusterNode {
        id: Uuid::now_v7(),
        name: "node-1".into(),
        status: NodeStatus::Active,
        registered_at: now,
        last_heartbeat_at: now,
        drain: false,
        drain_started_at: None,
        stopped_at: None,
        capabilities_withdrawn: false,
        execution_handoff_evidence: None,
    };
    s.register_node(&node).await.unwrap();

    let nodes = s.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].name, "node-1");

    // Heartbeat.
    s.heartbeat_node(node.id).await.unwrap();

    // Should not drain initially.
    assert!(!s.should_drain(node.id).await.unwrap());

    // Drain.
    s.drain_node(node.id).await.unwrap();
    assert!(s.should_drain(node.id).await.unwrap());
    let draining = s.list_nodes().await.unwrap();
    assert_eq!(draining[0].status, NodeStatus::Draining);
    assert!(draining[0].capabilities_withdrawn);
    assert!(draining[0].drain_started_at.is_some());
    assert!(draining[0].execution_handoff_evidence.is_none());

    // Deregister.
    s.deregister_node(node.id).await.unwrap();
    let after = s.list_nodes().await.unwrap();
    assert_eq!(after[0].status, NodeStatus::Stopped);
    assert!(after[0].stopped_at.is_some());
    assert_eq!(
        after[0].execution_handoff_evidence.as_deref(),
        Some("scheduler_drained; in_flight_work_completed_or_durably_recoverable")
    );
}

// ===========================================================================
// Rate Limits
// ===========================================================================

#[tokio::test]
async fn rate_limit_check_and_exceed() {
    let s = store().await;
    let now = Utc::now();
    let tenant = TenantId::unchecked("t_rl");
    let key = ResourceKey::new("api:endpoint");

    // Set up rate limit: 3 per 60 seconds.
    let rl = RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        resource_key: key.clone(),
        max_count: 3,
        window_seconds: 60,
        current_count: 0,
        window_start: now,
    };
    s.upsert_rate_limit(&rl).await.unwrap();

    // First 3 should be allowed.
    for _ in 0..3 {
        let check = s.check_rate_limit(&tenant, &key, now).await.unwrap();
        assert!(matches!(check, RateLimitCheck::Allowed));
    }

    // 4th should be exceeded.
    let check = s.check_rate_limit(&tenant, &key, now).await.unwrap();
    assert!(matches!(check, RateLimitCheck::Exceeded { .. }));
}

/// Regression test for the deep storage review's rate-limit finding: an
/// error partway through `check_rate_limit`'s transaction body must roll
/// back before the connection returns to the pool, or the `in_memory()`
/// single-connection pool wedges permanently (every subsequent raw `BEGIN`
/// fails with "cannot start a transaction within a transaction"). We force
/// the error deterministically by corrupting `window_start` to an
/// unparseable timestamp so the fallback `SELECT` + `parse_ts` path fails
/// after the `UPDATE` has already run (i.e. the exact point that used to
/// leak an open transaction).
#[tokio::test]
async fn check_rate_limit_rolls_back_on_error_instead_of_wedging_pool() {
    let s = store().await;
    let now = Utc::now();
    let tenant = TenantId::unchecked("t_rl_err");
    let key = ResourceKey::new("api:endpoint");

    // Already at the limit, so `check_rate_limit`'s UPDATE won't match and
    // it falls through to the SELECT + parse_ts path.
    let rl = RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        resource_key: key.clone(),
        max_count: 1,
        window_seconds: 60,
        current_count: 1,
        window_start: now,
    };
    s.upsert_rate_limit(&rl).await.unwrap();

    // Corrupt window_start via raw SQL so `parse_ts` fails inside the
    // transaction, forcing the error path.
    sqlx::query("UPDATE rate_limits SET window_start = 'not-a-timestamp' WHERE tenant_id=?1 AND resource_key=?2")
        .bind(tenant.as_str())
        .bind(key.as_str())
        .execute(s.pool())
        .await
        .unwrap();

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        s.check_rate_limit(&tenant, &key, now),
    )
    .await
    .expect("check_rate_limit must not hang");
    assert!(
        result.is_err(),
        "corrupted timestamp must surface as an error"
    );

    // If the failed call above leaked an open transaction, this next call
    // (on the same single-connection in-memory pool) would hang or fail
    // with "cannot start a transaction within a transaction".
    let tenant2 = TenantId::unchecked("t_rl_after");
    let key2 = ResourceKey::new("api:endpoint2");
    s.upsert_rate_limit(&RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant2.clone(),
        resource_key: key2.clone(),
        max_count: 3,
        window_seconds: 60,
        current_count: 0,
        window_start: now,
    })
    .await
    .unwrap();
    let recovered = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        s.check_rate_limit(&tenant2, &key2, now),
    )
    .await
    .expect("pool must not be wedged after a rolled-back transaction")
    .unwrap();
    assert!(matches!(recovered, RateLimitCheck::Allowed));
}

// ===========================================================================
// Block Outputs
// ===========================================================================

#[tokio::test]
async fn block_output_crud() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let out = BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step_1"),
        output: json!({"result": "ok"}),
        output_ref: None,
        output_size: 15,
        attempt: 1,
        created_at: Utc::now(),
    };
    s.save_block_output(&out).await.unwrap();

    let fetched = s
        .get_block_output(inst_id, &BlockId::new("step_1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched.output["result"], "ok");

    let all = s.get_all_outputs(inst_id).await.unwrap();
    assert_eq!(all.len(), 1);

    let ids = s.get_completed_block_ids(inst_id).await.unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(ids[0].as_str(), "step_1");
}

#[tokio::test]
async fn outputs_with_equal_timestamps_use_id_as_deterministic_tiebreaker() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;
    let timestamp = Utc::now();
    let low_id = Uuid::parse_str("018f0000-0000-7000-8000-000000000001").unwrap();
    let high_id = Uuid::parse_str("018f0000-0000-7000-8000-000000000002").unwrap();

    // Insert in the opposite order so insertion/planner order cannot satisfy
    // the assertion accidentally.
    for (id, value) in [(high_id, "high"), (low_id, "low")] {
        s.save_block_output(&BlockOutput {
            id,
            instance_id: inst_id,
            block_id: BlockId::new("same"),
            output: json!({"value": value}),
            output_ref: None,
            output_size: 16,
            attempt: 0,
            created_at: timestamp,
        })
        .await
        .unwrap();
    }

    let outputs = s.get_all_outputs(inst_id).await.unwrap();
    assert_eq!(
        outputs.iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![low_id, high_id]
    );
}

#[tokio::test]
async fn save_output_and_transition_atomic() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();
    let mut inst = make_instance("t1", seq.id);
    // Unclaimed compatibility completion is allowed for parked work only.
    // Running work must use the claim-fenced command.
    inst.state = InstanceState::Waiting;
    inst.next_fire_at = None;
    s.create_instance(&inst).await.unwrap();

    let out = BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst.id,
        block_id: BlockId::new("s1"),
        output: json!({"done": true}),
        output_ref: None,
        output_size: 13,
        attempt: 1,
        created_at: Utc::now(),
    };

    // Parked external completion atomically appends its output and resumes scheduling.
    s.save_output_and_transition(&out, inst.id, InstanceState::Scheduled, Some(Utc::now()))
        .await
        .unwrap();

    let fetched = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(fetched.state, InstanceState::Scheduled);

    let outputs = s.get_all_outputs(inst.id).await.unwrap();
    assert_eq!(outputs.len(), 1);
}

/// Exercises the Stab#12 atomic combined method. Prior to this, the worker
/// completion path was split across `update_instance_context` and
/// `save_output_and_transition`. A crash in between could leave an instance
/// with merged context but an unchanged parked state, stranding it.
/// This test proves the three writes commit together.
#[tokio::test]
async fn save_output_merge_context_and_transition_atomic() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();
    let mut inst = make_instance("t1", seq.id);
    // Unclaimed compatibility completion is allowed for parked work only.
    // Running work must use the claim-fenced command.
    inst.state = InstanceState::Waiting;
    inst.next_fire_at = None;
    // Seed context.data with a pre-existing key so we can assert the merge
    // preserves earlier context and layers new fields on top.
    inst.context.data = json!({ "existing": "keep" });
    s.create_instance(&inst).await.unwrap();

    let out = BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst.id,
        block_id: BlockId::new("s1"),
        output: json!({"answer": 42}),
        output_ref: None,
        output_size: 13,
        attempt: 1,
        created_at: Utc::now(),
    };

    // Build the merged context the same way workers.rs does.
    let mut merged = inst.context.clone();
    let obj = merged.data.as_object_mut().unwrap();
    obj.insert("answer".into(), json!(42));

    let next = Utc::now();
    s.save_output_merge_context_and_transition(
        &out,
        inst.id,
        &merged,
        InstanceState::Scheduled,
        Some(next),
    )
    .await
    .unwrap();

    // All three writes landed.
    let fetched = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(fetched.state, InstanceState::Scheduled);
    assert_eq!(fetched.context.data["existing"], json!("keep"));
    assert_eq!(fetched.context.data["answer"], json!(42));
    assert!(fetched.next_fire_at.is_some());

    let outputs = s.get_all_outputs(inst.id).await.unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].block_id.as_str(), "s1");
}

#[tokio::test]
async fn completed_block_ids_batch() {
    let s = store().await;
    let inst1 = InstanceId::new();
    let inst2 = InstanceId::new();
    seed_instance(&s, inst1).await;
    seed_instance(&s, inst2).await;

    for (inst_id, block_name) in &[(inst1, "a"), (inst1, "b"), (inst2, "c")] {
        let out = BlockOutput {
            id: Uuid::now_v7(),
            instance_id: *inst_id,
            block_id: BlockId::new(*block_name),
            output: json!({}),
            output_ref: None,
            output_size: 2,
            attempt: 1,
            created_at: Utc::now(),
        };
        s.save_block_output(&out).await.unwrap();
    }

    let batch = s
        .get_completed_block_ids_batch(&[inst1, inst2])
        .await
        .unwrap();
    assert_eq!(batch.get(&inst1).map_or(0, Vec::len), 2);
    assert_eq!(batch.get(&inst2).map_or(0, Vec::len), 1);
}

/// Internal bookkeeping rows are not completion evidence. A `__retry__`
/// marker only advances the attempt counter, and an `__in_progress__`
/// sentinel means the handler crashed mid-flight — its effect is unknown,
/// so the block must stay eligible for re-execution (at-least-once). The
/// sentinel previously counted as completed, which let the fast path skip a
/// crashed step and complete the instance without its effect ever running.
#[tokio::test]
async fn completed_block_ids_exclude_internal_markers() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;

    // Real output — counts as completed.
    s.save_block_output(&mk_output(inst, "real", 0))
        .await
        .unwrap();

    // Retry marker — attempt bookkeeping only.
    let mut retry_marker = mk_output(inst, "retrying", 1);
    retry_marker.output_ref = Some("__retry__".into());
    s.save_block_output(&retry_marker).await.unwrap();

    // Crash-mid-step sentinel — effect unknown, must NOT count as completed.
    let mut sentinel = mk_output(inst, "crashed", 0);
    sentinel.output_ref = Some("__in_progress__".into());
    s.save_block_output(&sentinel).await.unwrap();

    let ids = s.get_completed_block_ids(inst).await.unwrap();
    assert_eq!(ids.len(), 1, "only the real output counts, got {ids:?}");
    assert_eq!(ids[0].as_str(), "real");

    // The batch variant must apply the same exclusion (it backs the
    // scheduler's prefetch, which builds the fast-path skip set).
    let batch = s.get_completed_block_ids_batch(&[inst]).await.unwrap();
    let batch_ids = batch.get(&inst).map_or(&[][..], Vec::as_slice);
    assert_eq!(batch_ids.len(), 1, "batch: {batch_ids:?}");
    assert_eq!(batch_ids[0].as_str(), "real");

    // A sentinel BEHIND a real output must not revoke completion either —
    // the DISTINCT query filters rows, not blocks, so the real row still
    // qualifies the block.
    s.save_block_output(&mk_output(inst, "crashed", 1))
        .await
        .unwrap();
    let ids = s.get_completed_block_ids(inst).await.unwrap();
    assert!(
        ids.iter().any(|b| b.as_str() == "crashed"),
        "real output behind a stale sentinel still completes the block: {ids:?}"
    );
}

// ---------------------------------------------------------------------------
// delete_block_outputs — composite-marker purge primitive used by the
// loop / for_each subtree-reset path. See lib.rs::StorageBackend
// documentation for semantics.
// ---------------------------------------------------------------------------

fn mk_output(inst_id: InstanceId, block: &str, attempt: u16) -> BlockOutput {
    BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new(block),
        output: json!({"_iterations": attempt}),
        output_ref: None,
        output_size: 0,
        attempt,
        created_at: Utc::now(),
    }
}

#[tokio::test]
async fn delete_block_outputs_removes_all_rows_for_block() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;
    let block = BlockId::new("loop_marker");

    for attempt in 0..3 {
        s.save_block_output(&mk_output(inst, "loop_marker", attempt))
            .await
            .unwrap();
    }
    let removed = s.delete_block_outputs(inst, &block).await.unwrap();
    assert_eq!(removed, 3);
    assert!(s.get_block_output(inst, &block).await.unwrap().is_none());
}

#[tokio::test]
async fn delete_block_outputs_leaves_other_blocks_untouched() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;
    let block_a = BlockId::new("block_a");
    let block_b = BlockId::new("block_b");

    for _ in 0..2 {
        s.save_block_output(&mk_output(inst, "block_a", 0))
            .await
            .unwrap();
        s.save_block_output(&mk_output(inst, "block_b", 0))
            .await
            .unwrap();
    }
    let removed = s.delete_block_outputs(inst, &block_a).await.unwrap();
    assert_eq!(removed, 2);
    assert!(s.get_block_output(inst, &block_a).await.unwrap().is_none());
    assert!(s.get_block_output(inst, &block_b).await.unwrap().is_some());
    let remaining = s.get_all_outputs(inst).await.unwrap();
    assert_eq!(remaining.len(), 2);
    assert!(remaining.iter().all(|o| o.block_id == block_b));
}

#[tokio::test]
async fn delete_block_outputs_leaves_other_instances_untouched() {
    let s = store().await;
    let inst1 = InstanceId::new();
    let inst2 = InstanceId::new();
    seed_instance(&s, inst1).await;
    seed_instance(&s, inst2).await;
    let block = BlockId::new("shared");

    s.save_block_output(&mk_output(inst1, "shared", 0))
        .await
        .unwrap();
    s.save_block_output(&mk_output(inst2, "shared", 0))
        .await
        .unwrap();

    let removed = s.delete_block_outputs(inst1, &block).await.unwrap();
    assert_eq!(removed, 1);
    assert!(s.get_block_output(inst1, &block).await.unwrap().is_none());
    assert!(s.get_block_output(inst2, &block).await.unwrap().is_some());
}

#[tokio::test]
async fn delete_block_outputs_on_empty_is_noop() {
    let s = store().await;
    let inst = InstanceId::new();
    let removed = s
        .delete_block_outputs(inst, &BlockId::new("nope"))
        .await
        .unwrap();
    assert_eq!(removed, 0);
}

#[tokio::test]
async fn delete_block_outputs_no_effect_on_different_block_ids_at_same_instance() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;
    let loop_id = BlockId::new("loop_1");
    let step_id = BlockId::new("inner_step");

    s.save_block_output(&mk_output(inst, "loop_1", 1))
        .await
        .unwrap();
    s.save_block_output(&BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst,
        block_id: step_id.clone(),
        output: json!({"result": "ok"}),
        output_ref: None,
        output_size: 0,
        attempt: 0,
        created_at: Utc::now(),
    })
    .await
    .unwrap();

    let removed = s.delete_block_outputs(inst, &loop_id).await.unwrap();
    assert_eq!(removed, 1);
    assert!(s.get_block_output(inst, &loop_id).await.unwrap().is_none());
    let step_row = s
        .get_block_output(inst, &step_id)
        .await
        .unwrap()
        .expect("step output must remain");
    assert_eq!(step_row.output["result"], "ok");
}

// ---------------------------------------------------------------------------
// delete_block_outputs_batch — single round-trip wipe over a set of block IDs.
// Used by loop/for_each subtree resets and by the resume-from-block API to
// wipe the target block and everything after it.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn delete_block_outputs_batch_removes_only_listed_blocks() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;

    for block in ["s1", "s2", "s3"] {
        s.save_block_output(&mk_output(inst, block, 0))
            .await
            .unwrap();
    }
    // Two rows for s2 (real output + a later attempt) — both must go.
    s.save_block_output(&mk_output(inst, "s2", 1))
        .await
        .unwrap();

    let removed = s
        .delete_block_outputs_batch(inst, &[BlockId::new("s2"), BlockId::new("s3")])
        .await
        .unwrap();
    assert_eq!(removed, 3);

    let remaining = s.get_all_outputs(inst).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].block_id.as_str(), "s1");
}

#[tokio::test]
async fn delete_block_outputs_batch_removes_retry_and_sentinel_markers() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;

    let mut retry_marker = mk_output(inst, "s2", 1);
    retry_marker.output_ref = Some("__retry__".into());
    s.save_block_output(&retry_marker).await.unwrap();
    let mut sentinel = mk_output(inst, "s2", 0);
    sentinel.output_ref = Some("__in_progress__".into());
    s.save_block_output(&sentinel).await.unwrap();

    let removed = s
        .delete_block_outputs_batch(inst, &[BlockId::new("s2")])
        .await
        .unwrap();
    assert_eq!(removed, 2);
    assert!(
        s.get_block_output(inst, &BlockId::new("s2"))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn delete_block_outputs_batch_empty_list_is_noop() {
    let s = store().await;
    let inst = InstanceId::new();
    seed_instance(&s, inst).await;
    s.save_block_output(&mk_output(inst, "s1", 0))
        .await
        .unwrap();

    let removed = s.delete_block_outputs_batch(inst, &[]).await.unwrap();
    assert_eq!(removed, 0);
    assert_eq!(s.get_all_outputs(inst).await.unwrap().len(), 1);
}

#[tokio::test]
async fn delete_block_outputs_batch_scoped_to_instance() {
    let s = store().await;
    let inst1 = InstanceId::new();
    let inst2 = InstanceId::new();
    seed_instance(&s, inst1).await;
    seed_instance(&s, inst2).await;

    s.save_block_output(&mk_output(inst1, "shared", 0))
        .await
        .unwrap();
    s.save_block_output(&mk_output(inst2, "shared", 0))
        .await
        .unwrap();

    let removed = s
        .delete_block_outputs_batch(inst1, &[BlockId::new("shared")])
        .await
        .unwrap();
    assert_eq!(removed, 1);
    assert!(
        s.get_block_output(inst2, &BlockId::new("shared"))
            .await
            .unwrap()
            .is_some()
    );
}

// ===========================================================================
// Complex Scenarios
// ===========================================================================

#[tokio::test]
async fn multi_tenant_isolation() {
    let s = store().await;

    let seq_t1 = make_sequence("tenant_1");
    let seq_t2 = make_sequence("tenant_2");
    s.create_sequence(&seq_t1).await.unwrap();
    s.create_sequence(&seq_t2).await.unwrap();

    // Create 3 instances per tenant.
    for _ in 0..3 {
        let i1 = make_instance("tenant_1", seq_t1.id);
        let i2 = make_instance("tenant_2", seq_t2.id);
        s.create_instance(&i1).await.unwrap();
        s.create_instance(&i2).await.unwrap();
    }

    // Filter by tenant.
    let filter_t1 = InstanceFilter {
        tenant_id: Some(TenantId::unchecked("tenant_1")),
        ..Default::default()
    };
    let t1_instances = s
        .list_instances(&filter_t1, &Pagination::default())
        .await
        .unwrap();
    assert_eq!(t1_instances.len(), 3);

    let count = s.count_instances(&filter_t1).await.unwrap();
    assert_eq!(count, 3);

    // Bulk update only tenant_1 to cancelled.
    let updated = s
        .bulk_update_state(&filter_t1, InstanceState::Cancelled)
        .await
        .unwrap();
    assert_eq!(updated, 3);

    // Tenant 2 should be unaffected.
    let filter_t2 = InstanceFilter {
        tenant_id: Some(TenantId::unchecked("tenant_2")),
        ..Default::default()
    };
    let t2_instances = s
        .list_instances(&filter_t2, &Pagination::default())
        .await
        .unwrap();
    for inst in &t2_instances {
        assert_eq!(inst.state, InstanceState::Scheduled);
    }
}

#[tokio::test]
async fn instance_state_lifecycle() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();
    let inst = make_instance("t1", seq.id);
    s.create_instance(&inst).await.unwrap();

    // Scheduled -> Running.
    s.update_instance_state(inst.id, InstanceState::Running, None)
        .await
        .unwrap();
    let running = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(running.state, InstanceState::Running);

    // Running -> Waiting (e.g., waiting for signal).
    s.update_instance_state(inst.id, InstanceState::Waiting, None)
        .await
        .unwrap();
    let waiting = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(waiting.state, InstanceState::Waiting);

    // Waiting -> Running (signal received).
    let fire_at = Utc::now();
    s.update_instance_state(inst.id, InstanceState::Running, Some(fire_at))
        .await
        .unwrap();

    // Running -> Completed.
    s.update_instance_state(inst.id, InstanceState::Completed, None)
        .await
        .unwrap();
    let completed = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(completed.state, InstanceState::Completed);
}

#[tokio::test]
async fn idempotency_dedup() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.idempotency_key = Some("order-12345".into());
    s.create_instance(&inst).await.unwrap();

    // Find by idempotency key.
    let found = s
        .find_by_idempotency_key(&TenantId::unchecked("t1"), "order-12345")
        .await
        .unwrap();
    assert!(found.is_some());
    assert_eq!(found.unwrap().id, inst.id);

    // Missing key returns None.
    let missing = s
        .find_by_idempotency_key(&TenantId::unchecked("t1"), "nonexistent")
        .await
        .unwrap();
    assert!(missing.is_none());
}

#[tokio::test]
async fn concurrency_control() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let conc_key = "payment:user:42";

    // Create 3 running instances with same concurrency key.
    for _ in 0..3 {
        let mut inst = make_instance("t1", seq.id);
        inst.state = InstanceState::Running;
        inst.concurrency_key = Some(conc_key.into());
        s.create_instance(&inst).await.unwrap();
    }

    let count = s
        .count_running_by_concurrency_key("t1", conc_key)
        .await
        .unwrap();
    assert_eq!(count, 3);
    // Concurrency keys are tenant-scoped (STO-N5).
    assert_eq!(
        s.count_running_by_concurrency_key("t2", conc_key)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn claim_respects_priority_ordering() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();
    let now = Utc::now();

    // Create instances with different priorities.
    for (priority, label) in [
        (Priority::Low, "low"),
        (Priority::Normal, "normal"),
        (Priority::Critical, "critical"),
        (Priority::High, "high"),
    ] {
        let mut inst = make_instance("t1", seq.id);
        inst.priority = priority;
        inst.metadata = json!({"label": label});
        inst.next_fire_at = Some(now - Duration::seconds(10));
        s.create_instance(&inst).await.unwrap();
    }

    // Claim all — should come back in priority DESC order.
    let claimed = s.claim_due_instances(now, 10, 0).await.unwrap();
    assert_eq!(claimed.len(), 4);
    assert_eq!(claimed[0].priority, Priority::Critical);
    assert_eq!(claimed[1].priority, Priority::High);
    assert_eq!(claimed[2].priority, Priority::Normal);
    assert_eq!(claimed[3].priority, Priority::Low);
}

#[tokio::test]
async fn claim_returns_all_due_when_no_per_tenant_cap() {
    let s = store().await;
    let now = Utc::now();

    let seq = make_sequence("noisy");
    s.create_sequence(&seq).await.unwrap();
    let seq2 = make_sequence("quiet");
    s.create_sequence(&seq2).await.unwrap();

    // Noisy tenant: 10 instances.
    for _ in 0..10 {
        let inst = make_instance("noisy", seq.id);
        s.create_instance(&inst).await.unwrap();
    }
    // Quiet tenant: 2 instances.
    for _ in 0..2 {
        let inst = make_instance("quiet", seq2.id);
        s.create_instance(&inst).await.unwrap();
    }

    // Claim with no per-tenant cap (0 = unlimited).
    let claimed = s.claim_due_instances(now, 20, 0).await.unwrap();
    assert_eq!(claimed.len(), 12);

    // Claim with limit less than total.
    // (Re-create since previous claim transitioned them to running.)
    let s2 = store().await;
    let seq3 = make_sequence("t");
    s2.create_sequence(&seq3).await.unwrap();
    for _ in 0..10 {
        let inst = make_instance("t", seq3.id);
        s2.create_instance(&inst).await.unwrap();
    }
    let claimed2 = s2.claim_due_instances(now, 5, 0).await.unwrap();
    assert_eq!(claimed2.len(), 5);
    // Remaining 5 still claimable.
    let claimed3 = s2.claim_due_instances(now, 10, 0).await.unwrap();
    assert_eq!(claimed3.len(), 5);
}

#[tokio::test]
async fn bulk_reschedule() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();
    let now = Utc::now();

    for _ in 0..5 {
        let mut inst = make_instance("t1", seq.id);
        inst.next_fire_at = Some(now);
        s.create_instance(&inst).await.unwrap();
    }

    let filter = InstanceFilter {
        tenant_id: Some(TenantId::unchecked("t1")),
        ..Default::default()
    };
    // Shift forward by 3600 seconds (1 hour).
    let shifted = s.bulk_reschedule(&filter, 3600).await.unwrap();
    assert_eq!(shifted, 5);

    // M1: the shifted rows must actually be in the future -- the old
    // `datetime()` rewrite stored a space-separated timestamp that sorted
    // before every RFC 3339 `now`, so they were claimed immediately.
    let claimed = s.claim_due_instances(Utc::now(), 10, 0).await.unwrap();
    assert!(claimed.is_empty(), "rescheduled rows must not fire yet");
    let later = s
        .claim_due_instances(now + chrono::Duration::seconds(3601), 10, 0)
        .await
        .unwrap();
    assert_eq!(later.len(), 5);
}

#[tokio::test]
async fn instance_batch_create() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let batch: Vec<TaskInstance> = (0..50).map(|_| make_instance("t1", seq.id)).collect();
    let created = s.create_instances_batch(&batch).await.unwrap();
    assert_eq!(created, 50);

    let filter = InstanceFilter {
        tenant_id: Some(TenantId::unchecked("t1")),
        ..Default::default()
    };
    let count = s.count_instances(&filter).await.unwrap();
    assert_eq!(count, 50);
}

#[tokio::test]
async fn merge_context_data() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({"existing": "value"});
    s.create_instance(&inst).await.unwrap();

    s.merge_context_data(inst.id, "new_key", &json!("new_value"))
        .await
        .unwrap();

    let fetched = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(fetched.context.data["existing"], "value");
    assert_eq!(fetched.context.data["new_key"], "new_value");
}

#[tokio::test]
async fn update_instance_sequence_hot_migration() {
    let s = store().await;
    let seq_v1 = make_sequence("t1");
    let mut seq_v2 = make_sequence("t1");
    seq_v2.version = 2;
    s.create_sequence(&seq_v1).await.unwrap();
    s.create_sequence(&seq_v2).await.unwrap();

    let inst = make_instance("t1", seq_v1.id);
    s.create_instance(&inst).await.unwrap();

    // Hot-migrate to v2.
    s.update_instance_sequence(inst.id, seq_v2.id)
        .await
        .unwrap();
    let fetched = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(fetched.sequence_id, seq_v2.id);
}

#[tokio::test]
async fn dynamic_step_injection() {
    let s = store().await;
    let inst_id = InstanceId::new();
    let blocks = json!([{"type": "step", "id": "injected_1", "handler": "noop"}]);

    s.inject_blocks(inst_id, &blocks).await.unwrap();
    let fetched = s.get_injected_blocks(inst_id).await.unwrap().unwrap();
    assert_eq!(fetched, blocks);
}

/// Stab#17: `inject_blocks` used to be a read-modify-write sequence in the
/// HTTP handler — two concurrent position-targeted calls could both read the
/// same pre-image array, each merge their new blocks, and the second write
/// would clobber the first's additions. `inject_blocks_at_position` performs
/// the read + merge + write inside a single transaction so interleaved calls
/// cannot lose writes.
#[tokio::test]
async fn inject_blocks_at_position_preserves_sequential_writes() {
    let s = store().await;
    let inst_id = InstanceId::new();

    // First call: append block `a` at position 0 into an empty array.
    let blocks_a = json!([{"type": "step", "id": "a", "handler": "noop"}]);
    let after_a = s
        .inject_blocks_at_position(inst_id, &blocks_a, Some(0))
        .await
        .unwrap();
    assert_eq!(after_a.as_array().unwrap().len(), 1);

    // Second call: insert block `b` at position 0. Result must contain BOTH
    // entries — `b` at index 0, `a` shifted to index 1 — proving that the
    // method re-reads the current state instead of overwriting.
    let blocks_b = json!([{"type": "step", "id": "b", "handler": "noop"}]);
    let after_b = s
        .inject_blocks_at_position(inst_id, &blocks_b, Some(0))
        .await
        .unwrap();
    let arr = after_b.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["id"], "b");
    assert_eq!(arr[1]["id"], "a");

    // Third call: append `c` at out-of-range position; should clamp to end.
    let blocks_c = json!([{"type": "step", "id": "c", "handler": "noop"}]);
    let after_c = s
        .inject_blocks_at_position(inst_id, &blocks_c, Some(999))
        .await
        .unwrap();
    let arr = after_c.as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[2]["id"], "c");

    // None position means "replace the full blob" (legacy semantics).
    let blocks_replace = json!([{"type": "step", "id": "z", "handler": "noop"}]);
    let after_replace = s
        .inject_blocks_at_position(inst_id, &blocks_replace, None)
        .await
        .unwrap();
    let arr = after_replace.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "z");
}

#[tokio::test]
async fn sequence_versioning_and_deprecation() {
    let s = store().await;
    let tenant = TenantId::unchecked("t1");
    let ns = Namespace::new("default");

    let mut seq_v1 = make_sequence("t1");
    seq_v1.name = "my_workflow".into();
    seq_v1.version = 1;
    s.create_sequence(&seq_v1).await.unwrap();

    let mut seq_v2 = make_sequence("t1");
    seq_v2.name = "my_workflow".into();
    seq_v2.version = 2;
    s.create_sequence(&seq_v2).await.unwrap();

    // List versions.
    let versions = s
        .list_sequence_versions(&tenant, &ns, "my_workflow")
        .await
        .unwrap();
    assert_eq!(versions.len(), 2);

    // Get by name (latest).
    let latest = s
        .get_sequence_by_name(&tenant, &ns, "my_workflow", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version, 2);

    // Get by name + specific version.
    let v1 = s
        .get_sequence_by_name(&tenant, &ns, "my_workflow", Some(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v1.version, 1);

    // Deprecate v1.
    s.deprecate_sequence(seq_v1.id).await.unwrap();
    let deprecated = s.get_sequence(seq_v1.id).await.unwrap().unwrap();
    assert!(deprecated.deprecated);
}

#[tokio::test]
async fn sequence_batch_lookup_handles_large_and_duplicate_id_lists() {
    let s = store().await;
    let first = make_sequence("t1");
    let second = make_sequence("t2");
    s.create_sequence(&first).await.unwrap();
    s.create_sequence(&second).await.unwrap();

    let mut ids = vec![first.id];
    ids.extend((1..=33_000).map(|n| SequenceId::from_uuid(Uuid::from_u128(n))));
    ids.extend([first.id, second.id]);

    let sequences = s.get_sequences(&ids).await.unwrap();
    assert_eq!(sequences.len(), 2);
    assert!(sequences.iter().any(|seq| seq.id == first.id));
    assert!(sequences.iter().any(|seq| seq.id == second.id));
}

#[tokio::test]
async fn instance_filtering_by_state_and_pagination() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    // Create 3 scheduled, 2 running.
    for _ in 0..3 {
        let inst = make_instance("t1", seq.id);
        s.create_instance(&inst).await.unwrap();
    }
    for _ in 0..2 {
        let mut inst = make_instance("t1", seq.id);
        inst.state = InstanceState::Running;
        s.create_instance(&inst).await.unwrap();
    }

    // Filter by state.
    let filter = InstanceFilter {
        states: Some(vec![InstanceState::Running]),
        ..Default::default()
    };
    let running = s
        .list_instances(&filter, &Pagination::default())
        .await
        .unwrap();
    assert_eq!(running.len(), 2);

    // Pagination.
    let page1 = s
        .list_instances(
            &InstanceFilter::default(),
            &Pagination {
                offset: 0,
                limit: 2,
                sort_ascending: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(page1.len(), 2);

    let page2 = s
        .list_instances(
            &InstanceFilter::default(),
            &Pagination {
                offset: 2,
                limit: 2,
                sort_ascending: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(page2.len(), 2);
}

#[tokio::test]
async fn sub_sequence_parent_child() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let parent = make_instance("t1", seq.id);
    s.create_instance(&parent).await.unwrap();

    // Create child instances.
    for _ in 0..2 {
        let mut child = make_instance("t1", seq.id);
        child.parent_instance_id = Some(parent.id);
        s.create_instance(&child).await.unwrap();
    }

    let children = s.get_child_instances(parent.id).await.unwrap();
    assert_eq!(children.len(), 2);
    for c in &children {
        assert_eq!(c.parent_instance_id, Some(parent.id));
    }
}

#[tokio::test]
async fn worker_task_list_and_stats() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Create tasks with different states.
    for (i, handler) in ["http_request", "email_send", "http_request"]
        .iter()
        .enumerate()
    {
        let task = WorkerTask {
            id: Uuid::now_v7(),
            instance_id: inst_id,
            block_id: BlockId::new(format!("step_{i}")),
            handler_name: (*handler).into(),
            queue_name: None,
            requirements: orch8_types::continuity::CapsuleRequirements::default(),
            params: json!({}),
            context: json!({}),
            attempt: 1,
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
            created_at: Utc::now(),
            effect_id: None,
            continuity_epoch: None,
            heartbeat_timeout_secs: None,
            wait_for_callback: false,
            lease_secs: None,
            carries_credentials: false,
            claimed_runtime_kind: None,
        };
        s.create_worker_task(&task).await.unwrap();
    }

    // List with filter.
    let filter = orch8_types::worker_filter::WorkerTaskFilter {
        handler_name: Some("http_request".into()),
        ..Default::default()
    };
    let listed = s
        .list_worker_tasks(&filter, &Pagination::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);

    // Stats.
    let stats = s.worker_task_stats(None, None).await.unwrap();
    assert!(stats.by_state.contains_key("pending"));
}

// ===========================================================================
// Performance: throughput measurements
// ===========================================================================

#[tokio::test]
async fn perf_bulk_instance_creation_1000() {
    let s = store().await;
    let seq = make_sequence("perf");
    s.create_sequence(&seq).await.unwrap();

    let batch: Vec<TaskInstance> = (0..1000).map(|_| make_instance("perf", seq.id)).collect();

    let start = std::time::Instant::now();
    let created = s.create_instances_batch(&batch).await.unwrap();
    let elapsed = start.elapsed();

    assert_eq!(created, 1000);
    // Should complete in under 5 seconds even on slow CI.
    assert!(
        elapsed.as_secs() < 5,
        "Bulk insert of 1000 took {elapsed:?}"
    );
    eprintln!("perf_bulk_instance_creation_1000: {elapsed:?}");
}

#[tokio::test]
async fn perf_claim_due_under_load() {
    let s = store().await;
    let seq = make_sequence("perf");
    s.create_sequence(&seq).await.unwrap();
    let now = Utc::now();

    // Insert 500 scheduled instances.
    let batch: Vec<TaskInstance> = (0..500)
        .map(|_| {
            let mut inst = make_instance("perf", seq.id);
            inst.next_fire_at = Some(now - Duration::seconds(1));
            inst
        })
        .collect();
    s.create_instances_batch(&batch).await.unwrap();

    let start = std::time::Instant::now();
    let claimed = s.claim_due_instances(now, 100, 0).await.unwrap();
    let elapsed = start.elapsed();

    assert_eq!(claimed.len(), 100);
    assert!(
        elapsed.as_millis() < 2000,
        "Claim 100 from 500 took {elapsed:?}"
    );
    eprintln!("perf_claim_due_under_load (100/500): {elapsed:?}");
}

#[tokio::test]
async fn perf_signal_batch_throughput() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Enqueue 200 signals.
    let mut sig_ids = Vec::new();
    for _ in 0..200 {
        let sig = Signal {
            id: Uuid::now_v7(),
            instance_id: inst_id,
            signal_type: SignalType::Custom("tick".into()),
            payload: json!(null),
            delivered: false,
            created_at: Utc::now(),
            delivered_at: None,
        };
        sig_ids.push(sig.id);
        s.enqueue_signal(&sig).await.unwrap();
    }

    let start = std::time::Instant::now();
    let pending = s.get_pending_signals(inst_id).await.unwrap();
    let fetch_elapsed = start.elapsed();
    assert_eq!(pending.len(), 200);

    let start2 = std::time::Instant::now();
    s.mark_signals_delivered(&sig_ids).await.unwrap();
    let deliver_elapsed = start2.elapsed();

    let remaining = s.get_pending_signals(inst_id).await.unwrap();
    assert_eq!(remaining.len(), 0);

    eprintln!("perf_signal_batch: fetch={fetch_elapsed:?}, deliver={deliver_elapsed:?}");
}

#[tokio::test]
async fn perf_execution_tree_deep() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Create a tree: 1 root -> 10 parallel branches -> 5 steps each = 51 nodes.
    let root = ExecutionNode {
        id: ExecutionNodeId::new(),
        instance_id: inst_id,
        block_id: BlockId::new("root"),
        parent_id: None,
        block_type: BlockType::Parallel,
        branch_index: None,
        state: NodeState::Running,
        started_at: Some(Utc::now()),
        completed_at: None,
    };
    let mut all_nodes = vec![root.clone()];

    for branch in 0..10 {
        for step in 0..5 {
            all_nodes.push(ExecutionNode {
                id: ExecutionNodeId::new(),
                instance_id: inst_id,
                block_id: BlockId::new(format!("b{branch}_s{step}")),
                parent_id: Some(root.id),
                block_type: BlockType::Step,
                branch_index: Some(branch),
                state: NodeState::Pending,
                started_at: None,
                completed_at: None,
            });
        }
    }

    s.create_execution_nodes_batch(&all_nodes).await.unwrap();

    let start = std::time::Instant::now();
    let tree = s.get_execution_tree(inst_id).await.unwrap();
    let elapsed = start.elapsed();

    assert_eq!(tree.len(), 51);
    eprintln!("perf_execution_tree_deep (51 nodes): {elapsed:?}");

    let start2 = std::time::Instant::now();
    let children = s.get_children(root.id).await.unwrap();
    let elapsed2 = start2.elapsed();
    assert_eq!(children.len(), 50);
    eprintln!("perf_get_children (50 children): {elapsed2:?}");
}

#[tokio::test]
async fn perf_concurrent_worker_claims() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    // Create 100 worker tasks.
    for i in 0..100 {
        let task = WorkerTask {
            id: Uuid::now_v7(),
            instance_id: inst_id,
            block_id: BlockId::new(format!("step_{i}")),
            handler_name: "batch_handler".into(),
            queue_name: None,
            requirements: orch8_types::continuity::CapsuleRequirements::default(),
            params: json!({"index": i}),
            context: json!({}),
            attempt: 1,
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
            created_at: Utc::now(),
            effect_id: None,
            continuity_epoch: None,
            heartbeat_timeout_secs: None,
            wait_for_callback: false,
            lease_secs: None,
            carries_credentials: false,
            claimed_runtime_kind: None,
        };
        s.create_worker_task(&task).await.unwrap();
    }

    // Simulate 5 workers each claiming 20.
    let start = std::time::Instant::now();
    let mut total_claimed = 0;
    for w in 0..5 {
        let claimed = s
            .claim_worker_tasks("batch_handler", &format!("worker-{w}"), 20)
            .await
            .unwrap();
        total_claimed += claimed.len();
    }
    let elapsed = start.elapsed();

    assert_eq!(total_claimed, 100);
    eprintln!("perf_concurrent_worker_claims (100 tasks, 5 workers): {elapsed:?}");
}

// ===========================================================================
// Context Management
// ===========================================================================
//
// These tests cover the public surface of context storage against the
// documented semantics in `docs/CONTEXT_MANAGEMENT.md`:
//
//   * `update_instance_context` — full replacement of all four sections
//   * `merge_context_data`     — per-key update of `context.data`
//   * round-trip fidelity across Serialize/Deserialize via the DB
//   * concurrency behaviour of `merge_context_data` on disjoint keys
//
// All tests run against SQLite in-memory. The Postgres implementation is
// validated separately by e2e tests; the backend-agnostic invariants above
// are what the tests here target.

#[tokio::test]
async fn context_round_trip_all_sections() {
    // Writing every section at create-time and reading it back must preserve
    // each section byte-for-byte. This guards against silent column truncation
    // or default-serialization skipping non-empty fields.
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context = ExecutionContext {
        data: json!({"user": {"email": "a@b.co"}, "counter": 7}),
        config: json!({"db": "postgres", "region": "sa-east-1"}),
        audit: vec![AuditEntry {
            timestamp: Utc::now(),
            event: "started".into(),
            details: json!({"by": "api"}),
        }],
        runtime: RuntimeContext {
            current_step: Some(BlockId::new("s1")),
            attempt: 3,
            started_at: Some(Utc::now()),
            current_step_started_at: None,
            resource_key: None,
            instance_id: None,
            run_id: None,
            total_steps_executed: 0,
            dry_run: false,
            dry_run_auto_approve: false,
            traceparent: None,
        },
    };
    s.create_instance(&inst).await.unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data, inst.context.data);
    assert_eq!(back.context.config, inst.context.config);
    assert_eq!(back.context.audit.len(), 1);
    assert_eq!(back.context.audit[0].event, "started");
    assert_eq!(back.context.runtime.attempt, 3);
    assert_eq!(back.context.runtime.current_step, Some(BlockId::new("s1")));
}

#[tokio::test]
async fn update_instance_context_is_full_replacement() {
    // Per `docs/CONTEXT_MANAGEMENT.md` §5.2, `update_instance_context`
    // overwrites the entire column. Fields present before but absent in the
    // new value must not survive.
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({"keep_me": 1, "drop_me": 2});
    inst.context.config = json!({"env": "prod"});
    s.create_instance(&inst).await.unwrap();

    // Replace with a context that only has data.new.
    let replacement = ExecutionContext {
        data: json!({"new": "state"}),
        config: json!({}),
        audit: vec![],
        runtime: RuntimeContext::default(),
    };
    s.update_instance_context(inst.id, &replacement)
        .await
        .unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data, json!({"new": "state"}));
    // Previous `config.env` must be gone — this is replacement, not merge.
    assert!(back.context.config.get("env").is_none());
}

#[tokio::test]
async fn update_instance_context_externalized_swaps_markers_and_persists_refs() {
    use orch8_storage::externalizing::{REF_KEY, is_marker};

    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({});
    s.create_instance(&inst).await.unwrap();

    // One small field stays inline, one big field must externalize.
    let big_payload = json!({ "blob": "x".repeat(2_000) });
    let ctx = ExecutionContext {
        data: json!({
            "small": "tiny",
            "big": big_payload.clone(),
        }),
        config: json!({}),
        audit: vec![],
        runtime: RuntimeContext::default(),
    };
    s.update_instance_context_externalized(inst.id, &ctx, 1024)
        .await
        .unwrap();

    // Reload the instance — inline field is verbatim, large field is a marker.
    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["small"], json!("tiny"));
    assert!(is_marker(&back.context.data["big"]));

    // The marker's ref_key must resolve via externalized_state to the full payload.
    let ref_key = back.context.data["big"][REF_KEY]
        .as_str()
        .unwrap()
        .to_string();
    let fetched = async {
        s.resources()?
            .get_externalized_state(inst.id, &ref_key)
            .await
    }
    .await
    .unwrap();
    assert_eq!(fetched, Some(big_payload));
}

#[tokio::test]
async fn update_instance_context_externalized_threshold_zero_is_passthrough() {
    // threshold_bytes == 0 short-circuits — no field is ever large enough
    // to externalize, so the call must behave identically to
    // update_instance_context (full inline replace, no externalized_state rows).
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let inst = make_instance("t1", seq.id);
    s.create_instance(&inst).await.unwrap();

    let ctx = ExecutionContext {
        data: json!({ "inline": "y".repeat(5_000) }),
        config: json!({}),
        audit: vec![],
        runtime: RuntimeContext::default(),
    };
    s.update_instance_context_externalized(inst.id, &ctx, 0)
        .await
        .unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["inline"], json!("y".repeat(5_000)));
}

#[tokio::test]
async fn create_instance_externalized_swaps_markers_and_persists_refs() {
    use orch8_storage::externalizing::{REF_KEY, is_marker};

    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    // Instance born with an already-large `data.big` field — externalization
    // must happen during the INSERT, not a follow-up update.
    let big_payload = json!({ "blob": "x".repeat(2_000) });
    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({
        "small": "tiny",
        "big": big_payload.clone(),
    });

    s.create_instance_externalized(&inst, 1024).await.unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["small"], json!("tiny"));
    assert!(is_marker(&back.context.data["big"]));

    let ref_key = back.context.data["big"][REF_KEY]
        .as_str()
        .unwrap()
        .to_string();
    let fetched = async {
        s.resources()?
            .get_externalized_state(inst.id, &ref_key)
            .await
    }
    .await
    .unwrap();
    assert_eq!(fetched, Some(big_payload));
}

#[tokio::test]
async fn create_instance_externalized_threshold_zero_is_passthrough() {
    // threshold_bytes == 0 means nothing is externalized; the row lands
    // inline and no `externalized_state` records are produced.
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({ "inline": "y".repeat(5_000) });

    s.create_instance_externalized(&inst, 0).await.unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["inline"], json!("y".repeat(5_000)));
}

#[tokio::test]
async fn create_instances_batch_externalized_externalizes_each_instance_independently() {
    use orch8_storage::externalizing::{REF_KEY, is_marker};

    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let big_a = json!({ "blob": "a".repeat(2_000) });
    let big_b = json!({ "blob": "b".repeat(3_000) });

    let mut inst_a = make_instance("t1", seq.id);
    inst_a.context.data = json!({ "tag": "A", "big": big_a.clone() });

    let mut inst_b = make_instance("t1", seq.id);
    inst_b.context.data = json!({ "tag": "B", "big": big_b.clone() });

    let inserted = s
        .create_instances_batch_externalized(&[inst_a.clone(), inst_b.clone()], 1024)
        .await
        .unwrap();
    assert_eq!(inserted, 2);

    for (inst, expected_blob, expected_tag) in [(&inst_a, &big_a, "A"), (&inst_b, &big_b, "B")] {
        let back = s.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(back.context.data["tag"], json!(expected_tag));
        assert!(is_marker(&back.context.data["big"]));

        // Each instance must own its own ref_key (keyed by its own id).
        let ref_key = back.context.data["big"][REF_KEY]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            ref_key.starts_with(&inst.id.into_uuid().to_string()),
            "ref_key {ref_key:?} must be scoped to instance {}",
            inst.id.into_uuid()
        );
        let fetched = async {
            s.resources()?
                .get_externalized_state(inst.id, &ref_key)
                .await
        }
        .await
        .unwrap();
        assert_eq!(fetched.as_ref(), Some(expected_blob));
    }
}

#[tokio::test]
async fn create_instances_batch_externalized_empty_input_is_noop() {
    let s = store().await;
    let inserted = s
        .create_instances_batch_externalized(&[], 1024)
        .await
        .unwrap();
    assert_eq!(inserted, 0);
}

#[tokio::test]
async fn merge_context_data_preserves_other_sections() {
    // `merge_context_data` updates only a key under `context.data`. It must
    // NOT touch `context.config`, `context.audit`, or `context.runtime`.
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context = ExecutionContext {
        data: json!({"a": 1}),
        config: json!({"cfg_key": "cfg_val"}),
        audit: vec![AuditEntry {
            timestamp: Utc::now(),
            event: "pre_merge".into(),
            details: json!({}),
        }],
        runtime: RuntimeContext {
            current_step: Some(BlockId::new("step-1")),
            attempt: 2,
            started_at: None,
            current_step_started_at: None,
            resource_key: None,
            instance_id: None,
            run_id: None,
            total_steps_executed: 0,
            dry_run: false,
            dry_run_auto_approve: false,
            traceparent: None,
        },
    };
    s.create_instance(&inst).await.unwrap();

    s.merge_context_data(inst.id, "b", &json!(99))
        .await
        .unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["a"], 1, "existing key must survive");
    assert_eq!(back.context.data["b"], 99, "new key must be written");
    assert_eq!(back.context.config["cfg_key"], "cfg_val");
    assert_eq!(back.context.audit.len(), 1);
    assert_eq!(back.context.audit[0].event, "pre_merge");
    assert_eq!(back.context.runtime.attempt, 2);
}

#[tokio::test]
async fn merge_context_data_overwrites_same_key() {
    // Repeated merges of the same key must overwrite, not accumulate or nest.
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({});
    s.create_instance(&inst).await.unwrap();

    s.merge_context_data(inst.id, "k", &json!("v1"))
        .await
        .unwrap();
    s.merge_context_data(inst.id, "k", &json!("v2"))
        .await
        .unwrap();
    s.merge_context_data(inst.id, "k", &json!({"nested": true}))
        .await
        .unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["k"], json!({"nested": true}));
}

#[tokio::test]
async fn merge_context_data_accepts_complex_values() {
    // Values can be arbitrary JSON — objects, arrays, null, numbers.
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({});
    s.create_instance(&inst).await.unwrap();

    s.merge_context_data(inst.id, "obj", &json!({"a": [1, 2, 3]}))
        .await
        .unwrap();
    s.merge_context_data(inst.id, "arr", &json!([true, false, null]))
        .await
        .unwrap();
    s.merge_context_data(inst.id, "nil", &json!(null))
        .await
        .unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["obj"]["a"][2], 3);
    assert_eq!(back.context.data["arr"][0], true);
    assert!(back.context.data["nil"].is_null());
}

#[tokio::test]
async fn merge_context_data_serialized_disjoint_keys() {
    // Sequentially merging many disjoint keys must produce a context that
    // contains all of them. (Intra-process concurrent writes would need a
    // multi-thread runtime; SQLite serializes writers at the file level, so
    // this sequential form is the portable correctness check — the same
    // property that a concurrent stream would assert.)
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({});
    s.create_instance(&inst).await.unwrap();

    for i in 0..25 {
        s.merge_context_data(inst.id, &format!("k{i}"), &json!(i))
            .await
            .unwrap();
    }

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    let obj = back.context.data.as_object().expect("data must be object");
    for i in 0..25 {
        assert_eq!(obj[&format!("k{i}")], json!(i));
    }
    assert_eq!(obj.len(), 25);
}

#[tokio::test]
async fn merge_context_data_on_missing_instance_is_noop() {
    // Merging into a non-existent instance must not error or create a row.
    // The SQLite RMW path short-circuits on the initial SELECT; Postgres'
    // UPDATE naturally affects 0 rows.
    let s = store().await;
    let missing = InstanceId::new();
    let res = s.merge_context_data(missing, "k", &json!("v")).await;
    assert!(res.is_ok(), "missing instance must be a silent noop");
    assert!(s.get_instance(missing).await.unwrap().is_none());
}

#[tokio::test]
async fn context_filtered_helper_is_used_correctly() {
    // Smoke test that `ExecutionContext::filtered` is wired into the
    // scheduler's fast path. We can't drive the scheduler from a storage
    // test, but we can at least verify the filter semantics hold with the
    // real struct layout the engine uses.
    use orch8_types::sequence::{ContextAccess, FieldAccess};

    let ctx = ExecutionContext {
        data: json!({"secret": "x"}),
        config: json!({"endpoint": "https://api"}),
        audit: vec![AuditEntry {
            timestamp: Utc::now(),
            event: "ev".into(),
            details: json!({}),
        }],
        runtime: RuntimeContext {
            attempt: 7,
            ..RuntimeContext::default()
        },
    };

    let no_data = ContextAccess {
        data: FieldAccess::NONE,
        config: true,
        audit: true,
        runtime: true,
    };
    let f = ctx.filtered(&no_data);
    assert_eq!(f.data, json!({}));
    assert_eq!(f.config["endpoint"], "https://api");
    assert_eq!(f.audit.len(), 1);
    assert_eq!(f.runtime.attempt, 7);

    let only_data = ContextAccess {
        data: FieldAccess::ALL,
        config: false,
        audit: false,
        runtime: false,
    };
    let f = ctx.filtered(&only_data);
    assert_eq!(f.data["secret"], "x");
    assert_eq!(f.config, json!({}));
    assert!(f.audit.is_empty());
    assert_eq!(f.runtime.attempt, 0);
}

#[tokio::test]
async fn merge_context_data_does_not_clobber_nested_object() {
    // When `context.data.user` is `{"name": "a"}`, merging key "user" with
    // `{"email": "x"}` replaces the whole value. The merge is key-level,
    // not deep. This test pins the documented semantics so future changes
    // that switch to a deep-merge have to update the docs intentionally.
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.context.data = json!({"user": {"name": "a"}});
    s.create_instance(&inst).await.unwrap();

    s.merge_context_data(inst.id, "user", &json!({"email": "x"}))
        .await
        .unwrap();

    let back = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(back.context.data["user"], json!({"email": "x"}));
    assert!(
        back.context.data["user"].get("name").is_none(),
        "key-level replacement must drop sibling fields"
    );
}

#[tokio::test]
async fn context_access_filter_enforced_on_tree_path() {
    // The gap documented in Bug §8.3 (tree path not filtering context_access)
    // is now fixed in handlers/step_block.rs via `context_for_step`. The
    // tree-path context_access enforcement is exercised by the e2e suite;
    // this test validates the underlying `filtered()` method that both
    // paths rely on.
    use orch8_types::context::{ExecutionContext, RuntimeContext};
    use orch8_types::sequence::{ContextAccess, FieldAccess};
    let ctx = ExecutionContext {
        data: json!({ "user_email": "a@b.c", "user_name": "Alice", "token": "secret" }),
        config: json!({}),
        audit: vec![],
        runtime: RuntimeContext::default(),
    };
    let access = ContextAccess {
        data: FieldAccess::Fields {
            fields: vec!["user_email".to_string()],
        },
        config: false,
        audit: false,
        runtime: false,
    };
    let filtered = ctx.filtered(&access);
    assert_eq!(filtered.data["user_email"], json!("a@b.c"));
    assert!(filtered.data.get("user_name").is_none());
    assert!(filtered.data.get("token").is_none());
}

// ===========================================================================
// Rate Limiting (TEST_PLAN 263-265)
// ===========================================================================

#[tokio::test]
async fn rate_limit_under_threshold_returns_allowed() {
    let s = store().await;
    let now = Utc::now();
    let tenant = TenantId::unchecked("rl_under");
    let key = ResourceKey::new("endpoint:a");

    s.upsert_rate_limit(&RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        resource_key: key.clone(),
        max_count: 5,
        window_seconds: 60,
        current_count: 0,
        window_start: now,
    })
    .await
    .unwrap();

    // A single call under the threshold is Allowed.
    let check = s.check_rate_limit(&tenant, &key, now).await.unwrap();
    assert!(matches!(check, RateLimitCheck::Allowed));
}

#[tokio::test]
async fn rate_limit_at_threshold_returns_exceeded_with_retry_after() {
    let s = store().await;
    let now = Utc::now();
    let tenant = TenantId::unchecked("rl_at");
    let key = ResourceKey::new("endpoint:b");

    s.upsert_rate_limit(&RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        resource_key: key.clone(),
        max_count: 2,
        window_seconds: 30,
        current_count: 0,
        window_start: now,
    })
    .await
    .unwrap();

    // Consume the full budget.
    for _ in 0..2 {
        let c = s.check_rate_limit(&tenant, &key, now).await.unwrap();
        assert!(matches!(c, RateLimitCheck::Allowed));
    }

    // Next call must be Exceeded with a retry_after inside the window.
    let check = s.check_rate_limit(&tenant, &key, now).await.unwrap();
    match check {
        RateLimitCheck::Exceeded { retry_after } => {
            let expected_max = now + Duration::seconds(30);
            assert!(retry_after > now);
            assert!(retry_after <= expected_max + Duration::seconds(1));
        }
        RateLimitCheck::Allowed => panic!("expected Exceeded"),
    }
}

#[tokio::test]
async fn upsert_rate_limit_updates_window_on_conflict() {
    let s = store().await;
    let now = Utc::now();
    let tenant = TenantId::unchecked("rl_up");
    let key = ResourceKey::new("endpoint:c");

    s.upsert_rate_limit(&RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        resource_key: key.clone(),
        max_count: 1,
        window_seconds: 60,
        current_count: 0,
        window_start: now,
    })
    .await
    .unwrap();

    // Consume the single slot so we're at capacity.
    let c = s.check_rate_limit(&tenant, &key, now).await.unwrap();
    assert!(matches!(c, RateLimitCheck::Allowed));
    let c = s.check_rate_limit(&tenant, &key, now).await.unwrap();
    assert!(matches!(c, RateLimitCheck::Exceeded { .. }));

    // Upsert with a bigger budget; same (tenant, resource_key) conflicts and
    // max_count/window_seconds should be updated (see ON CONFLICT DO UPDATE).
    s.upsert_rate_limit(&RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        resource_key: key.clone(),
        max_count: 10,
        window_seconds: 60,
        current_count: 0,
        window_start: now,
    })
    .await
    .unwrap();

    // With raised limit, the next check must be Allowed again.
    let c = s.check_rate_limit(&tenant, &key, now).await.unwrap();
    assert!(matches!(c, RateLimitCheck::Allowed));
}

// ===========================================================================
// Concurrency (TEST_PLAN 266-270)
// ===========================================================================

#[tokio::test]
async fn count_running_by_concurrency_key_accurate() {
    let s = store().await;
    let seq = make_sequence("t_cc");
    s.create_sequence(&seq).await.unwrap();

    let key = "payment:user:1";

    // Seed: 2 Running + 1 Scheduled (must not be counted) + 1 Completed (skip).
    for state in [
        InstanceState::Running,
        InstanceState::Running,
        InstanceState::Scheduled,
        InstanceState::Completed,
    ] {
        let mut inst = make_instance("t_cc", seq.id);
        inst.state = state;
        inst.concurrency_key = Some(key.into());
        s.create_instance(&inst).await.unwrap();
    }

    let count = s
        .count_running_by_concurrency_key("t_cc", key)
        .await
        .unwrap();
    assert_eq!(count, 2);

    // An unrelated key returns 0.
    assert_eq!(
        s.count_running_by_concurrency_key("t_cc", "does-not-exist")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn concurrency_position_returns_queue_position() {
    let s = store().await;
    let seq = make_sequence("t_pos");
    s.create_sequence(&seq).await.unwrap();
    let key = "q:shared";

    // Three running instances on the same key. Positions are 1-based and
    // FIFO by (created_at, id).
    let mut ids = Vec::new();
    for _ in 0..3 {
        let mut inst = make_instance("t_pos", seq.id);
        inst.state = InstanceState::Running;
        inst.concurrency_key = Some(key.into());
        // Space out created_at so ordering is deterministic.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        inst.created_at = Utc::now();
        s.create_instance(&inst).await.unwrap();
        ids.push(inst.id);
    }

    let positions: Vec<i64> = {
        let mut ps = Vec::new();
        for id in &ids {
            ps.push(s.concurrency_position(*id, key).await.unwrap());
        }
        ps
    };
    assert_eq!(positions, vec![1, 2, 3]);

    // An instance not running under this key returns 0 (absent).
    let foreign = make_instance("t_pos", seq.id);
    assert_eq!(s.concurrency_position(foreign.id, key).await.unwrap(), 0);
}

#[tokio::test]
async fn concurrency_count_empty_for_unused_key() {
    // Item 268: instances without a concurrency_key must not be counted
    // against any key, so there's no implicit limit applied.
    let s = store().await;
    let seq = make_sequence("t_nokey");
    s.create_sequence(&seq).await.unwrap();

    for _ in 0..5 {
        let mut inst = make_instance("t_nokey", seq.id);
        inst.state = InstanceState::Running;
        inst.concurrency_key = None;
        s.create_instance(&inst).await.unwrap();
    }

    // Querying any key returns 0 because none of these rows set it.
    assert_eq!(
        s.count_running_by_concurrency_key("t_nokey", "anything")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn max_concurrency_zero_blocks_all_positions() {
    // Item 269: when max_concurrency=0, every candidate's position > max,
    // meaning it must defer. Storage reports the true queue position; the
    // scheduler's comparison `position > max` enforces "blocks all".
    let s = store().await;
    let seq = make_sequence("t_zero");
    s.create_sequence(&seq).await.unwrap();
    let key = "q:zero";

    let mut inst = make_instance("t_zero", seq.id);
    inst.state = InstanceState::Running;
    inst.concurrency_key = Some(key.into());
    inst.max_concurrency = Some(0);
    s.create_instance(&inst).await.unwrap();

    let pos = s.concurrency_position(inst.id, key).await.unwrap();
    // Position is 1 (first in queue) — strictly greater than max=0, which is
    // the defer condition.
    assert_eq!(pos, 1);
    assert!(i64::from(inst.max_concurrency.unwrap()) < pos);
}

#[tokio::test]
async fn concurrent_claims_with_same_key_are_serialized() {
    // Item 270: two tasks race to claim/update on the same concurrency key;
    // the storage layer must not double-count. We verify that after parallel
    // writes land, the count matches the number of rows written — i.e. no
    // lost updates.
    let s = std::sync::Arc::new(store().await);
    let seq = make_sequence("t_race");
    s.create_sequence(&seq).await.unwrap();
    let key = "q:race";

    let mut handles = Vec::new();
    for _ in 0..8 {
        let s = s.clone();
        let seq_id = seq.id;
        let key = key.to_string();
        handles.push(tokio::spawn(async move {
            let mut inst = make_instance("t_race", seq_id);
            inst.state = InstanceState::Running;
            inst.concurrency_key = Some(key);
            s.create_instance(&inst).await.unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let count = s
        .count_running_by_concurrency_key("t_race", key)
        .await
        .unwrap();
    assert_eq!(count, 8, "each parallel claim contributed exactly once");
}

// ===========================================================================
// Cron storage (TEST_PLAN 260-261)
// ===========================================================================

#[tokio::test]
async fn cron_claim_due_and_update_fire_times() {
    let s = store().await;
    let seq = make_sequence("t_cron");
    s.create_sequence(&seq).await.unwrap();

    let now = Utc::now();
    let past = now - Duration::seconds(5);
    let future = now + Duration::hours(1);

    let schedule = CronSchedule {
        id: Uuid::now_v7(),
        tenant_id: TenantId::unchecked("t_cron"),
        namespace: Namespace::new("default"),
        sequence_id: seq.id,
        cron_expr: "0 * * * * * *".into(),
        timezone: "UTC".into(),
        enabled: true,
        metadata: json!({}),
        overlap_policy: orch8_types::cron::OverlapPolicy::default(),
        skipped_fires: 0,
        last_skipped_at: None,
        last_triggered_at: None,
        next_fire_at: Some(past),
        created_at: now,
        updated_at: now,
    };
    s.create_cron_schedule(&schedule).await.unwrap();

    // Due now — must be returned.
    let due = s.claim_due_cron_schedules(now).await.unwrap();
    assert!(due.iter().any(|c| c.id == schedule.id));

    // Advance fire times; claim with the same `now` again must now skip it.
    s.update_cron_fire_times(schedule.id, now, future)
        .await
        .unwrap();
    let reloaded = s.get_cron_schedule(schedule.id).await.unwrap().unwrap();
    assert_eq!(
        reloaded.last_triggered_at.map(|t| t.timestamp()),
        Some(now.timestamp())
    );
    assert_eq!(
        reloaded.next_fire_at.map(|t| t.timestamp()),
        Some(future.timestamp())
    );

    let due2 = s.claim_due_cron_schedules(now).await.unwrap();
    assert!(!due2.iter().any(|c| c.id == schedule.id));
}

#[tokio::test]
async fn cron_disabled_is_not_claimed() {
    let s = store().await;
    let seq = make_sequence("t_dis");
    s.create_sequence(&seq).await.unwrap();

    let now = Utc::now();
    let past = now - Duration::minutes(1);
    let schedule = CronSchedule {
        id: Uuid::now_v7(),
        tenant_id: TenantId::unchecked("t_dis"),
        namespace: Namespace::new("default"),
        sequence_id: seq.id,
        cron_expr: "0 * * * * * *".into(),
        timezone: "UTC".into(),
        enabled: false,
        metadata: json!({}),
        overlap_policy: orch8_types::cron::OverlapPolicy::default(),
        skipped_fires: 0,
        last_skipped_at: None,
        last_triggered_at: None,
        next_fire_at: Some(past),
        created_at: now,
        updated_at: now,
    };
    s.create_cron_schedule(&schedule).await.unwrap();

    let due = s.claim_due_cron_schedules(now).await.unwrap();
    assert!(
        !due.iter().any(|c| c.id == schedule.id),
        "disabled cron must not be claimed"
    );
}

#[tokio::test]
async fn list_waiting_with_trees_returns_only_waiting_instances() {
    let s = SqliteStorage::in_memory().await.unwrap();

    // One running + one waiting + one completed instance, each with a tree node.
    let waiting = make_instance_in_state("t1", InstanceState::Waiting);
    let running = make_instance_in_state("t1", InstanceState::Running);
    let completed = make_instance_in_state("t1", InstanceState::Completed);
    for inst in [&waiting, &running, &completed] {
        s.create_instance(inst).await.unwrap();
        s.create_execution_node(&ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id: inst.id,
            block_id: BlockId::new("blk1"),
            parent_id: None,
            block_type: BlockType::Step,
            branch_index: None,
            state: match inst.state {
                InstanceState::Waiting => NodeState::Waiting,
                InstanceState::Running => NodeState::Running,
                _ => NodeState::Completed,
            },
            started_at: Some(chrono::Utc::now()),
            completed_at: None,
        })
        .await
        .unwrap();
    }

    let got = s
        .list_waiting_with_trees(
            &InstanceFilter::default(),
            &Pagination {
                offset: 0,
                limit: 100,
                sort_ascending: false,
            },
        )
        .await
        .unwrap();

    assert_eq!(got.len(), 1);
    let (inst, nodes) = &got[0];
    assert_eq!(inst.id, waiting.id);
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].state, NodeState::Waiting);
}

// ===========================================================================
// Batch Reschedule Instances
// ===========================================================================

#[tokio::test]
async fn batch_reschedule_transitions_multiple_instances_to_scheduled() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut a = make_instance("t1", seq.id);
    a.state = InstanceState::Running;
    a.next_fire_at = None;
    let mut b = make_instance("t1", seq.id);
    b.state = InstanceState::Running;
    b.next_fire_at = None;
    s.create_instance(&a).await.unwrap();
    s.create_instance(&b).await.unwrap();

    let fire_at = Utc::now() + Duration::seconds(60);
    s.batch_reschedule_instances(&[a.id, b.id], fire_at)
        .await
        .unwrap();

    let got_a = s.get_instance(a.id).await.unwrap().unwrap();
    let got_b = s.get_instance(b.id).await.unwrap().unwrap();
    assert_eq!(got_a.state, InstanceState::Scheduled);
    assert_eq!(got_b.state, InstanceState::Scheduled);
    assert!(got_a.next_fire_at.is_some());
    assert!(got_b.next_fire_at.is_some());
}

#[tokio::test]
async fn batch_reschedule_empty_slice_is_noop() {
    let s = store().await;
    let fire_at = Utc::now() + Duration::seconds(60);
    s.batch_reschedule_instances(&[], fire_at).await.unwrap();
}

#[tokio::test]
async fn batch_reschedule_single_instance() {
    let s = store().await;
    let seq = make_sequence("t1");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t1", seq.id);
    inst.state = InstanceState::Running;
    s.create_instance(&inst).await.unwrap();

    let fire_at = Utc::now() + Duration::seconds(120);
    s.batch_reschedule_instances(&[inst.id], fire_at)
        .await
        .unwrap();

    let got = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(got.state, InstanceState::Scheduled);
    assert!(got.next_fire_at.is_some());
}

// ===========================================================================
// H4 — Pagination limit enforcement
// ===========================================================================

#[tokio::test]
async fn list_cron_schedules_respects_limit() {
    let s = store().await;
    let seq = make_sequence("t_lim");
    s.create_sequence(&seq).await.unwrap();
    let now = Utc::now();

    for i in 0..5 {
        let schedule = CronSchedule {
            id: Uuid::now_v7(),
            tenant_id: TenantId::unchecked("t_lim"),
            namespace: Namespace::new("default"),
            sequence_id: seq.id,
            cron_expr: format!("{i} * * * *"),
            timezone: "UTC".into(),
            enabled: true,
            metadata: json!({}),
            overlap_policy: orch8_types::cron::OverlapPolicy::default(),
            skipped_fires: 0,
            last_skipped_at: None,
            last_triggered_at: None,
            next_fire_at: Some(now),
            created_at: now,
            updated_at: now,
        };
        s.create_cron_schedule(&schedule).await.unwrap();
    }

    let all = s
        .list_cron_schedules(Some(&TenantId::unchecked("t_lim")), 100)
        .await
        .unwrap();
    assert_eq!(all.len(), 5);

    let limited = s
        .list_cron_schedules(Some(&TenantId::unchecked("t_lim")), 3)
        .await
        .unwrap();
    assert_eq!(limited.len(), 3, "limit must cap result count");
}

#[tokio::test]
async fn list_checkpoints_respects_limit() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    for _ in 0..5 {
        let cp = Checkpoint {
            id: Uuid::now_v7(),
            instance_id: inst_id,
            checkpoint_data: json!({"k": "v"}),
            created_at: Utc::now(),
        };
        async { s.resources()?.save_checkpoint(&cp).await }
            .await
            .unwrap();
    }

    let all = async { s.resources()?.list_checkpoints(inst_id, 100).await }
        .await
        .unwrap();
    assert_eq!(all.len(), 5);

    let limited = async { s.resources()?.list_checkpoints(inst_id, 2).await }
        .await
        .unwrap();
    assert_eq!(limited.len(), 2, "limit must cap checkpoint count");
}

#[tokio::test]
async fn list_triggers_respects_limit() {
    let s = store().await;
    let now = Utc::now();

    for i in 0..5 {
        let trigger = orch8_types::trigger::TriggerDef {
            slug: format!("trig-{i}"),
            sequence_name: "seq".into(),
            version: None,
            tenant_id: TenantId::unchecked("t_trig"),
            namespace: "default".into(),
            enabled: true,
            secret: None,
            trigger_type: orch8_types::trigger::TriggerType::Webhook,
            config: json!({}),
            created_at: now,
            updated_at: now,
        };
        s.create_trigger(&trigger).await.unwrap();
    }

    let all = s
        .list_triggers(Some(&TenantId::unchecked("t_trig")), 100)
        .await
        .unwrap();
    assert_eq!(all.len(), 5);

    let limited = s
        .list_triggers(Some(&TenantId::unchecked("t_trig")), 2)
        .await
        .unwrap();
    assert_eq!(limited.len(), 2, "limit must cap trigger count");
}

#[tokio::test]
async fn list_credentials_respects_limit() {
    let s = store().await;
    let now = Utc::now();

    for i in 0..5 {
        let cred = orch8_types::credential::CredentialDef {
            id: Uuid::now_v7().to_string(),
            tenant_id: "t_cred".into(),
            name: format!("cred-{i}"),
            kind: orch8_types::credential::CredentialKind::ApiKey,
            value: orch8_types::config::SecretString::new(format!("val-{i}")),
            expires_at: None,
            refresh_url: None,
            refresh_token: None,
            enabled: true,
            description: None,
            created_at: now,
            updated_at: now,
        };
        s.create_credential(&cred).await.unwrap();
    }

    let all = s
        .list_credentials(Some(&TenantId::unchecked("t_cred")), 100)
        .await
        .unwrap();
    assert_eq!(all.len(), 5);

    let limited = s
        .list_credentials(Some(&TenantId::unchecked("t_cred")), 2)
        .await
        .unwrap();
    assert_eq!(limited.len(), 2, "limit must cap credential count");
}

// ===========================================================================
// H6 — Atomic worker retry
// ===========================================================================

#[tokio::test]
async fn retry_worker_task_atomically_replaces_task() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let mut instance = s.get_instance(inst_id).await.unwrap().unwrap();
    instance.context.runtime.run_id = Some(Uuid::new_v4().to_string());
    instance.context.runtime.current_step = Some(BlockId::new("step1"));
    instance.context.runtime.current_step_started_at = Some(Utc::now());
    s.update_instance_context(inst_id, &instance.context)
        .await
        .unwrap();

    let node_id = ExecutionNodeId::new();
    let node = ExecutionNode {
        id: node_id,
        instance_id: inst_id,
        block_id: BlockId::new("step1"),
        parent_id: None,
        block_type: BlockType::Step,
        branch_index: None,
        state: NodeState::Running,
        started_at: Some(Utc::now()),
        completed_at: None,
    };
    s.create_execution_node(&node).await.unwrap();

    let old_task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step1"),
        handler_name: "h".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 0,
        timeout_ms: None,
        state: WorkerTaskState::Failed,
        worker_id: Some("w1".into()),
        claimed_at: Some(Utc::now()),
        heartbeat_at: None,
        claim_epoch: 0,
        resume_checkpoint: None,
        checkpoint_seq: 0,
        completed_at: Some(Utc::now()),
        output: None,
        error_message: Some("boom".into()),
        error_retryable: Some(true),
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };
    s.create_worker_task(&old_task).await.unwrap();

    let new_task = WorkerTask {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step1"),
        handler_name: "h".into(),
        queue_name: None,
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 1,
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
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    };

    let fire_at = Utc::now() + Duration::seconds(5);
    s.retry_worker_task(old_task.id, &new_task, Some(node_id), inst_id, fire_at)
        .await
        .unwrap();

    // Old task deleted
    assert!(s.get_worker_task(old_task.id).await.unwrap().is_none());

    // New task exists and is pending
    let got = s.get_worker_task(new_task.id).await.unwrap().unwrap();
    assert_eq!(got.attempt, 1);
    assert!(matches!(got.state, WorkerTaskState::Pending));

    // Node reset to Pending
    let tree = s.get_execution_tree(inst_id).await.unwrap();
    let n = tree.iter().find(|n| n.id == node_id).unwrap();
    assert_eq!(n.state, NodeState::Pending);

    // Instance rescheduled
    let inst = s.get_instance(inst_id).await.unwrap().unwrap();
    assert_eq!(inst.state, InstanceState::Scheduled);
    assert!(inst.next_fire_at.is_some());
}

// ===========================================================================
// M8 — save_output_and_transition sets completed_at
// ===========================================================================

#[tokio::test]
async fn save_output_and_transition_sets_completed_at() {
    let s = store().await;
    let seq = make_sequence("t_m8");
    s.create_sequence(&seq).await.unwrap();

    let mut inst = make_instance("t_m8", seq.id);
    // Unclaimed compatibility completion is allowed for parked work only.
    // Running work must use the claim-fenced command.
    inst.state = InstanceState::Waiting;
    s.create_instance(&inst).await.unwrap();

    let node_id = ExecutionNodeId::new();
    let node = ExecutionNode {
        id: node_id,
        instance_id: inst.id,
        block_id: BlockId::new("s1"),
        parent_id: None,
        block_type: BlockType::Step,
        branch_index: None,
        state: NodeState::Running,
        started_at: Some(Utc::now()),
        completed_at: None,
    };
    s.create_execution_node(&node).await.unwrap();

    let output = BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst.id,
        block_id: BlockId::new("s1"),
        output: json!({"result": "ok"}),
        output_ref: None,
        output_size: 10,
        attempt: 1,
        created_at: Utc::now(),
    };

    s.save_output_complete_node_and_transition(
        &output,
        node_id,
        inst.id,
        InstanceState::Scheduled,
        Some(Utc::now()),
    )
    .await
    .unwrap();

    let tree = s.get_execution_tree(inst.id).await.unwrap();
    let n = tree.iter().find(|n| n.id == node_id).unwrap();
    assert_eq!(n.state, NodeState::Completed);
    assert!(
        n.completed_at.is_some(),
        "completed_at must be set when node transitions to Completed"
    );
}

// M9 — FK cascade tested in orch8-storage/src/sqlite/fk_cascade.rs (needs pool access)

// ===========================================================================
// H2 — Cron claim_due idempotency (double-claim returns empty)
// ===========================================================================

#[tokio::test]
async fn cron_claim_due_is_idempotent() {
    let s = store().await;
    let seq = make_sequence("t_idemp");
    s.create_sequence(&seq).await.unwrap();

    let now = Utc::now();
    let past = now - Duration::seconds(5);

    let schedule = CronSchedule {
        id: Uuid::now_v7(),
        tenant_id: TenantId::unchecked("t_idemp"),
        namespace: Namespace::new("default"),
        sequence_id: seq.id,
        cron_expr: "0 * * * *".into(),
        timezone: "UTC".into(),
        enabled: true,
        metadata: json!({}),
        overlap_policy: orch8_types::cron::OverlapPolicy::default(),
        skipped_fires: 0,
        last_skipped_at: None,
        last_triggered_at: None,
        next_fire_at: Some(past),
        created_at: now,
        updated_at: now,
    };
    s.create_cron_schedule(&schedule).await.unwrap();

    // First claim succeeds
    let due1 = s.claim_due_cron_schedules(now).await.unwrap();
    assert_eq!(due1.len(), 1);

    // Second claim with same `now` must return empty (already triggered)
    let due2 = s.claim_due_cron_schedules(now).await.unwrap();
    assert!(
        due2.is_empty(),
        "second claim must be empty — schedule already triggered"
    );
}

// ===========================================================================
// update_instance_context_cas
// ===========================================================================

#[tokio::test]
async fn update_instance_context_cas_succeeds_with_matching_timestamp() {
    let s = store().await;
    let seq = make_sequence("t_cas");
    s.create_sequence(&seq).await.unwrap();
    let inst = make_instance("t_cas", seq.id);
    s.create_instance(&inst).await.unwrap();

    let original = s.get_instance(inst.id).await.unwrap().unwrap();
    let mut ctx = original.context.clone();
    ctx.data = json!({"new_key": "value"});

    let ok = s
        .update_instance_context_cas(inst.id, &ctx, original.updated_at)
        .await
        .unwrap();
    assert!(ok, "CAS must succeed when updated_at matches");

    let after = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(after.context.data, json!({"new_key": "value"}));
}

#[tokio::test]
async fn update_instance_context_cas_fails_on_stale_timestamp() {
    let s = store().await;
    let seq = make_sequence("t_cas2");
    s.create_sequence(&seq).await.unwrap();
    let inst = make_instance("t_cas2", seq.id);
    s.create_instance(&inst).await.unwrap();

    // Do a normal update to bump updated_at
    let original = s.get_instance(inst.id).await.unwrap().unwrap();
    let mut ctx = original.context.clone();
    ctx.data = json!({"first": true});
    s.update_instance_context(inst.id, &ctx).await.unwrap();

    // Try CAS with the old timestamp — must fail
    let mut ctx2 = original.context.clone();
    ctx2.data = json!({"stale": true});
    let ok = s
        .update_instance_context_cas(inst.id, &ctx2, original.updated_at)
        .await
        .unwrap();
    assert!(
        !ok,
        "CAS must fail when updated_at has changed since the read"
    );

    // Data must still be from the first update, not the stale write
    let after = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(after.context.data, json!({"first": true}));
}

#[tokio::test]
async fn increment_total_steps_bumps_counter_and_preserves_data() {
    let s = store().await;
    let mut inst = make_instance("t1", SequenceId::new());
    inst.context.data = json!({"keep": "me"});
    inst.context.runtime.total_steps_executed = 0;
    s.create_instance(&inst).await.unwrap();

    // Each call returns the new running total.
    assert_eq!(s.increment_total_steps(inst.id).await.unwrap(), 1);
    assert_eq!(s.increment_total_steps(inst.id).await.unwrap(), 2);
    assert_eq!(s.increment_total_steps(inst.id).await.unwrap(), 3);

    // The counter is persisted and context.data is untouched (the increment
    // must not clobber concurrent data mutations).
    let after = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(after.context.runtime.total_steps_executed, 3);
    assert_eq!(after.context.data, json!({"keep": "me"}));
}

#[tokio::test]
async fn increment_total_steps_returns_zero_for_missing_instance() {
    let s = store().await;
    let missing = InstanceId::new();
    assert_eq!(s.increment_total_steps(missing).await.unwrap(), 0);
}

// ---------------------------------------------------------------------------
// Trigger poll state (activepieces_poll)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn trigger_poll_state_upsert_get_round_trip() {
    use orch8_types::trigger::TriggerPollState;

    let s = store().await;

    // Unknown slug → None.
    assert!(s.get_trigger_poll_state("nope").await.unwrap().is_none());

    let now = Utc::now();
    let state = TriggerPollState {
        slug: "poller".into(),
        state: json!({"lastPoll": 123, "ids": ["a", "b"]}),
        last_poll_at: Some(now),
        last_error: None,
        consecutive_failures: 0,
        updated_at: now,
    };
    s.upsert_trigger_poll_state(&state).await.unwrap();

    let got = s
        .get_trigger_poll_state("poller")
        .await
        .unwrap()
        .expect("state row");
    assert_eq!(got.slug, "poller");
    assert_eq!(got.state, json!({"lastPoll": 123, "ids": ["a", "b"]}));
    assert!(got.last_error.is_none());
    assert_eq!(got.consecutive_failures, 0);
    assert!(got.last_poll_at.is_some());

    // Upsert replaces in place (cursor advance + failure bookkeeping).
    let updated = TriggerPollState {
        slug: "poller".into(),
        state: json!({"lastPoll": 456}),
        last_poll_at: Some(Utc::now()),
        last_error: Some("upstream 503".into()),
        consecutive_failures: 2,
        updated_at: Utc::now(),
    };
    s.upsert_trigger_poll_state(&updated).await.unwrap();

    let got = s.get_trigger_poll_state("poller").await.unwrap().unwrap();
    assert_eq!(got.state, json!({"lastPoll": 456}));
    assert_eq!(got.last_error.as_deref(), Some("upstream 503"));
    assert_eq!(got.consecutive_failures, 2);
}

#[tokio::test]
async fn delete_trigger_removes_poll_state() {
    use orch8_types::trigger::{TriggerDef, TriggerPollState, TriggerType};

    let s = store().await;
    let now = Utc::now();

    s.create_trigger(&TriggerDef {
        slug: "poll-trig".into(),
        sequence_name: "seq".into(),
        version: None,
        tenant_id: TenantId::unchecked("t1"),
        namespace: "default".into(),
        enabled: true,
        secret: None,
        trigger_type: TriggerType::ActivepiecesPoll,
        config: json!({"piece": "stripe", "trigger": "t"}),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    s.upsert_trigger_poll_state(&TriggerPollState {
        slug: "poll-trig".into(),
        state: json!({"cursor": 1}),
        last_poll_at: None,
        last_error: None,
        consecutive_failures: 0,
        updated_at: now,
    })
    .await
    .unwrap();

    s.delete_trigger("poll-trig").await.unwrap();
    assert!(s.get_trigger(None, "poll-trig").await.unwrap().is_none());
    assert!(
        s.get_trigger_poll_state("poll-trig")
            .await
            .unwrap()
            .is_none(),
        "poll state must be deleted with its trigger"
    );
}

#[tokio::test]
async fn reviewed_trigger_removal_keeps_changed_triggers_and_poll_state() {
    use orch8_types::trigger::{TriggerDef, TriggerPollState, TriggerType};

    let s = store().await;
    let now = Utc::now();
    let slug = "reviewed-poll-trigger";
    let tenant = TenantId::unchecked("t1");
    s.create_trigger(&TriggerDef {
        slug: slug.into(),
        sequence_name: "seq".into(),
        version: None,
        tenant_id: tenant.clone(),
        namespace: "default".into(),
        enabled: true,
        secret: None,
        trigger_type: TriggerType::ActivepiecesPoll,
        config: json!({"piece": "stripe", "trigger": "t"}),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();
    s.upsert_trigger_poll_state(&TriggerPollState {
        slug: slug.into(),
        state: json!({"cursor": 1}),
        last_poll_at: None,
        last_error: None,
        consecutive_failures: 0,
        updated_at: now,
    })
    .await
    .unwrap();

    let reviewed = s.get_trigger(Some(&tenant), slug).await.unwrap().unwrap();
    let mut stale = reviewed.clone();
    stale.updated_at -= chrono::Duration::nanoseconds(1);
    assert!(!s.delete_trigger_cas(&stale).await.unwrap());
    stale = reviewed.clone();
    stale.created_at -= chrono::Duration::nanoseconds(1);
    assert!(!s.delete_trigger_cas(&stale).await.unwrap());
    stale = reviewed.clone();
    stale.tenant_id = TenantId::unchecked("other");
    assert!(!s.delete_trigger_cas(&stale).await.unwrap());
    assert!(s.get_trigger_poll_state(slug).await.unwrap().is_some());

    assert!(s.delete_trigger_cas(&reviewed).await.unwrap());
    assert!(!s.delete_trigger_cas(&reviewed).await.unwrap());
    assert!(s.get_trigger(Some(&tenant), slug).await.unwrap().is_none());
    assert!(s.get_trigger_poll_state(slug).await.unwrap().is_none());
}

#[tokio::test]
async fn trigger_round_trips_activepieces_poll_type() {
    use orch8_types::trigger::{TriggerDef, TriggerType};

    let s = store().await;
    let now = Utc::now();
    s.create_trigger(&TriggerDef {
        slug: "ap-type".into(),
        sequence_name: "seq".into(),
        version: None,
        tenant_id: TenantId::unchecked("t1"),
        namespace: "default".into(),
        enabled: true,
        secret: None,
        trigger_type: TriggerType::ActivepiecesPoll,
        config: json!({"piece": "typeform", "trigger": "new_submission", "interval_secs": 15}),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    let got = s.get_trigger(None, "ap-type").await.unwrap().unwrap();
    assert_eq!(got.trigger_type, TriggerType::ActivepiecesPoll);
    assert_eq!(got.config["piece"], "typeform");
}

/// Regression test for the deep storage review's tenant-isolation finding:
/// `get_trigger` scoped to a tenant must not return another tenant's trigger
/// by slug, even though `slug` is a globally unique primary key. Unlike
/// credentials/plugins, triggers have no "global" sentinel -- scoping is
/// strict.
#[tokio::test]
async fn get_trigger_is_tenant_scoped() {
    use orch8_types::trigger::{TriggerDef, TriggerType};

    let s = store().await;
    let now = Utc::now();
    s.create_trigger(&TriggerDef {
        slug: "shared-slug".into(),
        sequence_name: "seq".into(),
        version: None,
        tenant_id: TenantId::unchecked("tenant_a"),
        namespace: "default".into(),
        enabled: true,
        secret: None,
        trigger_type: TriggerType::Webhook,
        config: json!({}),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    // Owning tenant can fetch it.
    let owned = s
        .get_trigger(Some(&TenantId::unchecked("tenant_a")), "shared-slug")
        .await
        .unwrap();
    assert!(owned.is_some());

    // A different tenant must not be able to fetch it by slug.
    let cross_tenant = s
        .get_trigger(Some(&TenantId::unchecked("tenant_b")), "shared-slug")
        .await
        .unwrap();
    assert!(
        cross_tenant.is_none(),
        "trigger scoped to tenant_a must not be readable by tenant_b"
    );

    // Unscoped (`None`) lookup -- used by the public webhook endpoint to
    // resolve the owning tenant -- must still see it.
    let unscoped = s.get_trigger(None, "shared-slug").await.unwrap();
    assert!(unscoped.is_some());
}

/// Regression test for the deep storage review's tenant-isolation finding:
/// `get_plugin` scoped to a tenant must not return another tenant's plugin
/// by name, but a plugin explicitly marked global (empty `tenant_id`) must
/// remain visible to every tenant's scoped lookup.
#[tokio::test]
async fn get_plugin_is_tenant_scoped() {
    use orch8_types::plugin::{PluginDef, PluginType};

    let s = store().await;
    let now = Utc::now();
    s.create_plugin(&PluginDef {
        name: "tenant-a-plugin".into(),
        plugin_type: PluginType::Wasm,
        source: "/path/to/plugin.wasm".into(),
        tenant_id: "tenant_a".into(),
        enabled: true,
        config: json!({}),
        description: None,
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    let owned = s
        .get_plugin(Some(&TenantId::unchecked("tenant_a")), "tenant-a-plugin")
        .await
        .unwrap();
    assert!(owned.is_some());

    let cross_tenant = s
        .get_plugin(Some(&TenantId::unchecked("tenant_b")), "tenant-a-plugin")
        .await
        .unwrap();
    assert!(
        cross_tenant.is_none(),
        "plugin scoped to tenant_a must not be readable by tenant_b"
    );

    s.create_plugin(&PluginDef {
        name: "global-plugin".into(),
        plugin_type: PluginType::Wasm,
        source: "/path/to/global.wasm".into(),
        tenant_id: String::new(),
        enabled: true,
        config: json!({}),
        description: None,
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    let global_via_tenant_b = s
        .get_plugin(Some(&TenantId::unchecked("tenant_b")), "global-plugin")
        .await
        .unwrap();
    assert!(
        global_via_tenant_b.is_some(),
        "global plugin must be visible to any tenant"
    );
}

// ===========================================================================
// Audit regression tests (2026-07): manifest lock reclaim, rate-limit
// max_count=0, block-output tiebreak, terminal-delete KV cleanup, cron cap
// ===========================================================================

/// A `manifest_locks` row abandoned by a crashed holder (no release ever ran)
/// must be reclaimed by the next acquire instead of wedging the tenant.
#[tokio::test]
async fn manifest_lock_reclaims_stale_row() {
    let s = store().await;

    // Simulate a crashed holder: a lock row far older than the staleness
    // threshold, with no guard that will ever release it.
    let stale_locked_at = (Utc::now() - Duration::hours(1)).to_rfc3339();
    sqlx::query("INSERT INTO manifest_locks (tenant_id, locked_at) VALUES (?1, ?2)")
        .bind("tenant_stale")
        .bind(&stale_locked_at)
        .execute(s.pool())
        .await
        .unwrap();

    // Must succeed immediately (not after the 5s poll timeout).
    let guard = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        s.acquire_manifest_lock("tenant_stale"),
    )
    .await
    .expect("stale lock row must be reclaimed, not polled out")
    .unwrap();

    // Dropping the guard releases the row so a subsequent acquire succeeds.
    drop(guard);
    let guard2 = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        s.acquire_manifest_lock("tenant_stale"),
    )
    .await
    .expect("released lock must be re-acquirable")
    .unwrap();
    drop(guard2);
}

/// A lock row that is still fresh (held by a live holder) must NOT be
/// reclaimed by another acquirer.
#[tokio::test]
async fn manifest_lock_does_not_reclaim_fresh_row() {
    let s = store().await;

    let _guard = s.acquire_manifest_lock("tenant_live").await.unwrap();

    // A competing acquire for the same tenant must time out quickly here --
    // the full retry budget is 5s, so bound the wait generously below the
    // stale-reclaim path (which never triggers for a fresh row).
    let start = std::time::Instant::now();
    let result = s.acquire_manifest_lock("tenant_live").await;
    assert!(result.is_err(), "fresh lock must block competing acquires");
    assert!(
        start.elapsed() >= std::time::Duration::from_secs(4),
        "competing acquire should have polled, not stolen the fresh lock"
    );
}

/// Regression: a rate limit with `max_count = 0` must deny every request,
/// including the first request of a freshly-reset window (the reset branch
/// used to set `current_count = 1` unconditionally, allowing one through).
#[tokio::test]
async fn rate_limit_max_count_zero_denies_even_after_window_reset() {
    let s = store().await;
    let now = Utc::now();
    let tenant = TenantId::unchecked("t_rl_zero");
    let key = ResourceKey::new("api:blocked");

    let rl = RateLimit {
        id: Uuid::now_v7(),
        tenant_id: tenant.clone(),
        resource_key: key.clone(),
        max_count: 0,
        window_seconds: 60,
        current_count: 0,
        window_start: now,
    };
    s.upsert_rate_limit(&rl).await.unwrap();

    // Within the window: denied.
    let check = s.check_rate_limit(&tenant, &key, now).await.unwrap();
    assert!(matches!(check, RateLimitCheck::Exceeded { .. }));

    // After the window has expired: still denied (this used to be Allowed).
    let later = now + Duration::seconds(120);
    let check = s.check_rate_limit(&tenant, &key, later).await.unwrap();
    assert!(matches!(check, RateLimitCheck::Exceeded { .. }));
}

/// Regression: with the write-append model, rows for one
/// `(instance_id, block_id)` can share a `created_at` (e.g. copied by
/// fork-from). `get_block_output` must deterministically return the row with
/// the largest (`UUIDv7`) id, not a planner-dependent pick.
#[tokio::test]
async fn get_block_output_tiebreaks_same_timestamp_by_id() {
    let s = store().await;
    let inst_id = InstanceId::new();
    seed_instance(&s, inst_id).await;

    let created_at = Utc::now();
    let first = BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step_1"),
        output: json!({"attempt": 1}),
        output_ref: None,
        output_size: 10,
        attempt: 1,
        created_at,
    };
    // Ensure a strictly later UUIDv7 id.
    std::thread::sleep(std::time::Duration::from_millis(2));
    let second = BlockOutput {
        id: Uuid::now_v7(),
        instance_id: inst_id,
        block_id: BlockId::new("step_1"),
        output: json!({"attempt": 2}),
        output_ref: None,
        output_size: 10,
        attempt: 2,
        created_at,
    };
    assert!(second.id > first.id, "test requires increasing UUIDv7 ids");

    s.save_block_output(&first).await.unwrap();
    s.save_block_output(&second).await.unwrap();

    let fetched = s
        .get_block_output(inst_id, &BlockId::new("step_1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fetched.id, second.id,
        "same-timestamp rows must resolve to the latest id"
    );
    assert_eq!(fetched.attempt, 2);
}

/// Regression: terminal-instance retention GC must also clear
/// `instance_kv_state` (no FK/cascade on `SQLite`) instead of leaking it.
#[tokio::test]
async fn delete_terminal_instances_clears_kv_state() {
    let s = store().await;
    let now = Utc::now();

    let mut inst = make_instance_in_state("t_kv_gc", InstanceState::Completed);
    inst.updated_at = now - Duration::hours(1);
    s.create_instance(&inst).await.unwrap();

    async {
        s.resources()?
            .set_instance_kv(inst.id, "scratch", &json!({"x": 1}))
            .await
    }
    .await
    .unwrap();
    assert!(
        async { s.resources()?.get_instance_kv(inst.id, "scratch").await }
            .await
            .unwrap()
            .is_some(),
        "kv row must exist before GC"
    );

    let deleted = async { s.resources()?.delete_terminal_instances(now, 100).await }
        .await
        .unwrap();
    assert_eq!(deleted, 1);
    assert!(
        async { s.resources()?.get_all_instance_kv(inst.id).await }
            .await
            .unwrap()
            .is_empty(),
        "kv state must be deleted with the terminal instance"
    );
}

/// Regression: one cron claim tick must not burst-claim an unbounded backlog
/// after an outage — it is capped, with stragglers left for later ticks.
#[tokio::test]
async fn claim_due_cron_schedules_is_capped_per_tick() {
    let s = store().await;
    let now = Utc::now();

    for _ in 0..105 {
        let schedule = CronSchedule {
            id: Uuid::now_v7(),
            tenant_id: TenantId::unchecked("t_cron_cap"),
            namespace: Namespace::new("default"),
            sequence_id: SequenceId::new(),
            cron_expr: "* * * * *".into(),
            timezone: "UTC".into(),
            enabled: true,
            metadata: json!({}),
            overlap_policy: orch8_types::cron::OverlapPolicy::default(),
            skipped_fires: 0,
            last_skipped_at: None,
            last_triggered_at: None,
            next_fire_at: Some(now - Duration::seconds(5)),
            created_at: now,
            updated_at: now,
        };
        s.create_cron_schedule(&schedule).await.unwrap();
    }

    let first = s.claim_due_cron_schedules(now).await.unwrap();
    assert_eq!(
        first.len(),
        100,
        "one tick must claim at most 100 schedules"
    );

    let second = s.claim_due_cron_schedules(now).await.unwrap();
    assert_eq!(second.len(), 5, "stragglers are claimed on the next tick");
}

/// STO-N5: a tenant saturating a `concurrency_key` must not block another
/// tenant that happens to use the same key string.
#[tokio::test]
async fn claim_concurrency_key_is_tenant_scoped() {
    let s = store().await;
    let seq_a = make_sequence("t_ck_a");
    let seq_b = make_sequence("t_ck_b");
    s.create_sequence(&seq_a).await.unwrap();
    s.create_sequence(&seq_b).await.unwrap();

    let mut running = make_instance("t_ck_a", seq_a.id);
    running.state = InstanceState::Running;
    running.concurrency_key = Some("shared".into());
    running.max_concurrency = Some(1);
    s.create_instance(&running).await.unwrap();

    let mut other = make_instance("t_ck_b", seq_b.id);
    other.state = InstanceState::Scheduled;
    other.next_fire_at = Some(Utc::now() - chrono::Duration::seconds(1));
    other.concurrency_key = Some("shared".into());
    other.max_concurrency = Some(1);
    s.create_instance(&other).await.unwrap();

    let claimed = s.claim_due_instances(Utc::now(), 10, 0).await.unwrap();
    assert!(claimed.iter().any(|i| i.id == other.id));
    assert_eq!(s.concurrency_position(other.id, "shared").await.unwrap(), 1);
}

/// M5: a dispatcher whose outbox claim went stale (and was recovered +
/// re-claimed by another node) must not be able to fail or delete the row.
#[tokio::test]
async fn webhook_outbox_fail_and_complete_are_fenced_on_claim() {
    use orch8_types::webhook_outbox::{WebhookOutboxEntry, WebhookOutboxStatus};
    let s = store().await;
    let entry = WebhookOutboxEntry {
        id: uuid::Uuid::now_v7(),
        url: "https://hooks.example.com/x".into(),
        event_type: "instance.completed".into(),
        instance_id: None,
        payload: serde_json::json!({}),
        attempts: 0,
        last_error: None,
        created_at: Utc::now(),
        delivery_id: Some(uuid::Uuid::now_v7()),
        status: WebhookOutboxStatus::Pending,
        next_attempt_at: None,
        claimed_at: None,
    };
    s.park_webhook(&entry).await.unwrap();
    let stale_claim = Utc::now() - chrono::Duration::seconds(60);
    assert!(
        s.claim_webhook_outbox_row(entry.id, stale_claim)
            .await
            .unwrap()
    );
    assert_eq!(s.recover_stale_webhook_claims(Utc::now()).await.unwrap(), 1);
    let fresh_claim = Utc::now();
    assert!(
        s.claim_webhook_outbox_row(entry.id, fresh_claim)
            .await
            .unwrap()
    );

    assert!(
        !s.fail_webhook_outbox_attempt_fenced(entry.id, stale_claim, "late", None)
            .await
            .unwrap()
    );
    assert!(
        !s.complete_webhook_outbox_claim(entry.id, stale_claim)
            .await
            .unwrap()
    );
    let row = s.get_webhook_outbox(entry.id).await.unwrap().unwrap();
    assert_eq!(row.status, WebhookOutboxStatus::InFlight);
    assert_eq!(row.attempts, 0);

    assert!(
        s.fail_webhook_outbox_attempt_fenced(
            entry.id,
            fresh_claim,
            "boom",
            Some(Utc::now() + chrono::Duration::seconds(5))
        )
        .await
        .unwrap()
    );
    let row = s.get_webhook_outbox(entry.id).await.unwrap().unwrap();
    assert_eq!(row.status, WebhookOutboxStatus::Pending);
    assert_eq!(row.attempts, 1);

    let reclaim = Utc::now();
    assert!(s.claim_webhook_outbox_row(entry.id, reclaim).await.unwrap());
    assert!(
        s.complete_webhook_outbox_claim(entry.id, reclaim)
            .await
            .unwrap()
    );
    assert!(s.get_webhook_outbox(entry.id).await.unwrap().is_none());
}

/// M2/M3: metadata merge is shallow and the metadata filter follows Postgres
/// `@>` containment (type-aware scalars, nested objects, arrays).
async fn assert_metadata_semantics(
    s: &dyn orch8_storage::StorageBackend,
    tenant: &str,
    seq_id: SequenceId,
    inst: TaskInstance,
) {
    use orch8_types::filter::{InstanceFilter, Pagination};
    let mut inst = inst;
    inst.metadata = serde_json::json!({
        "flag": true,
        "n": 1,
        "s": "1",
        "nested": {"a": 1, "b": {"c": "x"}},
        "tags": ["red", "blue", {"k": 2}],
        "keep": "me"
    });
    inst.sequence_id = seq_id;
    s.create_instance(&inst).await.unwrap();

    let matches = |filter: serde_json::Value| {
        let f = InstanceFilter {
            tenant_id: Some(TenantId::unchecked(tenant)),
            metadata_filter: Some(filter),
            ..InstanceFilter::default()
        };
        async move {
            s.list_instances(&f, &Pagination::default())
                .await
                .unwrap()
                .len()
                == 1
        }
    };
    assert!(matches(serde_json::json!({"flag": true})).await);
    assert!(!matches(serde_json::json!({"flag": 1})).await);
    assert!(matches(serde_json::json!({"n": 1})).await);
    assert!(!matches(serde_json::json!({"n": "1"})).await);
    assert!(matches(serde_json::json!({"s": "1"})).await);
    assert!(!matches(serde_json::json!({"s": 1})).await);
    assert!(matches(serde_json::json!({"nested": {"b": {"c": "x"}}})).await);
    assert!(!matches(serde_json::json!({"nested": {"b": {"c": "y"}}})).await);
    assert!(matches(serde_json::json!({"tags": ["blue"]})).await);
    assert!(matches(serde_json::json!({"tags": [{"k": 2}, "red"]})).await);
    assert!(!matches(serde_json::json!({"tags": ["green"]})).await);
    assert!(matches(serde_json::json!({})).await);
    assert!(!matches(serde_json::json!(["x"])).await);

    // Shallow merge: `nested` is replaced wholesale, `null` is stored.
    s.merge_instance_metadata(
        inst.id,
        &serde_json::json!({"nested": {"z": 1}, "keep": null, "new": 2}),
    )
    .await
    .unwrap();
    let got = s.get_instance(inst.id).await.unwrap().unwrap().metadata;
    assert_eq!(got["nested"], serde_json::json!({"z": 1}));
    assert_eq!(got["keep"], serde_json::Value::Null);
    assert!(got.as_object().unwrap().contains_key("keep"));
    assert_eq!(got["new"], serde_json::json!(2));
    assert_eq!(got["flag"], serde_json::json!(true));
}

#[tokio::test]
async fn sqlite_metadata_merge_and_filter_match_postgres_semantics() {
    let s = store().await;
    let seq = make_sequence("t_meta");
    s.create_sequence(&seq).await.unwrap();
    let inst = make_instance("t_meta", seq.id);
    assert_metadata_semantics(&s, "t_meta", seq.id, inst).await;
}

// ===========================================================================
// Review 2026-09: leases for cron claims, trigger polls, credential refresh
// ===========================================================================

/// A claim whose fire fails before `update_cron_fire_times` must become
/// claimable again once its lease lapses (it used to be disabled forever).
#[tokio::test]
async fn cron_failed_fire_is_reclaimable_after_lease() {
    let s = store().await;
    let seq = make_sequence("t_cron_lease");
    s.create_sequence(&seq).await.unwrap();
    let now = Utc::now();
    let schedule = CronSchedule {
        id: Uuid::now_v7(),
        tenant_id: TenantId::unchecked("t_cron_lease"),
        namespace: Namespace::new("default"),
        sequence_id: seq.id,
        cron_expr: "0 * * * * * *".into(),
        timezone: "UTC".into(),
        enabled: true,
        metadata: json!({}),
        overlap_policy: orch8_types::cron::OverlapPolicy::default(),
        skipped_fires: 0,
        last_skipped_at: None,
        last_triggered_at: None,
        next_fire_at: Some(now - Duration::seconds(5)),
        created_at: now,
        updated_at: now,
    };
    s.create_cron_schedule(&schedule).await.unwrap();

    assert_eq!(s.claim_due_cron_schedules(now).await.unwrap().len(), 1);
    // Lease live: no double claim.
    assert!(s.claim_due_cron_schedules(now).await.unwrap().is_empty());
    // The fire "crashed" (no update_cron_fire_times). After the lease:
    let later = now + Duration::minutes(10);
    let reclaimed = s.claim_due_cron_schedules(later).await.unwrap();
    assert_eq!(reclaimed.len(), 1, "failed fire must be retried");
    // Same next_fire_at → same idempotency key on the engine side.
    assert_eq!(
        reclaimed[0].next_fire_at.map(|t| t.timestamp()),
        schedule.next_fire_at.map(|t| t.timestamp())
    );

    // Advancing the fire times releases the lease immediately.
    s.update_cron_fire_times(schedule.id, later, later - Duration::seconds(1))
        .await
        .unwrap();
    assert_eq!(s.claim_due_cron_schedules(later).await.unwrap().len(), 1);
}

#[tokio::test]
async fn trigger_poll_lease_excludes_other_owner_until_expiry() {
    let s = store().await;
    let now = Utc::now();
    let until = now + Duration::minutes(2);
    assert!(
        s.try_acquire_trigger_poll_lease("slug", "a", now, until)
            .await
            .unwrap()
    );
    assert!(
        !s.try_acquire_trigger_poll_lease("slug", "b", now, until)
            .await
            .unwrap()
    );
    assert!(
        s.try_acquire_trigger_poll_lease("slug", "a", now, until)
            .await
            .unwrap(),
        "holder renews"
    );
    let after = until + Duration::seconds(1);
    assert!(
        s.try_acquire_trigger_poll_lease("slug", "b", after, after + Duration::minutes(2))
            .await
            .unwrap(),
        "expired lease is taken over"
    );
    // Cursor writes don't disturb the lease.
    s.upsert_trigger_poll_state(&orch8_types::trigger::TriggerPollState::empty("slug"))
        .await
        .unwrap();
    assert!(
        !s.try_acquire_trigger_poll_lease("slug", "a", after, after)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn credential_refresh_claim_and_cas_update() {
    use orch8_types::config::SecretString;
    use orch8_types::credential::{CredentialDef, CredentialKind};
    let s = store().await;
    let now = Utc::now();
    s.create_credential(&CredentialDef {
        id: "c1".into(),
        tenant_id: String::new(),
        name: "c1".into(),
        kind: CredentialKind::Oauth2,
        value: SecretString::new("{}".into()),
        expires_at: Some(now),
        refresh_url: Some("https://example.invalid".into()),
        refresh_token: Some(SecretString::new("rt1".into())),
        enabled: true,
        description: None,
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    let lease = now + Duration::minutes(2);
    assert!(s.claim_credential_refresh("c1", now, lease).await.unwrap());
    assert!(!s.claim_credential_refresh("c1", now, lease).await.unwrap());
    assert!(
        s.claim_credential_refresh(
            "c1",
            lease + Duration::seconds(1),
            lease + Duration::minutes(3)
        )
        .await
        .unwrap()
    );

    let read = s.get_credential(None, "c1").await.unwrap().unwrap();
    let mut rotated = read.clone();
    rotated.refresh_token = Some(SecretString::new("rt2".into()));
    assert!(
        s.update_credential_cas(&rotated, read.updated_at)
            .await
            .unwrap()
    );
    let mut stale = read.clone();
    stale.description = Some("stale".into());
    assert!(
        !s.update_credential_cas(&stale, read.updated_at)
            .await
            .unwrap(),
        "stale write must lose"
    );
    let stored = s.get_credential(None, "c1").await.unwrap().unwrap();
    assert_eq!(stored.refresh_token.unwrap().expose(), "rt2");
    assert!(stored.updated_at > read.updated_at);
}

/// Worker claims must never hand out tasks of a terminal/cancelled
/// instance, on any claim path.
#[tokio::test]
async fn worker_claims_skip_tasks_of_terminal_instances() {
    let s = store().await;
    let live = make_instance_in_state("t_claim_term", InstanceState::Waiting);
    let dead = make_instance_in_state("t_claim_term", InstanceState::Cancelled);
    s.create_instance(&live).await.unwrap();
    s.create_instance(&dead).await.unwrap();
    for inst in [&live, &dead] {
        let mut task = distributed_task(inst.id, "s1", "eu", None, Utc::now());
        task.requirements = CapsuleRequirements::default();
        s.create_worker_task(&task).await.unwrap();
    }
    let tenant = TenantId::unchecked("t_claim_term");

    let plain = s.claim_worker_tasks("render", "w1", 10).await.unwrap();
    assert_eq!(plain.len(), 1);
    assert_eq!(plain[0].instance_id, live.id);

    // Reset and try the tenant + matching paths.
    let t = &plain[0];
    s.delete_worker_task(t.id).await.unwrap();
    let mut again = distributed_task(live.id, "s2", "eu", None, Utc::now());
    again.requirements = CapsuleRequirements::default();
    s.create_worker_task(&again).await.unwrap();
    let tenant_claim = s
        .claim_worker_tasks_for_tenant("render", "w1", &tenant, 10)
        .await
        .unwrap();
    assert_eq!(tenant_claim.len(), 1);
    assert_eq!(tenant_claim[0].instance_id, live.id);

    let matching = s
        .claim_worker_tasks_matching(
            "render",
            "w1",
            None,
            None,
            &distributed_runtime(Utc::now(), "eu"),
            10,
        )
        .await
        .unwrap();
    assert!(
        matching.iter().all(|t| t.instance_id != dead.id),
        "cancelled instance's task must not be claimable"
    );
}
