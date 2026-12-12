//! Instance-retention purge and auxiliary retention sweep (L1-01, L1-02,
//! L1-04, L1-05, L1-14, L1-16, L3-08). Runs on `SQLite` always and on Postgres
//! when `DATABASE_URL` is set.
//!
//! The Postgres database is shared with other suites, so every fixture is
//! back-dated to the year 2000 and asserted by id, never by global counts.
//!
//! ```text
//! cargo test -p orch8-storage --test retention_purge
//! ```

use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use serde_json::json;
use uuid::Uuid;

use orch8_storage::testing::backends::{RawPool, TestBackend, TestPostgres};
use orch8_storage::{AuxiliaryRetention, StorageBackend};
use orch8_types::context::ExecutionContext;
use orch8_types::continuity::{
    ContinuityExecution, ContinuityId, EffectId, EffectKind, EffectReceipt, EffectState,
    ExecutionEpoch, OwnershipState, RuntimeId,
};
use orch8_types::ids::{BlockId, InstanceId, Namespace, SequenceId, TenantId};
use orch8_types::instance::{InstanceState, Priority, TaskInstance};
use orch8_types::sequence::{SequenceDefinition, SequenceStatus};
use orch8_types::worker::{WorkerTask, WorkerTaskState};

/// `SQLite` plus Postgres (fresh schema; skipped locally without
/// `DATABASE_URL`, required under CI).
async fn backends() -> Vec<TestBackend> {
    TestBackend::sqlite_and_postgres().await
}

fn y2000() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0).unwrap()
}

fn sequence(tenant: &TenantId) -> SequenceDefinition {
    let id = SequenceId::new();
    SequenceDefinition {
        embed: None,
        sub_tenant: None,
        schema: None,
        schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
        id,
        tenant_id: tenant.clone(),
        namespace: Namespace::new("default"),
        name: format!("seq-{id}"),
        version: 1,
        deprecated: false,
        status: SequenceStatus::default(),
        blocks: vec![],
        interceptors: None,
        input_schema: None,
        sla: None,
        on_failure: None,
        on_cancel: None,
        placement: None,
        created_at: Utc::now(),
    }
}

fn instance(
    tenant: &TenantId,
    seq: SequenceId,
    state: InstanceState,
    parent: Option<InstanceId>,
) -> TaskInstance {
    TaskInstance {
        claimed_at: None,
        id: InstanceId::new(),
        sub_tenant: None,
        sequence_id: seq,
        tenant_id: tenant.clone(),
        namespace: Namespace::new("default"),
        state,
        next_fire_at: None,
        priority: Priority::Normal,
        timezone: "UTC".into(),
        metadata: json!({}),
        context: ExecutionContext::default(),
        concurrency_key: None,
        max_concurrency: None,
        idempotency_key: None,
        session_id: None,
        parent_instance_id: parent,
        budget: None,
        created_at: y2000(),
        updated_at: y2000(),
    }
}

fn worker_task(instance_id: InstanceId, handler: &str) -> WorkerTask {
    WorkerTask {
        id: Uuid::new_v4(),
        instance_id,
        block_id: BlockId::new("step_1"),
        handler_name: handler.into(),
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
    }
}

async fn create(storage: &dyn StorageBackend, raw: &RawPool, inst: &TaskInstance) {
    storage.create_instance(inst).await.unwrap();
    // Some backends stamp updated_at themselves on insert.
    raw.backdate(
        "task_instances",
        "updated_at",
        "id",
        &inst.id.to_string(),
        y2000(),
    )
    .await;
}

async fn effect_gc_fixture(
    backend: &TestBackend,
    historical: bool,
) -> (TaskInstance, EffectReceipt) {
    let storage = backend.storage.as_ref();
    let tenant = TenantId::unchecked(format!("t-gc-effect-{}", Uuid::new_v4()));
    let seq = sequence(&tenant);
    storage.create_sequence(&seq).await.unwrap();
    let done = instance(&tenant, seq.id, InstanceState::Completed, None);
    create(storage, &backend.raw, &done).await;
    let previous = instance(&tenant, seq.id, InstanceState::Running, None);
    create(storage, &backend.raw, &previous).await;
    let continuity_id = ContinuityId::new();
    async {
        storage
            .continuity()?
            .create_continuity_execution(&ContinuityExecution {
                continuity_id,
                tenant_id: tenant.clone(),
                current_instance_id: done.id,
                owner_runtime_id: RuntimeId::new(),
                epoch: ExecutionEpoch::initial(),
                state: OwnershipState::Owned,
                updated_at: y2000(),
            })
            .await
    }
    .await
    .unwrap();
    let receipt = EffectReceipt {
        id: EffectId::new(),
        tenant_id: tenant.clone(),
        continuity_id,
        epoch: ExecutionEpoch::initial(),
        instance_id: if historical { previous.id } else { done.id },
        block_id: BlockId::new("charge"),
        kind: EffectKind::Http,
        state: EffectState::Prepared,
        destination_fingerprint: "payments.example".into(),
        idempotency_key: None,
        request_sha256: "a".repeat(64),
        provider_receipt_id: None,
        attempt: 0,
        created_at: y2000(),
        updated_at: y2000(),
    };
    async { storage.continuity()?.create_effect_receipt(&receipt).await }
        .await
        .unwrap();
    (done, receipt)
}

/// A terminal instance can still own an externally ambiguous effect, including
/// one dispatched by an earlier instance of the same continuity. Recheck after
/// candidate selection, and allow retention again once reconciliation resolves it.
#[tokio::test]
async fn purge_preserves_ambiguous_effect_evidence() {
    let mut failures = Vec::new();
    for backend in backends().await {
        let storage = backend.storage.as_ref();
        for historical in [false, true] {
            for ambiguous in [EffectState::Dispatched, EffectState::Unknown] {
                let (done, mut receipt) = effect_gc_fixture(&backend, historical).await;
                let tenant = receipt.tenant_id.clone();
                let candidates = async {
                    storage
                        .resources()?
                        .list_instance_gc_candidates(Utc::now(), 10_000)
                        .await
                }
                .await
                .unwrap();
                assert!(candidates.contains(&done.id), "prepared intent permits GC");
                receipt.state = ambiguous;
                assert!(
                    async {
                        storage
                            .continuity()?
                            .cas_effect_receipt(
                                &tenant,
                                receipt.id,
                                EffectState::Prepared,
                                &receipt,
                            )
                            .await
                    }
                    .await
                    .unwrap()
                );
                let candidates = async {
                    storage
                        .resources()?
                        .list_instance_gc_candidates(Utc::now(), 10_000)
                        .await
                }
                .await
                .unwrap();
                let deleted = async {
                    storage
                        .resources()?
                        .purge_terminal_instances(&[done.id])
                        .await
                }
                .await
                .unwrap();
                if candidates.contains(&done.id) || deleted != 0 {
                    failures.push(format!("{} historical={historical} state={ambiguous:?}: listed={}, deleted={deleted}", backend.name(), candidates.contains(&done.id)));
                    continue;
                }
                receipt.state = EffectState::Verified;
                assert!(
                    async {
                        storage
                            .continuity()?
                            .cas_effect_receipt(&tenant, receipt.id, ambiguous, &receipt)
                            .await
                    }
                    .await
                    .unwrap()
                );
                assert_eq!(
                    async {
                        storage
                            .resources()?
                            .purge_terminal_instances(&[done.id])
                            .await
                    }
                    .await
                    .unwrap(),
                    1
                );
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn effect_retention_preserves_families_without_starving_other_tenants() {
    for backend in backends().await {
        let storage = backend.storage.as_ref();
        let resources = storage.resources().unwrap();
        let continuity = storage.continuity().unwrap();
        let (done, mut receipt) = effect_gc_fixture(&backend, false).await;
        let parent = instance(
            &done.tenant_id,
            done.sequence_id,
            InstanceState::Completed,
            None,
        );
        create(storage, &backend.raw, &parent).await;
        match &backend.raw {
            RawPool::Sqlite(pool) => {
                sqlx::query("UPDATE task_instances SET parent_instance_id = ?1 WHERE id = ?2")
                    .bind(parent.id.to_string())
                    .bind(done.id.to_string())
                    .execute(pool)
                    .await
                    .unwrap();
            }
            RawPool::Postgres(pool) => {
                sqlx::query("UPDATE task_instances SET parent_instance_id = $1 WHERE id = $2")
                    .bind(parent.id.into_uuid())
                    .bind(done.id.into_uuid())
                    .execute(pool)
                    .await
                    .unwrap();
            }
        }
        receipt.state = EffectState::Unknown;
        assert!(
            continuity
                .cas_effect_receipt(
                    &receipt.tenant_id,
                    receipt.id,
                    EffectState::Prepared,
                    &receipt,
                )
                .await
                .unwrap()
        );
        let other_tenant = TenantId::unchecked(format!("t-gc-other-{}", Uuid::new_v4()));
        let seq = sequence(&other_tenant);
        storage.create_sequence(&seq).await.unwrap();
        let free = instance(&other_tenant, seq.id, InstanceState::Completed, None);
        create(storage, &backend.raw, &free).await;
        backend
            .raw
            .backdate(
                "task_instances",
                "updated_at",
                "id",
                &free.id.to_string(),
                y2000() + chrono::Duration::days(1),
            )
            .await;
        // A receipt belongs to its tenant, even when its supplied instance id
        // names another tenant's row. It must not pin that tenant's history.
        let mut foreign_reference = receipt.clone();
        foreign_reference.id = EffectId::new();
        foreign_reference.instance_id = free.id;
        continuity
            .create_effect_receipt(&foreign_reference)
            .await
            .unwrap();
        assert_eq!(
            resources
                .list_instance_gc_candidates(Utc::now(), 1)
                .await
                .unwrap(),
            vec![free.id]
        );
        assert_eq!(
            resources
                .purge_terminal_instances(&[parent.id, done.id, free.id])
                .await
                .unwrap(),
            1
        );
        for item in [&mut receipt, &mut foreign_reference] {
            item.state = EffectState::Verified;
            assert!(
                continuity
                    .cas_effect_receipt(&item.tenant_id, item.id, EffectState::Unknown, item)
                    .await
                    .unwrap()
            );
        }
        assert_eq!(
            resources
                .purge_terminal_instances(&[parent.id, done.id])
                .await
                .unwrap(),
            2
        );
    }
}

#[tokio::test]
async fn postgres_purge_rechecks_after_concurrent_effect_dispatch() {
    let Some(backend) = TestBackend::postgres().await else {
        return;
    };
    let (done, mut receipt) = effect_gc_fixture(&backend, true).await;
    // Dispatch locks matching receipts by creation time then id. Force the
    // opposite id order so GC cannot introduce a lock-order inversion.
    let mut later = receipt.clone();
    later.id = EffectId::from_uuid(Uuid::nil());
    later.created_at += chrono::Duration::seconds(1);
    async {
        backend
            .storage
            .continuity()?
            .create_effect_receipt(&later)
            .await
    }
    .await
    .unwrap();
    let mut writer = backend.pg_pool().begin().await.unwrap();
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    receipt.state = EffectState::Dispatched;
    sqlx::query("UPDATE effect_receipts SET state = 'dispatched', record = $1 WHERE id = $2")
        .bind(serde_json::to_value(&receipt).unwrap())
        .bind(receipt.id.into_uuid())
        .execute(&mut *writer)
        .await
        .unwrap();
    let storage = Arc::clone(&backend.storage);
    let purge = tokio::spawn(async move {
        async {
            storage
                .resources()?
                .purge_terminal_instances(&[done.id])
                .await
        }
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
            ).bind(writer_pid).fetch_one(backend.pg_pool()).await.unwrap();
            if blocked { break; }
            assert!(!purge.is_finished(), "purge must lock receipts before deciding");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.expect("purge must reach the held receipt lock");
    sqlx::query("UPDATE effect_receipts SET updated_at = updated_at WHERE id = $1")
        .bind(later.id.into_uuid())
        .execute(&mut *writer)
        .await
        .expect("GC must use dispatch's receipt lock order without deadlocking");
    writer.commit().await.unwrap();
    assert_eq!(purge.await.unwrap().unwrap(), 0);
    receipt.state = EffectState::Verified;
    assert!(
        async {
            backend
                .storage
                .continuity()?
                .cas_effect_receipt(
                    &receipt.tenant_id,
                    receipt.id,
                    EffectState::Dispatched,
                    &receipt,
                )
                .await
        }
        .await
        .unwrap()
    );
    assert_eq!(
        async {
            backend
                .storage
                .resources()?
                .purge_terminal_instances(&[done.id])
                .await
        }
        .await
        .unwrap(),
        1
    );
}

/// The purge removes the instance and everything keyed by it — including
/// the continuity scope (receipts), worker-task attempt evidence and event
/// waits that have no FK to `task_instances` — and skips instances whose
/// removal would break a live parent (L3-08) or orphan a child.
#[tokio::test]
#[allow(clippy::too_many_lines)] // one fixture graph, asserted per backend
async fn purge_removes_instance_keyed_history_and_respects_family() {
    for backend in backends().await {
        let (name, storage, raw) = (backend.name(), Arc::clone(&backend.storage), &backend.raw);
        let storage = storage.as_ref();
        let tenant = TenantId::unchecked(format!("t-ret-{}", Uuid::new_v4()));
        let seq = sequence(&tenant);
        storage.create_sequence(&seq).await.unwrap();
        let handler = format!("h-{}", Uuid::new_v4());

        // A plain old terminal instance with side-effect history (created
        // live so its worker task can be claimed, then completed).
        let done = instance(&tenant, seq.id, InstanceState::Running, None);
        storage.create_instance(&done).await.unwrap();
        let continuity_id = ContinuityId::new();
        async {
            storage
                .continuity()?
                .create_continuity_execution(&ContinuityExecution {
                    continuity_id,
                    tenant_id: tenant.clone(),
                    current_instance_id: done.id,
                    owner_runtime_id: RuntimeId::new(),
                    epoch: ExecutionEpoch::initial(),
                    state: OwnershipState::Owned,
                    updated_at: y2000(),
                })
                .await
        }
        .await
        .unwrap();
        async {
            storage
                .continuity()?
                .create_effect_receipt(&EffectReceipt {
                    id: EffectId::new(),
                    tenant_id: tenant.clone(),
                    continuity_id,
                    epoch: ExecutionEpoch::initial(),
                    instance_id: done.id,
                    block_id: BlockId::new("charge"),
                    kind: EffectKind::Http,
                    state: EffectState::Committed,
                    destination_fingerprint: "payments.example".into(),
                    idempotency_key: None,
                    request_sha256: "a".repeat(64),
                    provider_receipt_id: None,
                    attempt: 0,
                    created_at: y2000(),
                    updated_at: y2000(),
                })
                .await
        }
        .await
        .unwrap();
        let task = worker_task(done.id, &handler);
        storage.create_worker_task(&task).await.unwrap();
        let claimed = storage.claim_worker_tasks(&handler, "w1", 1).await.unwrap();
        assert_eq!(claimed.len(), 1, "{name}: claim writes an attempt event");
        storage
            .upsert_event_wait(&orch8_types::event_correlation::EventWait {
                id: Uuid::now_v7(),
                tenant_id: tenant.to_string(),
                instance_id: done.id.into_uuid(),
                block_id: "wait".into(),
                event_names: vec!["paid".into()],
                correlation_key: "order-1".into(),
                join_mode: orch8_types::event_correlation::JoinMode::Any,
                status: orch8_types::event_correlation::WaitStatus::Satisfied,
                matched_names: vec![],
                matched_event_ids: vec![],
                created_at: y2000(),
            })
            .await
            .unwrap();
        storage
            .update_instance_state(done.id, InstanceState::Completed, None)
            .await
            .unwrap();
        // This fixture isolates retention ownership; terminal delivery is tested separately.
        orch8_storage::testing::fixtures::acknowledge_terminal_policies(storage).await;
        raw.backdate(
            "task_instances",
            "updated_at",
            "id",
            &done.id.to_string(),
            y2000(),
        )
        .await;

        // L3-08: a terminal child of a live (paused) parent must survive.
        let live_parent = instance(&tenant, seq.id, InstanceState::Paused, None);
        create(storage, raw, &live_parent).await;
        let kept_child = instance(
            &tenant,
            seq.id,
            InstanceState::Completed,
            Some(live_parent.id),
        );
        create(storage, raw, &kept_child).await;

        // A terminal parent whose child is still running cannot go either.
        let done_parent = instance(&tenant, seq.id, InstanceState::Completed, None);
        create(storage, raw, &done_parent).await;
        let running_child = instance(
            &tenant,
            seq.id,
            InstanceState::Running,
            Some(done_parent.id),
        );
        create(storage, raw, &running_child).await;

        // A terminal parent + terminal child go together.
        let family_parent = instance(&tenant, seq.id, InstanceState::Failed, None);
        create(storage, raw, &family_parent).await;
        let family_child = instance(
            &tenant,
            seq.id,
            InstanceState::Cancelled,
            Some(family_parent.id),
        );
        create(storage, raw, &family_child).await;

        let cutoff = Utc.with_ymd_and_hms(2000, 1, 2, 0, 0, 0).unwrap();
        let candidates = async {
            storage
                .resources()?
                .list_instance_gc_candidates(cutoff, 10_000)
                .await
        }
        .await
        .unwrap();
        assert!(
            !candidates.contains(&kept_child.id),
            "{name}: child of a live parent is not a candidate"
        );
        assert!(candidates.contains(&done.id), "{name}");

        let purged = async {
            storage
                .resources()?
                .purge_terminal_instances(&[
                    done.id,
                    kept_child.id,
                    done_parent.id,
                    family_parent.id,
                    family_child.id,
                ])
                .await
        }
        .await
        .unwrap();
        assert_eq!(purged, 3, "{name}: done + family parent/child");

        for (id, gone) in [
            (done.id, true),
            (family_parent.id, true),
            (family_child.id, true),
            (kept_child.id, false),
            (done_parent.id, false),
            (running_child.id, false),
        ] {
            assert_eq!(
                storage.get_instance(id).await.unwrap().is_none(),
                gone,
                "{name}: instance {id} gone={gone}"
            );
        }
        let id = done.id.to_string();
        assert_eq!(
            raw.count("effect_receipts", "instance_id", &id).await,
            0,
            "{name}"
        );
        assert_eq!(
            raw.count(
                "continuity_executions",
                "continuity_id",
                &continuity_id.to_string()
            )
            .await,
            0,
            "{name}"
        );
        assert_eq!(
            raw.count(
                "worker_task_attempt_events",
                "task_id",
                &task.id.to_string()
            )
            .await,
            0,
            "{name}"
        );
        assert_eq!(
            raw.count("event_waits", "instance_id", &id).await,
            0,
            "{name}"
        );
    }
}

/// D-01: a terminal parent that still has any child row is not a candidate
/// (the purge could never delete it unless the whole family is in the batch),
/// so blocked parents cannot fill the oldest-first window; once the child is
/// gone the parent becomes a candidate.
#[tokio::test]
async fn gc_candidates_exclude_parents_with_children() {
    for backend in backends().await {
        let (name, storage, raw) = (backend.name(), Arc::clone(&backend.storage), &backend.raw);
        let storage = storage.as_ref();
        let tenant = TenantId::unchecked(format!("t-ret-{}", Uuid::new_v4()));
        let seq = sequence(&tenant);
        storage.create_sequence(&seq).await.unwrap();

        let blocked = instance(&tenant, seq.id, InstanceState::Completed, None);
        create(storage, raw, &blocked).await;
        let live_child = instance(&tenant, seq.id, InstanceState::Running, Some(blocked.id));
        create(storage, raw, &live_child).await;
        let free = instance(&tenant, seq.id, InstanceState::Completed, None);
        create(storage, raw, &free).await;

        let cutoff = Utc.with_ymd_and_hms(2000, 1, 2, 0, 0, 0).unwrap();
        let candidates = async {
            storage
                .resources()?
                .list_instance_gc_candidates(cutoff, 10_000)
                .await
        }
        .await
        .unwrap();
        assert!(candidates.contains(&free.id), "{name}");
        assert!(
            !candidates.contains(&blocked.id),
            "{name}: parent with a child must not be a candidate"
        );
    }
}

/// The auxiliary sweep deletes old rows of the append-only tables it covers
/// and leaves fresh ones alone.
#[tokio::test]
async fn auxiliary_retention_deletes_only_expired_rows() {
    for backend in backends().await {
        let (name, storage, raw) = (backend.name(), Arc::clone(&backend.storage), &backend.raw);
        let storage = storage.as_ref();
        let resources = storage.resources().unwrap();
        // Stopped node that went silent long ago vs. one still heartbeating.
        let mut node_ids = Vec::new();
        for _ in 0..2 {
            let id = Uuid::now_v7();
            storage
                .register_node(&orch8_types::cluster::ClusterNode {
                    id,
                    name: format!("n-{id}"),
                    status: orch8_types::cluster::NodeStatus::Stopped,
                    registered_at: Utc::now(),
                    last_heartbeat_at: Utc::now(),
                    drain: false,
                    drain_started_at: None,
                    stopped_at: Some(Utc::now()),
                    capabilities_withdrawn: true,
                    execution_handoff_evidence: None,
                })
                .await
                .unwrap();
            node_ids.push(id);
        }
        raw.backdate(
            "cluster_nodes",
            "last_heartbeat_at",
            "id",
            &node_ids[0].to_string(),
            y2000(),
        )
        .await;

        // Stale vs. fresh worker registration.
        let workers = [
            format!("w-old-{}", Uuid::new_v4()),
            format!("w-new-{}", Uuid::new_v4()),
        ];
        for worker in &workers {
            storage
                .upsert_worker_registration(&orch8_types::worker::WorkerRegistration {
                    worker_id: worker.clone(),
                    handler_name: "h".into(),
                    queue_name: None,
                    version: None,
                    tenant_id: None,
                    last_seen_at: Utc::now(),
                    available_poll_slots: None,
                })
                .await
                .unwrap();
        }
        raw.backdate(
            "worker_registrations",
            "last_seen_at",
            "worker_id",
            &workers[0],
            y2000(),
        )
        .await;

        let cutoff = Some(Utc.with_ymd_and_hms(2000, 1, 2, 0, 0, 0).unwrap());
        let retention = AuxiliaryRetention {
            stopped_nodes_before: cutoff,
            worker_registrations_before: cutoff,
            worker_attempt_events_before: cutoff,
            settled_events_before: cutoff,
            sub_tenant_executions_before: cutoff,
            mobile_errors_before: cutoff,
            mobile_terminal_status_before: cutoff,
            mobile_settled_approvals_before: cutoff,
        };
        resources
            .delete_expired_auxiliary(&retention, 1000)
            .await
            .unwrap();

        assert_eq!(
            raw.count("cluster_nodes", "id", &node_ids[0].to_string())
                .await,
            0,
            "{name}: silent stopped node pruned"
        );
        assert_eq!(
            raw.count("cluster_nodes", "id", &node_ids[1].to_string())
                .await,
            1,
            "{name}: recently-heartbeating node kept"
        );
        assert_eq!(
            raw.count("worker_registrations", "worker_id", &workers[0])
                .await,
            0,
            "{name}"
        );
        assert_eq!(
            raw.count("worker_registrations", "worker_id", &workers[1])
                .await,
            1,
            "{name}"
        );
    }
}

/// The purge deletes a continuity's rows table by table before the
/// `continuity_executions` row; a new table with an FK to it that the purge
/// does not know about would make every purge batch fail on the FK. Keep
/// this list in sync with `CONTINUITY_CHILD_TABLES` in both backends'
/// `instances.rs`.
#[tokio::test]
async fn purge_knows_every_continuity_child_table() {
    let Some(pg) = TestPostgres::fresh().await else {
        return;
    };
    let mut referencing: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT c.conrelid::regclass::text FROM pg_constraint c \
         WHERE c.contype = 'f' AND c.confrelid = 'continuity_executions'::regclass",
    )
    .fetch_all(pg.pool())
    .await
    .unwrap();
    referencing.sort();
    let mut known = vec![
        "attention_tasks",
        "budget_reservations",
        "compensation_runs",
        "continuation_grants",
        "continuity_locations",
        "continuity_stream_frames",
        "continuity_streams",
        "capsule_source_cuts",
        "capsule_effect_imports",
        "continuity_effect_guards",
        "effect_attempt_bindings",
        "effect_receipts",
        "evaluation_scores",
        "execution_capsules",
        "execution_handoffs",
        "invariant_results",
        "live_migrations",
        "placement_decisions",
        "provenance_entries",
        "what_if_runs",
        "worker_report_intents",
    ];
    known.sort_unstable();
    assert_eq!(referencing, known);
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_gc_waiting_for_owner_does_not_hold_its_native_parent() {
    let Some(backend) = TestBackend::postgres().await else {
        return;
    };
    let (done, mut receipt) = effect_gc_fixture(&backend, true).await;
    let mut writer = backend.pg_pool().begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    sqlx::query("SELECT continuity_id FROM continuity_executions WHERE tenant_id=$1 AND continuity_id=$2 FOR UPDATE")
        .bind(receipt.tenant_id.as_str()).bind(receipt.continuity_id.into_uuid()).fetch_one(&mut *writer).await.unwrap();
    let storage = Arc::clone(&backend.storage);
    let purge = tokio::spawn(async move {
        async {
            storage
                .resources()?
                .purge_terminal_instances(&[done.id])
                .await
        }
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(backend.pg_pool())
            .await
            .unwrap();
            if blocked {
                break;
            }
            assert!(!purge.is_finished(), "GC must fence the held owner");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    sqlx::query("SET LOCAL lock_timeout='500ms'")
        .execute(&mut *writer)
        .await
        .unwrap();
    let update = sqlx::query("UPDATE task_instances SET updated_at=updated_at WHERE id=$1")
        .bind(done.id.into_uuid())
        .execute(&mut *writer)
        .await;
    if let Err(error) = update {
        writer.rollback().await.unwrap();
        let _ = purge.await;
        panic!(
            "GC locked the native parent before the owner's completion could update it: {error}"
        );
    }
    receipt
        .transition(EffectState::Dispatched, Utc::now())
        .unwrap();
    sqlx::query("UPDATE effect_receipts SET state='dispatched',record=$1 WHERE id=$2")
        .bind(serde_json::to_value(&receipt).unwrap())
        .bind(receipt.id.into_uuid())
        .execute(&mut *writer)
        .await
        .unwrap();
    writer.commit().await.unwrap();
    assert_eq!(
        purge.await.unwrap().unwrap(),
        0,
        "GC lost newly dispatched evidence"
    );
    assert!(
        backend
            .storage
            .get_instance(done.id)
            .await
            .unwrap()
            .is_some()
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_gc_skips_busy_namespace_and_still_cleans_healthy_history() {
    let Some(backend) = TestBackend::postgres().await else {
        return;
    };
    let (busy, receipt) = effect_gc_fixture(&backend, true).await;
    let (healthy, _) = effect_gc_fixture(&backend, true).await;
    let mut writer = backend.pg_pool().begin().await.unwrap();
    let key = serde_json::to_string(&(
        "orch8-continuity-instance",
        receipt.tenant_id.as_str(),
        busy.id,
    ))
    .unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
        .bind(key)
        .execute(&mut *writer)
        .await
        .unwrap();
    let storage = Arc::clone(&backend.storage);
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        storage
            .resources()?
            .purge_terminal_instances(&[busy.id, healthy.id])
            .await
    })
    .await;
    writer.rollback().await.unwrap();
    assert_eq!(
        result
            .expect("GC waited for a busy foreground namespace")
            .unwrap(),
        1
    );
    assert!(
        backend
            .storage
            .get_instance(busy.id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        backend
            .storage
            .get_instance(healthy.id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        async {
            backend
                .storage
                .resources()?
                .purge_terminal_instances(&[busy.id])
                .await
        }
        .await
        .unwrap(),
        1
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_failed_gc_rolls_back_evidence_and_releases_owner_before_returning() {
    let Some(backend) = TestBackend::postgres().await else {
        return;
    };
    let (done, receipt) = effect_gc_fixture(&backend, true).await;
    let mut control = backend.pg_pool().acquire().await.unwrap();
    sqlx::raw_sql("CREATE FUNCTION reject_native_gc_test() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected native GC failure'; END $$; CREATE TRIGGER reject_native_gc_test BEFORE DELETE ON task_instances FOR EACH ROW EXECUTE FUNCTION reject_native_gc_test();")
        .execute(backend.pg_pool()).await.unwrap();
    assert!(
        async {
            backend
                .storage
                .resources()?
                .purge_terminal_instances(&[done.id])
                .await
        }
        .await
        .is_err()
    );
    sqlx::query("SELECT continuity_id FROM continuity_executions WHERE tenant_id=$1 AND continuity_id=$2 FOR UPDATE NOWAIT")
        .bind(receipt.tenant_id.as_str()).bind(receipt.continuity_id.into_uuid()).fetch_one(&mut *control).await.expect("failed GC returned while holding the continuity lock");
    assert_eq!(
        async {
            backend
                .storage
                .continuity()?
                .get_effect_receipt(&receipt.tenant_id, receipt.id)
                .await
        }
        .await
        .unwrap()
        .unwrap(),
        receipt
    );
    assert!(
        backend
            .storage
            .get_instance(done.id)
            .await
            .unwrap()
            .is_some()
    );
}
