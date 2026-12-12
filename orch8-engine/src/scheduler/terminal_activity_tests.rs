//! Public single-shot idle/restart regressions. The flag must cover bounded
//! durable delivery even when no workflow step itself advances.
use super::*;
use orch8_storage::testing::{
    backends::{BackendKind, RawPool, TestBackend},
    fixtures::{InstanceBuilder, SequenceBuilder, StepBuilder},
};
use orch8_types::{
    execution::{BlockType, ExecutionNode, NodeState},
    ids::ExecutionNodeId,
    sequence::{SagaDef, SagaStep},
};
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering as AtomicOrdering},
};

async fn single_tick(
    storage: &Arc<dyn StorageBackend>,
    handlers: &Arc<HandlerRegistry>,
    config: &SchedulerConfig,
) -> TickOnceResult {
    // New scheduler services each call model restarting the embedded driver.
    tick_once(
        storage,
        handlers,
        &Arc::new(Semaphore::new(2)),
        config,
        &Arc::new(SequenceCache::new(8, Duration::from_secs(60))),
        &CancellationToken::new(),
    )
    .await
    .unwrap()
}

fn bounded_config() -> SchedulerConfig {
    SchedulerConfig {
        batch_size: 1,
        webhooks: WebhookConfig {
            urls: vec!["https://terminal.example.test/events".into()],
            ..WebhookConfig::default()
        },
        ..SchedulerConfig::default()
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // One four-backend end-to-end bounded delivery scenario.
async fn single_shot_batch_one_drains_four_terminal_policies_before_public_idle() {
    for backend in TestBackend::all(&BackendKind::ALL).await {
        let storage = Arc::clone(&backend.storage);
        let mut sequence = SequenceBuilder::new("terminal-idle")
            .block(BlockDefinition::Saga(Box::new(SagaDef {
                id: BlockId::new("saga"),
                steps: vec![SagaStep {
                    id: BlockId::new("action"),
                    action: Box::new(BlockDefinition::Step(Box::new(
                        StepBuilder::new("action", "noop").build(),
                    ))),
                    compensation: Some(Box::new(BlockDefinition::Step(Box::new(
                        StepBuilder::new("compensation", "record").build(),
                    )))),
                }],
            })))
            .build();
        sequence.on_cancel = Some(vec![BlockDefinition::Step(Box::new(
            StepBuilder::new("cleanup", "record").build(),
        ))]);
        storage.create_sequence(&sequence).await.unwrap();
        let mut instance = InstanceBuilder::for_sequence(&sequence)
            .state(InstanceState::Waiting)
            .build();
        instance.context.runtime.run_id = Some("cancelled-run".into());
        storage.create_instance(&instance).await.unwrap();
        let saga_id = ExecutionNodeId::new();
        let node = |id, block: &str, parent, branch, state, kind| ExecutionNode {
            id,
            instance_id: instance.id,
            block_id: BlockId::new(block),
            parent_id: parent,
            block_type: kind,
            branch_index: branch,
            state,
            started_at: Some(Utc::now()),
            completed_at: None,
        };
        storage
            .create_execution_nodes_batch(&[
                node(
                    saga_id,
                    "saga",
                    None,
                    None,
                    NodeState::Running,
                    BlockType::Saga,
                ),
                node(
                    ExecutionNodeId::new(),
                    "action",
                    Some(saga_id),
                    Some(0),
                    NodeState::Completed,
                    BlockType::Step,
                ),
                node(
                    ExecutionNodeId::new(),
                    "compensation",
                    Some(saga_id),
                    Some(1),
                    NodeState::Pending,
                    BlockType::Step,
                ),
            ])
            .await
            .unwrap();
        storage
            .conditional_update_instance_state(
                instance.id,
                InstanceState::Waiting,
                InstanceState::Cancelled,
                None,
            )
            .await
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&seen);
        let mut registry = HandlerRegistry::new();
        registry.register("record", move |ctx| {
            let captured = Arc::clone(&captured);
            async move {
                captured.lock().unwrap().push(ctx.block_id.to_string());
                Ok(serde_json::json!({}))
            }
        });
        let handlers = Arc::new(registry);
        let config = bounded_config();
        let first = single_tick(&storage, &handlers, &config).await;
        assert_eq!(first.instances_advanced, 0);
        assert_eq!(first.steps_executed, 0);
        assert!(
            first.has_pending_work,
            "{}: fourth policy must keep the zero-step driver active",
            backend.name()
        );
        assert!(first.next_wake_at.is_some());
        let mut idle = false;
        for _ in 0..8 {
            if !single_tick(&storage, &handlers, &config)
                .await
                .has_pending_work
            {
                idle = true;
                break;
            }
        }
        assert!(idle, "bounded passes eventually acknowledge the backlog");
        assert_eq!(*seen.lock().unwrap(), ["compensation", "cleanup"]);
        assert!(
            storage
                .next_recoverable_work_at(Utc::now())
                .await
                .unwrap()
                .is_none()
        );
        let events = storage
            .claim_due_webhook_outbox(Utc::now(), 10)
            .await
            .unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type == "instance.cancelled")
                .count(),
            1
        );
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // Restart, lease expiry and ambiguity share the same durable fixture.
async fn single_shot_reports_future_claim_after_restart_without_spinning_on_ambiguity() {
    for backend in TestBackend::all(&BackendKind::ALL).await {
        let storage = Arc::clone(&backend.storage);
        let sequence = SequenceBuilder::new("terminal-restart-idle").build();
        storage.create_sequence(&sequence).await.unwrap();
        let instance = InstanceBuilder::for_sequence(&sequence)
            .state(InstanceState::Waiting)
            .build();
        storage.create_instance(&instance).await.unwrap();
        storage
            .conditional_update_instance_state(
                instance.id,
                InstanceState::Waiting,
                InstanceState::Cancelled,
                None,
            )
            .await
            .unwrap();
        let now = Utc::now();
        let lease = now + chrono::Duration::seconds(60);
        storage
            .claim_terminal_intents(now, lease, 64)
            .await
            .unwrap();
        let (view, calls) =
            orch8_storage::testing::faulty::FaultStorage::wrap(Arc::clone(&storage));
        let result = single_tick(&view, &Arc::new(HandlerRegistry::new()), &bounded_config()).await;
        assert!(
            result.has_pending_work,
            "leased delivery survives embedded-driver restart"
        );
        assert!(
            result.next_wake_at.is_some_and(|at| at > Utc::now()),
            "future lease supplies a sleep boundary"
        );
        assert_eq!(
            calls.calls("claim_terminal_intents"),
            3,
            "one tick never spins until a future lease expires"
        );
        let past = now - chrono::Duration::seconds(1);
        match &backend.raw {
            RawPool::Sqlite(pool) => {
                sqlx::query("UPDATE terminal_intents SET lease_until=?1 WHERE instance_id=?2")
                    .bind(past.to_rfc3339())
                    .bind(instance.id.to_string())
                    .execute(pool)
                    .await
                    .unwrap();
            }
            RawPool::Postgres(pool) => {
                sqlx::query("UPDATE terminal_intents SET lease_until=$1 WHERE instance_id=$2")
                    .bind(past)
                    .bind(instance.id.into_uuid())
                    .execute(pool)
                    .await
                    .unwrap();
            }
        }
        for _ in 0..8 {
            if !single_tick(
                &storage,
                &Arc::new(HandlerRegistry::new()),
                &bounded_config(),
            )
            .await
            .has_pending_work
            {
                break;
            }
        }
        assert!(
            storage
                .next_recoverable_work_at(Utc::now())
                .await
                .unwrap()
                .is_none()
        );
        let ambiguous = InstanceBuilder::for_sequence(&sequence)
            .state(InstanceState::Waiting)
            .build();
        storage.create_instance(&ambiguous).await.unwrap();
        storage
            .conditional_update_instance_state(
                ambiguous.id,
                InstanceState::Waiting,
                InstanceState::Failed,
                None,
            )
            .await
            .unwrap();
        match &backend.raw {
            RawPool::Sqlite(pool) => {
                sqlx::query("UPDATE terminal_intents SET status='ambiguous',lease_until=NULL WHERE instance_id=?1").bind(ambiguous.id.to_string()).execute(pool).await.unwrap();
            }
            RawPool::Postgres(pool) => {
                sqlx::query("UPDATE terminal_intents SET status='ambiguous',lease_until=NULL WHERE instance_id=$1").bind(ambiguous.id.into_uuid()).execute(pool).await.unwrap();
            }
        }
        let result = single_tick(
            &storage,
            &Arc::new(HandlerRegistry::new()),
            &bounded_config(),
        )
        .await;
        assert!(!result.has_pending_work);
        assert!(
            result.next_wake_at.is_none(),
            "operator-blocked ambiguity is not automatic delivery work"
        );
    }
}

#[tokio::test]
async fn single_shot_drains_terminal_commit_during_final_alert_only_sla_sweep() {
    for backend in TestBackend::all(&BackendKind::ALL).await {
        let raw = Arc::clone(&backend.storage);
        let mut sequence = SequenceBuilder::new("terminal-final-sweep").build();
        sequence.sla = Some(orch8_types::sequence::SlaPolicy {
            max_runtime: Some(Duration::from_secs(1)),
            ..Default::default()
        });
        sequence.on_failure = Some(vec![BlockDefinition::Step(Box::new(
            StepBuilder::new("cleanup", "record").build(),
        ))]);
        raw.create_sequence(&sequence).await.unwrap();
        let mut instance = InstanceBuilder::for_sequence(&sequence)
            .state(InstanceState::Paused)
            .build();
        instance.created_at = Utc::now() - chrono::Duration::hours(1);
        raw.create_instance(&instance).await.unwrap();
        let (storage, faults) =
            orch8_storage::testing::faulty::FaultStorage::wrap(Arc::clone(&raw));
        let paused = faults.on("save_block_output").times(1).pause();
        let seen = Arc::new(AtomicUsize::new(0));
        let captured = Arc::clone(&seen);
        let mut registry = HandlerRegistry::new();
        registry.register("record", move |_| {
            let captured = Arc::clone(&captured);
            async move {
                captured.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(serde_json::json!({}))
            }
        });
        let handlers = Arc::new(registry);
        let config = bounded_config();
        let work = {
            let storage = Arc::clone(&storage);
            let handlers = Arc::clone(&handlers);
            let config = config.clone();
            tokio::spawn(async move { single_tick(&storage, &handlers, &config).await })
        };
        tokio::time::timeout(Duration::from_secs(5), paused.entered())
            .await
            .unwrap();
        // SLA itself remains alert-only. A concurrent terminal writer lands
        // while its final sentinel write is paused.
        assert!(
            raw.conditional_update_instance_state(
                instance.id,
                InstanceState::Paused,
                InstanceState::Failed,
                None
            )
            .await
            .unwrap()
        );
        paused.release();
        let first = work.await.unwrap();
        assert!(
            first.has_pending_work || seen.load(AtomicOrdering::SeqCst) == 1,
            "{}: final-sweep terminal intent must not disappear behind idle",
            backend.name()
        );
        for _ in 0..8 {
            if !single_tick(&storage, &handlers, &config)
                .await
                .has_pending_work
            {
                break;
            }
        }
        assert_eq!(seen.load(AtomicOrdering::SeqCst), 1);
        assert!(
            storage
                .next_recoverable_work_at(Utc::now())
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn single_shot_keeps_a_leased_worker_report_visible_until_acknowledged() {
    use orch8_storage::{
        testing::fixtures::WorkerTaskBuilder,
        worker_report::{WorkerReportKind, WorkerReportSubmission},
    };
    for backend in TestBackend::all(&BackendKind::ALL).await {
        let storage = Arc::clone(&backend.storage);
        let sequence = SequenceBuilder::new("report-recovery-activity").build();
        storage.create_sequence(&sequence).await.unwrap();
        // Historical terminal fixture: only its retained worker report owes work.
        let instance = InstanceBuilder::for_sequence(&sequence)
            .state(InstanceState::Completed)
            .build();
        storage.create_instance(&instance).await.unwrap();
        let now = Utc::now();
        let lease = now + chrono::Duration::minutes(1);
        let token = uuid::Uuid::now_v7();
        let task = WorkerTaskBuilder::new(instance.id, "step", "noop")
            .claimed_by("worker", now)
            .build();
        let report = WorkerReportSubmission::new(
            &instance,
            &task,
            WorkerReportKind::Completed,
            &[],
            false,
            None,
        )
        .unwrap();
        let scope = report.scope();
        let record = serde_json::to_value(&report).unwrap();
        match &backend.raw {
            RawPool::Sqlite(pool) => {
                sqlx::query("INSERT INTO worker_report_intents(id,tenant_id,task_id,instance_id,claim_epoch,kind,record,breaker_applied,created_at,lease_token,lease_until) VALUES(?1,?2,?3,?4,1,'completed',?5,1,?6,?7,?8)").bind(scope.id.to_string()).bind(scope.tenant.as_str()).bind(task.id.to_string()).bind(instance.id.to_string()).bind(serde_json::to_string(&record).unwrap()).bind(now.to_rfc3339()).bind(token.to_string()).bind(lease.to_rfc3339()).execute(pool).await.unwrap();
            }
            RawPool::Postgres(pool) => {
                sqlx::query("INSERT INTO worker_report_intents(id,tenant_id,task_id,instance_id,claim_epoch,kind,record,breaker_applied,created_at,lease_token,lease_until) VALUES($1,$2,$3,$4,1,'completed',$5,TRUE,$6,$7,$8)").bind(scope.id).bind(scope.tenant.as_str()).bind(task.id).bind(instance.id.into_uuid()).bind(record).bind(now).bind(token).bind(lease).execute(pool).await.unwrap();
            }
        }
        let result = single_tick(
            &storage,
            &Arc::new(HandlerRegistry::new()),
            &bounded_config(),
        )
        .await;
        assert!(
            result.has_pending_work,
            "{}: a claimed report is recoverable work",
            backend.name()
        );
        assert!(result.next_wake_at.is_some_and(|at| at > now));
        assert_eq!(result.steps_executed, 0);
        match &backend.raw {
            RawPool::Sqlite(pool) => {
                sqlx::query("UPDATE worker_report_intents SET acked=1 WHERE id=?1")
                    .bind(scope.id.to_string())
                    .execute(pool)
                    .await
                    .unwrap();
            }
            RawPool::Postgres(pool) => {
                sqlx::query("UPDATE worker_report_intents SET acked=TRUE WHERE id=$1")
                    .bind(scope.id)
                    .execute(pool)
                    .await
                    .unwrap();
            }
        }
        assert!(
            !single_tick(
                &storage,
                &Arc::new(HandlerRegistry::new()),
                &bounded_config()
            )
            .await
            .has_pending_work
        );
    }
}
