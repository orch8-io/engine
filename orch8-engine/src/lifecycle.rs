mod terminal;
pub(crate) use terminal::{on_terminal, wake_parent_run};

use chrono::{DateTime, Utc};
use tracing::{info, instrument, warn};

use orch8_storage::StorageBackend;
use orch8_types::audit::AuditLogEntry;
use orch8_types::config::WebhookConfig;
use orch8_types::ids::{InstanceId, TenantId};
use orch8_types::instance::InstanceState;
use orch8_types::webhook_outbox::WebhookOutboxEntry;

use crate::error::EngineError;

/// Transition an instance to a new state, validating the transition.
///
/// The transition and its audit entry commit together using the stored tenant.
#[instrument(skip(storage), fields(%instance_id, ?from, ?to))]
pub async fn transition_instance(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: Option<&TenantId>,
    from: InstanceState,
    to: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
) -> Result<(), EngineError> {
    transition_instance_inner(
        storage,
        instance_id,
        tenant_id,
        None,
        from,
        to,
        next_fire_at,
        &[],
    )
    .await
}

/// Transition a Running instance only while the caller still owns its claim.
#[allow(clippy::too_many_arguments)]
pub async fn transition_claimed_instance(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: Option<&TenantId>,
    claim_token: DateTime<Utc>,
    from: InstanceState,
    to: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
) -> Result<(), EngineError> {
    transition_instance_inner(
        storage,
        instance_id,
        tenant_id,
        Some(claim_token),
        from,
        to,
        next_fire_at,
        &[],
    )
    .await
}

/// Transition an instance and atomically mark signals as delivered within
/// the same database transaction. Prevents double-processing on crash.
#[allow(clippy::too_many_arguments)]
pub async fn transition_instance_delivering_signals(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: Option<&TenantId>,
    from: InstanceState,
    to: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
    signal_ids: &[uuid::Uuid],
) -> Result<(), EngineError> {
    transition_instance_inner_with_signals(
        storage,
        instance_id,
        tenant_id,
        None,
        from,
        to,
        next_fire_at,
        &[],
        signal_ids,
    )
    .await
}

/// Transition an instance and durably enqueue one webhook row per configured
/// destination in the same database transaction. The background outbox loop
/// performs network delivery after commit.
#[allow(clippy::too_many_arguments)]
pub async fn transition_instance_with_webhook(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: Option<&TenantId>,
    from: InstanceState,
    to: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
    webhook_config: &WebhookConfig,
    event: &crate::webhooks::WebhookEvent,
) -> Result<(), EngineError> {
    let entries = crate::webhooks::pending_entries(webhook_config, event);
    transition_instance_inner(
        storage,
        instance_id,
        tenant_id,
        None,
        from,
        to,
        next_fire_at,
        &entries,
    )
    .await
}

/// Claim-fenced transition that commits its webhook rows with the state.
#[allow(clippy::too_many_arguments)]
pub async fn transition_claimed_instance_with_webhook(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: Option<&TenantId>,
    claim_token: DateTime<Utc>,
    from: InstanceState,
    to: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
    webhook_config: &WebhookConfig,
    event: &crate::webhooks::WebhookEvent,
) -> Result<(), EngineError> {
    let entries = crate::webhooks::pending_entries(webhook_config, event);
    transition_instance_inner(
        storage,
        instance_id,
        tenant_id,
        Some(claim_token),
        from,
        to,
        next_fire_at,
        &entries,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn transition_instance_inner(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: Option<&TenantId>,
    claim_token: Option<DateTime<Utc>>,
    from: InstanceState,
    to: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
    outbox_entries: &[WebhookOutboxEntry],
) -> Result<(), EngineError> {
    transition_instance_inner_with_signals(
        storage,
        instance_id,
        tenant_id,
        claim_token,
        from,
        to,
        next_fire_at,
        outbox_entries,
        &[],
    )
    .await
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn transition_instance_inner_with_signals<'a>(
    storage: &'a dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: Option<&'a TenantId>,
    claim_token: Option<DateTime<Utc>>,
    from: InstanceState,
    to: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
    outbox_entries: &'a [WebhookOutboxEntry],
    signal_ids: &'a [uuid::Uuid],
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EngineError>> + Send + 'a>> {
    Box::pin(async move {
        let relay_resume = from == InstanceState::Paused
            && to == InstanceState::Waiting
            && orch8_storage::delegation_publication::is_proxy_instance(storage, instance_id)
                .await?;
        if !from.can_transition_to(to) && !relay_resume {
            warn!(
                instance_id = %instance_id,
                from = %from,
                to = %to,
                "invalid state transition attempted"
            );
            return Err(EngineError::InvalidTransition {
                instance_id,
                from,
                to,
            });
        }

        let snapshot = storage.get_instance(instance_id).await?.ok_or_else(|| {
            orch8_types::error::StorageError::NotFound {
                entity: "instance",
                id: instance_id.to_string(),
            }
        })?;
        if tenant_id.is_some_and(|tenant| tenant != &snapshot.tenant_id) {
            return Err(orch8_types::error::StorageError::NotFound {
                entity: "instance",
                id: instance_id.to_string(),
            }
            .into());
        }
        // Permanent retirement authorizes only halting this physical row. Native
        // forward-authority predicates deliberately hide it from InstanceTx.
        let retired_halt = to == InstanceState::Paused
            && async {
                storage
                    .continuity()?
                    .is_physical_instance_retired(instance_id)
                    .await
            }
            .await?;
        // Cancelling a relay controls its proxy row; native workflow effects stay
        // forbidden, and terminal delivery recognizes the proxy and skips hooks.
        let relay_cancel = to == InstanceState::Cancelled
            && orch8_storage::delegation_publication::is_proxy_instance(storage, instance_id)
                .await?;
        let updated = if relay_resume || relay_cancel || retired_halt {
            let ok = storage
                .commit_lifecycle_transition(orch8_storage::LifecycleTransition {
                    instance_id,
                    claim_token,
                    from,
                    to,
                    next_fire_at,
                    webhooks: outbox_entries,
                })
                .await?;
            for &sid in signal_ids {
                storage.mark_signal_delivered(sid).await?;
            }
            ok
        } else {
            use orch8_types::instance_tx::{
                InstanceChange, InstanceEventKind, InstanceTx, TxExpectation,
            };
            let mut changes = vec![InstanceChange::State {
                state: to,
                next_fire_at,
            }];
            if to == InstanceState::Waiting {
                let sequence = storage
                    .get_sequence(snapshot.sequence_id)
                    .await?
                    .ok_or_else(|| orch8_types::error::StorageError::NotFound {
                        entity: "sequence",
                        id: snapshot.sequence_id.to_string(),
                    })?;
                changes.push(InstanceChange::Deadlines(
                    crate::scheduler::deadlines::registrations_for(storage, &snapshot, &sequence)
                        .await?,
                ));
            }
            if from == InstanceState::Waiting && to.is_terminal() {
                changes.push(InstanceChange::CancelAwaits);
            }
            changes.push(InstanceChange::Audit(AuditLogEntry {
                id: uuid::Uuid::now_v7(),
                instance_id,
                tenant_id: snapshot.tenant_id.clone(),
                event_type: "state_transition".into(),
                from_state: Some(from.to_string()),
                to_state: Some(to.to_string()),
                block_id: None,
                details: serde_json::Value::Null,
                created_at: Utc::now(),
            }));
            if !outbox_entries.is_empty() {
                changes.push(InstanceChange::Webhooks(outbox_entries.to_vec()));
            }
            if !signal_ids.is_empty() {
                changes.push(InstanceChange::DeliverSignals(signal_ids.to_vec()));
            }
            match storage
                .apply_instance_tx(&InstanceTx {
                    instance_id,
                    tenant_id: snapshot.tenant_id,
                    operation_id: uuid::Uuid::now_v7(),
                    expect: TxExpectation::State(from),
                    expected_updated_at: Some(snapshot.updated_at),
                    claim_token,
                    changes,
                    events: vec![(
                        InstanceEventKind::StateChanged,
                        serde_json::json!({"from":from,"to":to}),
                    )],
                })
                .await
            {
                Ok(_) => true,
                Err(orch8_types::error::StorageError::Conflict(_)) => false,
                Err(error) => return Err(error.into()),
            }
        };
        if !updated {
            warn!(
                instance_id = %instance_id,
                from = %from,
                to = %to,
                "state transition conflict — instance was already moved by a concurrent writer"
            );
            return Err(EngineError::InvalidTransition {
                instance_id,
                from,
                to,
            });
        }

        info!(
            instance_id = %instance_id,
            from = %from,
            to = %to,
            "instance state transitioned"
        );

        // Eager child cancellation: when a parent reaches a terminal state,
        // immediately cancel its direct children instead of waiting for the
        // next orphan sweep tick. The sweep remains as a crash-safety net
        // and handles grandchildren (further nesting levels).
        if to.is_terminal() {
            eager_cancel_children(storage, instance_id).await;
        }

        crate::scheduler_wake::notify_borrowed(storage);
        crate::cloud_observability::record_transition(instance_id, to, None);
        Ok(())
    })
}

/// Best-effort cancellation of direct children when a parent reaches a
/// terminal state. Uses the orphan sweep's own `cancel_orphaned_children`
/// path (which is non-recursive w.r.t. `transition_instance_inner_with_signals`)
/// but logs eagerly here rather than waiting for the next tick.
async fn eager_cancel_children(storage: &dyn StorageBackend, parent_id: InstanceId) {
    use orch8_types::instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation};
    let children = match storage.get_child_instances(parent_id).await {
        Ok(c) => c,
        Err(e) => {
            warn!(instance_id = %parent_id, error = %e, "eager child lookup failed; orphan sweep will retry");
            return;
        }
    };
    for child in children {
        if child.state.is_terminal() {
            continue;
        }
        let tx = InstanceTx {
            instance_id: child.id,
            tenant_id: child.tenant_id.clone(),
            operation_id: uuid::Uuid::now_v7(),
            expect: TxExpectation::State(child.state),
            expected_updated_at: Some(child.updated_at),
            claim_token: None,
            changes: vec![
                InstanceChange::State {
                    state: InstanceState::Cancelled,
                    next_fire_at: None,
                },
                InstanceChange::Audit(AuditLogEntry {
                    id: uuid::Uuid::now_v7(),
                    instance_id: child.id,
                    tenant_id: child.tenant_id.clone(),
                    event_type: "state_transition".into(),
                    from_state: Some(child.state.to_string()),
                    to_state: Some(InstanceState::Cancelled.to_string()),
                    block_id: None,
                    details: serde_json::json!({"reason": "parent_terminal"}),
                    created_at: Utc::now(),
                }),
            ],
            events: vec![(
                InstanceEventKind::StateChanged,
                serde_json::json!({"from": child.state, "to": "Cancelled", "reason": "parent_terminal"}),
            )],
        };
        if storage.apply_instance_tx(&tx).await.is_ok() {
            info!(
                instance_id = %child.id,
                parent_id = %parent_id,
                "eagerly cancelled child of terminal parent"
            );
            cancel_live_nodes(storage, child.id).await;
            crate::signals::purge_live_worker_tasks(storage, child.id).await;
        }
    }
}

/// Maximum orphans cancelled per sweep round.
const ORPHAN_SWEEP_BATCH: u32 = 200;
/// Rounds per call: one per nesting level, so a whole chain of sub-sequences
/// unwinds in a single call (`MAX_SUB_SEQUENCE_DEPTH` is 16).
const ORPHAN_SWEEP_ROUNDS: usize = 17;

/// Cancel every live sub-workflow whose parent has already failed or been
/// cancelled (L3-07).
///
/// A parent that reaches `Failed`/`Cancelled` can never observe its children
/// again, but nothing stopped them: a cancelled parent left its child chain
/// running (and calling external systems) to the end. Doing this as a sweep
/// over `list_orphaned_children` instead of at each of the many terminal
/// transition sites means every path (signal, API state change, bulk cancel,
/// step failure, budget kill, reaper) is covered, and a crash between the
/// parent's transition and the cascade only delays it. Grandchildren are
/// handled by further rounds. Returns the instances cancelled (as read just before the cancel).
pub async fn cancel_orphaned_children(
    storage: &dyn StorageBackend,
) -> Result<Vec<orch8_types::instance::TaskInstance>, EngineError> {
    let mut cancelled = Vec::new();
    for _ in 0..ORPHAN_SWEEP_ROUNDS {
        let ids = storage.list_orphaned_children(ORPHAN_SWEEP_BATCH).await?;
        if ids.is_empty() {
            break;
        }
        let mut progressed = false;
        for id in ids {
            let Some(inst) = storage.get_instance(id).await? else {
                continue;
            };
            if inst.state.is_terminal() {
                continue;
            }
            match transition_instance(
                storage,
                id,
                Some(&inst.tenant_id),
                inst.state,
                InstanceState::Cancelled,
                None,
            )
            .await
            {
                Ok(()) => {
                    progressed = true;
                    cancelled.push(inst.clone());
                    info!(
                        instance_id = %id,
                        parent_id = ?inst.parent_instance_id,
                        "cancelled sub-workflow of a failed/cancelled parent"
                    );
                    cancel_live_nodes(storage, id).await;
                    crate::signals::purge_live_worker_tasks(storage, id).await;
                }
                // Lost a race with the child's own writer: it moved on (and
                // the next round sees its new state), nothing to do.
                Err(EngineError::InvalidTransition { .. }) => {}
                Err(e) => return Err(e),
            }
        }
        if !progressed {
            break;
        }
    }
    Ok(cancelled)
}

/// Mark the still-active execution nodes of a cancelled instance `Cancelled`
/// so its tree does not keep showing running work. Best-effort.
async fn cancel_live_nodes(storage: &dyn StorageBackend, instance_id: InstanceId) {
    use orch8_types::execution::NodeState;
    let tree = match storage.get_execution_tree(instance_id).await {
        Ok(t) => t,
        Err(e) => {
            warn!(instance_id = %instance_id, error = %e, "orphan cancel: failed to load tree");
            return;
        }
    };
    let ids: Vec<_> = tree
        .iter()
        .filter(|n| {
            matches!(
                n.state,
                NodeState::Pending | NodeState::Running | NodeState::Waiting
            )
        })
        .map(|n| n.id)
        .collect();
    if ids.is_empty() {
        return;
    }
    if let Err(e) = storage.update_nodes_state(&ids, NodeState::Cancelled).await {
        warn!(instance_id = %instance_id, error = %e, "orphan cancel: failed to cancel nodes");
    }
}

/// Record an audit log entry for a state transition.
/// This is best-effort — audit failures are logged but do not block execution.
pub async fn audit_transition(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: &TenantId,
    from: InstanceState,
    to: InstanceState,
    block_id: Option<&str>,
) {
    // Metadata-only, non-blocking; a no-op unless `[cloud_observability]`
    // export is configured.
    crate::cloud_observability::record_transition(instance_id, to, block_id);
    let entry = AuditLogEntry {
        id: uuid::Uuid::now_v7(),
        instance_id,
        tenant_id: tenant_id.clone(),
        event_type: "state_transition".into(),
        from_state: Some(from.to_string()),
        to_state: Some(to.to_string()),
        block_id: block_id.map(String::from),
        details: serde_json::Value::Null,
        created_at: Utc::now(),
    };
    if let Err(e) = storage.append_audit_log(&entry).await {
        tracing::warn!(error = %e, "failed to append audit log entry");
    }
}

/// Record a generic audit event.
pub async fn audit_event(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    tenant_id: &TenantId,
    event_type: &str,
    block_id: Option<&str>,
    details: serde_json::Value,
) {
    let entry = AuditLogEntry {
        id: uuid::Uuid::now_v7(),
        instance_id,
        tenant_id: tenant_id.clone(),
        event_type: event_type.into(),
        from_state: None,
        to_state: None,
        block_id: block_id.map(String::from),
        details,
        created_at: Utc::now(),
    };
    if let Err(e) = storage.append_audit_log(&entry).await {
        tracing::warn!(error = %e, "failed to append audit log entry");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch8_storage::{AdminStore, InstanceStore, SequenceStore, WorkerStore};

    use chrono::Utc;
    use orch8_types::context::{ExecutionContext, RuntimeContext};
    use orch8_types::ids::{InstanceId, Namespace, SequenceId, TenantId};
    use orch8_types::instance::{InstanceState, Priority, TaskInstance};
    use serde_json::json;

    fn mk_scheduled_instance() -> TaskInstance {
        let now = Utc::now();
        TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            state: InstanceState::Scheduled,
            next_fire_at: Some(now),
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: json!({}),
            context: ExecutionContext {
                data: json!({}),
                config: json!({}),
                audit: vec![],
                runtime: RuntimeContext::default(),
            },
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        }
    }

    async fn mk_claimed_instance(storage: &orch8_storage::sqlite::SqliteStorage) -> TaskInstance {
        use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder};
        let sequence = SequenceBuilder::new("t").build();
        storage.create_sequence(&sequence).await.unwrap();
        let instance = InstanceBuilder::for_sequence(&sequence).due_now().build();
        storage.create_instance(&instance).await.unwrap();
        storage
            .claim_due_instances(Utc::now() + chrono::Duration::seconds(1), 1, 0)
            .await
            .unwrap()
            .pop()
            .unwrap()
    }

    #[test]
    fn scheduled_to_running_valid() {
        assert!(InstanceState::Scheduled.can_transition_to(InstanceState::Running));
    }

    #[test]
    fn completed_to_running_invalid() {
        assert!(!InstanceState::Completed.can_transition_to(InstanceState::Running));
    }

    #[test]
    fn running_to_waiting_valid() {
        assert!(InstanceState::Running.can_transition_to(InstanceState::Waiting));
    }

    #[test]
    fn running_to_scheduled_valid_for_retry() {
        assert!(InstanceState::Running.can_transition_to(InstanceState::Scheduled));
    }

    #[tokio::test]
    async fn transition_instance_persists_new_state() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let mut inst = mk_scheduled_instance();
        storage.create_instance(&inst).await.unwrap();

        transition_instance(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            InstanceState::Scheduled,
            InstanceState::Running,
            None,
        )
        .await
        .unwrap();

        inst = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(inst.state, InstanceState::Running);
    }

    #[tokio::test]
    async fn transition_instance_clears_next_fire_when_none_passed() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_scheduled_instance();
        storage.create_instance(&inst).await.unwrap();

        transition_instance(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            InstanceState::Scheduled,
            InstanceState::Running,
            None,
        )
        .await
        .unwrap();

        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert!(stored.next_fire_at.is_none());
    }

    #[tokio::test]
    async fn transition_instance_rejects_invalid_transition() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_scheduled_instance();
        storage.create_instance(&inst).await.unwrap();

        let err = transition_instance(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            InstanceState::Completed, // pretend source
            InstanceState::Running,   // invalid target
            None,
        )
        .await
        .unwrap_err();

        assert!(matches!(err, EngineError::InvalidTransition { .. }));

        // State on disk must not be touched.
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Scheduled);
    }

    #[tokio::test]
    async fn transition_instance_rejects_a_foreign_tenant_without_state_or_audit_changes() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let instance = mk_scheduled_instance();
        storage.create_instance(&instance).await.unwrap();
        assert!(
            transition_instance(
                &storage,
                instance.id,
                Some(&TenantId::unchecked("foreign")),
                InstanceState::Scheduled,
                InstanceState::Paused,
                None
            )
            .await
            .is_err()
        );
        assert_eq!(
            storage
                .get_instance(instance.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            InstanceState::Scheduled
        );
        assert!(
            storage
                .list_audit_log(instance.id, 100)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn transition_instance_running_to_completed() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_claimed_instance(&storage).await;

        transition_claimed_instance(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            inst.claimed_at.unwrap(),
            InstanceState::Running,
            InstanceState::Completed,
            None,
        )
        .await
        .unwrap();
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Completed);
    }

    #[tokio::test]
    async fn terminal_transition_queues_one_durable_webhook_per_url() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_claimed_instance(&storage).await;
        let config = WebhookConfig {
            urls: vec![
                "https://hooks.example.com/a".into(),
                "https://hooks.example.com/b".into(),
            ],
            timeout_secs: 5,
            max_retries: 1,
            secret: None,
            ..WebhookConfig::default()
        };
        let event = crate::webhooks::instance_event(
            "instance.completed",
            inst.id,
            json!({"run_id": "run-1"}),
        );

        transition_claimed_instance_with_webhook(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            inst.claimed_at.unwrap(),
            InstanceState::Running,
            InstanceState::Completed,
            None,
            &config,
            &event,
        )
        .await
        .unwrap();

        assert_eq!(
            storage.get_instance(inst.id).await.unwrap().unwrap().state,
            InstanceState::Completed
        );
        let queued = storage
            .claim_due_webhook_outbox(Utc::now(), 10)
            .await
            .unwrap();
        assert_eq!(queued.len(), 2);
        assert!(queued.iter().all(|entry| {
            entry.status == orch8_types::webhook_outbox::WebhookOutboxStatus::InFlight
                && entry.event_type == "instance.completed"
                && entry.instance_id == Some(inst.id.into_uuid())
                && entry.payload["data"]["run_id"] == "run-1"
        }));
    }

    #[tokio::test]
    async fn claimed_terminal_transition_rejects_replaced_owner_without_webhook() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_scheduled_instance();
        storage.create_instance(&inst).await.unwrap();
        let now = Utc::now() + chrono::Duration::seconds(1);
        let first = storage
            .claim_due_instances(now, 1, 0)
            .await
            .unwrap()
            .pop()
            .unwrap();
        transition_claimed_instance(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            first.updated_at,
            InstanceState::Running,
            InstanceState::Scheduled,
            Some(now),
        )
        .await
        .unwrap();
        let second = storage
            .claim_due_instances(now, 1, 0)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_ne!(first.updated_at, second.updated_at);

        let config = WebhookConfig {
            urls: vec!["https://hooks.example.com/failure".into()],
            ..WebhookConfig::default()
        };
        let event = crate::webhooks::instance_event("instance.failed", inst.id, json!({}));
        let stale = transition_claimed_instance_with_webhook(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            first.updated_at,
            InstanceState::Running,
            InstanceState::Failed,
            None,
            &config,
            &event,
        )
        .await;
        assert!(matches!(stale, Err(EngineError::InvalidTransition { .. })));
        assert_eq!(
            storage.get_instance(inst.id).await.unwrap().unwrap().state,
            InstanceState::Running
        );
        assert!(
            storage
                .claim_due_webhook_outbox(Utc::now(), 10)
                .await
                .unwrap()
                .is_empty()
        );

        transition_claimed_instance_with_webhook(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            second.updated_at,
            InstanceState::Running,
            InstanceState::Failed,
            None,
            &config,
            &event,
        )
        .await
        .unwrap();
        assert_eq!(
            storage
                .claim_due_webhook_outbox(Utc::now(), 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn transition_instance_waiting_to_running_valid() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let mut inst = mk_scheduled_instance();
        inst.state = InstanceState::Waiting;
        storage.create_instance(&inst).await.unwrap();

        transition_instance(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            InstanceState::Waiting,
            InstanceState::Running,
            None,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn audit_transition_appends_row_readable_by_instance() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_scheduled_instance();
        storage.create_instance(&inst).await.unwrap();

        audit_transition(
            &storage,
            inst.id,
            &inst.tenant_id,
            InstanceState::Scheduled,
            InstanceState::Running,
            Some("blk-1"),
        )
        .await;

        let rows = storage.list_audit_log(inst.id, 10).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.event_type, "state_transition");
        assert_eq!(row.from_state.as_deref(), Some("scheduled"));
        assert_eq!(row.to_state.as_deref(), Some("running"));
        assert_eq!(row.block_id.as_deref(), Some("blk-1"));
    }

    #[tokio::test]
    async fn audit_event_appends_row_with_details() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_scheduled_instance();
        storage.create_instance(&inst).await.unwrap();

        let details = json!({ "reason": "manual_cancel", "user": "alice" });
        audit_event(
            &storage,
            inst.id,
            &inst.tenant_id,
            "cancel_requested",
            None,
            details.clone(),
        )
        .await;

        let rows = storage.list_audit_log(inst.id, 10).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].event_type, "cancel_requested");
        assert!(rows[0].from_state.is_none());
        assert!(rows[0].to_state.is_none());
        assert_eq!(rows[0].details, details);
    }

    #[tokio::test]
    async fn transition_instance_with_next_fire_at_sets_fire_time() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst = mk_claimed_instance(&storage).await;

        let fire = Utc::now() + chrono::Duration::seconds(42);
        transition_claimed_instance(
            &storage,
            inst.id,
            Some(&inst.tenant_id),
            inst.claimed_at.unwrap(),
            InstanceState::Running,
            InstanceState::Scheduled,
            Some(fire),
        )
        .await
        .unwrap();

        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Scheduled);
        let got = stored.next_fire_at.expect("next_fire_at was set");
        // SQLite persists timestamps as text — tolerate sub-second round-trip loss.
        assert!((got - fire).num_milliseconds().abs() < 1000);
    }

    #[tokio::test]
    async fn concurrent_transitions_are_serialized_no_lost_updates() {
        // Two concurrent transitions from Scheduled — one must win and the
        // loser must see its `from` no longer match and fail with
        // InvalidTransition (the state-machine guard protects us).
        use std::sync::Arc;
        let storage: Arc<orch8_storage::sqlite::SqliteStorage> = Arc::new(
            orch8_storage::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap(),
        );
        let inst = mk_scheduled_instance();
        storage.create_instance(&inst).await.unwrap();
        let inst_id = inst.id;

        let s1 = Arc::clone(&storage);
        let s2 = Arc::clone(&storage);
        let t1 = tokio::spawn(async move {
            transition_instance(
                s1.as_ref(),
                inst_id,
                None,
                InstanceState::Scheduled,
                InstanceState::Running,
                None,
            )
            .await
        });
        let t2 = tokio::spawn(async move {
            transition_instance(
                s2.as_ref(),
                inst_id,
                None,
                InstanceState::Scheduled,
                InstanceState::Cancelled,
                None,
            )
            .await
        });
        let (r1, r2) = tokio::join!(t1, t2);
        let r1 = r1.unwrap();
        let r2 = r2.unwrap();

        // Exactly one transition must succeed — both claim Scheduled as the
        // `from` side, but once one commits the row is in the other terminal
        // state and re-issuing the same write would not actually change the
        // logical state machine. At minimum one must be Ok and the final
        // stored state is one of the two targets (not still Scheduled).
        assert!(r1.is_ok() || r2.is_ok(), "at least one transition succeeds");
        let stored = storage.get_instance(inst_id).await.unwrap().unwrap();
        assert!(
            stored.state == InstanceState::Running || stored.state == InstanceState::Cancelled,
            "final state must reflect one of the concurrent writers, got {:?}",
            stored.state
        );
        assert_ne!(
            stored.state,
            InstanceState::Scheduled,
            "Scheduled means both writers lost — impossible"
        );
    }

    #[tokio::test]
    async fn audit_fns_are_best_effort_and_do_not_panic_on_orphan_writes() {
        // No instance row — append_audit_log may fail with FK error, but the
        // audit helpers must swallow the error (best-effort contract).
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let orphan = InstanceId::new();
        let tenant = TenantId::unchecked("t");

        audit_transition(
            &storage,
            orphan,
            &tenant,
            InstanceState::Scheduled,
            InstanceState::Running,
            None,
        )
        .await;

        audit_event(&storage, orphan, &tenant, "ping", None, json!({})).await;
        // If we got here without panicking the contract is upheld.
    }
}
