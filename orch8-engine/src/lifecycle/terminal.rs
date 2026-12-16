//! Durable terminal policy delivery. External callbacks have a permanent
//! dispatch boundary: an interrupted callback is ambiguous, never replayed.
use crate::{
    error::EngineError,
    handlers::{HandlerRegistry, StepContext},
    scheduler::HookTasks,
};
use chrono::Utc;
use orch8_storage::StorageBackend;
use orch8_types::{
    config::WebhookConfig,
    execution::{BlockType, NodeState},
    instance::InstanceState,
    sequence::{BlockDefinition, StepDef},
    terminal::{TerminalClaim, TerminalDispatch, TerminalPolicy},
};
use std::sync::Arc;

/// Claim a bounded batch; the shared hook pool bounds actual callbacks. Dropped
/// pool submissions leave a durable lease that can be reclaimed after expiry.
pub(crate) async fn on_terminal(
    storage: &Arc<dyn StorageBackend>,
    handlers: &Arc<HandlerRegistry>,
    webhooks: &WebhookConfig,
    hooks: &HookTasks,
    batch: u32,
) -> Result<(), EngineError> {
    let now = Utc::now();
    let claims = match storage
        .claim_terminal_intents(now, now + chrono::Duration::minutes(5), batch.min(64))
        .await
    {
        Ok(claims) => claims,
        Err(orch8_types::error::StorageError::Unsupported(_)) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for claim in claims {
        let storage = Arc::clone(storage);
        let handlers = Arc::clone(handlers);
        let tenant = claim.tenant_id.clone();
        let webhooks = webhooks.clone();
        hooks.spawn(tenant.as_str(), async move {
            if let Err(error) = execute(&storage, &handlers, &webhooks, &claim).await {
                tracing::warn!(instance_id=%claim.instance_id,policy=claim.policy.as_str(),%error,"terminal policy remains pending for lease recovery");
            }
        });
    }
    Ok(())
}

#[allow(clippy::too_many_lines)] // Policy dispatch shares one lease and acknowledgment boundary.
async fn execute(
    storage: &Arc<dyn StorageBackend>,
    handlers: &HandlerRegistry,
    webhooks: &WebhookConfig,
    claim: &TerminalClaim,
) -> Result<(), EngineError> {
    if !storage.terminal_claim_is_current(claim).await? {
        storage
            .reconcile_terminal_claim(claim, Utc::now() + chrono::Duration::seconds(30))
            .await?;
        return Ok(());
    }
    let mut hydrated = claim.snapshot.clone();
    if matches!(
        claim.policy,
        TerminalPolicy::Cleanup | TerminalPolicy::Compensation
    ) && let Err(error) = orch8_storage::terminal_externalized::hydrate_snapshot(&mut hydrated)
    {
        tracing::warn!(instance_id=%claim.instance_id,%error,"terminal policy lacks usable frozen payload evidence; retained as ambiguous");
        storage.settle_terminal_intent(claim, true, None).await?;
        return Ok(());
    }
    let snapshot = &hydrated;
    let instance = &snapshot.instance;
    if orch8_storage::delegation_publication::is_proxy_record(storage.as_ref(), instance).await? {
        storage.settle_terminal_intent(claim, false, None).await?;
        return Ok(());
    }
    if claim.policy == TerminalPolicy::ParentWake {
        return wake_parent(storage, claim).await;
    }
    if claim.policy == TerminalPolicy::Webhook {
        use sha2::{Digest, Sha256};
        let event = crate::webhooks::WebhookEvent {
            event_type: format!("instance.{}", instance.state),
            instance_id: Some(instance.id),
            timestamp: instance.updated_at.to_rfc3339(),
            data: serde_json::json!({"run_id":instance.context.runtime.run_id,"terminal_generation":claim.transition_version}),
        };
        let mut entries = crate::webhooks::pending_entries(webhooks, &event);
        for (index, entry) in entries.iter_mut().enumerate() {
            let identity = format!(
                "{}:{}:{}:{}:{}",
                claim.tenant_id, claim.instance_id, claim.transition_version, index, entry.url
            );
            let digest = Sha256::digest(identity.as_bytes());
            let mut bytes = [0u8; 16];
            bytes.copy_from_slice(&digest[..16]);
            let id = uuid::Uuid::from_bytes(bytes);
            entry.id = id;
            entry.delivery_id = Some(id);
        }
        storage.enqueue_terminal_webhooks(claim, &entries).await?;
        return Ok(());
    }
    let Some(sequence) = &snapshot.sequence else {
        storage
            .settle_terminal_intent(
                claim,
                false,
                Some(Utc::now() + chrono::Duration::seconds(30)),
            )
            .await?;
        return Ok(());
    };
    let mut steps: Vec<(String, StepDef)> = Vec::new();
    if claim.policy == TerminalPolicy::Compensation
        && matches!(
            instance.state,
            InstanceState::Failed | InstanceState::Cancelled
        )
    {
        let blocks = crate::evaluator::flatten_blocks(&sequence.blocks);
        for saga in snapshot.tree.iter().filter(|n| {
            n.block_type == BlockType::Saga
                && !matches!(n.state, NodeState::Completed | NodeState::Failed)
        }) {
            let Some(BlockDefinition::Saga(def)) = blocks
                .iter()
                .find(|(id, _)| **id == saga.block_id)
                .map(|(_, block)| *block)
            else {
                continue;
            };
            for (index, action) in def.steps.iter().enumerate().rev() {
                let Some(BlockDefinition::Step(compensation)) = action.compensation.as_deref()
                else {
                    continue;
                };
                let Ok(branch) = i16::try_from(index * 2) else {
                    continue;
                };
                let actions = crate::evaluator::children_of(&snapshot.tree, saga.id, Some(branch));
                if actions.is_empty() || actions.iter().any(|n| n.state != NodeState::Completed) {
                    continue;
                }
                if crate::evaluator::children_of(&snapshot.tree, saga.id, Some(branch + 1))
                    .iter()
                    .any(|n| matches!(n.state, NodeState::Completed | NodeState::Failed))
                {
                    continue;
                }
                steps.push((
                    format!("saga:{}:{}", saga.id, index),
                    (**compensation).clone(),
                ));
            }
        }
    } else if claim.policy == TerminalPolicy::Cleanup {
        let blocks = match instance.state {
            InstanceState::Cancelled => sequence.on_cancel.as_ref(),
            InstanceState::Failed => sequence.on_failure.as_ref(),
            _ => None,
        };
        for (index, block) in blocks.into_iter().flatten().enumerate() {
            if let BlockDefinition::Step(step) = block {
                steps.push((format!("cleanup:{index}:{}", step.id), (**step).clone()));
            }
        }
    }
    let mut outputs = serde_json::Map::new();
    for output in &snapshot.outputs {
        if !crate::handlers::param_resolve::is_attempt_bookkeeping(output)
            && !output.block_id.as_str().starts_with("_interceptor:")
            && !output.block_id.as_str().starts_with("_sla:")
        {
            outputs.insert(output.block_id.to_string(), output.output.clone());
        }
    }
    let output_view = serde_json::Value::Object(outputs);
    let mut ambiguous = false;
    for (key, step) in steps {
        let mut frozen_context = instance.context.clone();
        if claim.policy == TerminalPolicy::Compensation {
            if !frozen_context.data.is_object() {
                frozen_context.data = serde_json::json!({});
            }
            frozen_context.data["_error"] =
                serde_json::json!({"source":"saga","reason":instance.state.to_string()});
        }
        // Resolve from frozen context, outputs and KV, never from a later run.
        let params = match crate::template::resolve_with_state(
            &step.params,
            &frozen_context,
            &output_view,
            Some(&snapshot.kv),
        ) {
            Ok(params) => params,
            Err(error) => {
                tracing::warn!(instance_id=%instance.id,%error,"terminal policy template could not resolve");
                ambiguous = true;
                continue;
            }
        };
        match storage.begin_terminal_dispatch(claim, &key).await {
            Ok(TerminalDispatch::Done) => continue,
            Ok(TerminalDispatch::Ambiguous) => {
                ambiguous = true;
                continue;
            }
            Ok(TerminalDispatch::Acquired) => {}
            Err(orch8_types::error::StorageError::Conflict(_)) => {
                ambiguous = true;
                break;
            }
            Err(error) => return Err(error.into()),
        }
        let context = StepContext {
            effect_admission: None,
            claim_token: None,
            instance_id: instance.id,
            tenant_id: instance.tenant_id.clone(),
            block_id: step.id.clone(),
            params,
            context: Arc::new(frozen_context),
            attempt: 0,
            storage: Arc::clone(storage),
            wait_for_input: None,
        };
        // Timeout is shorter than the renewed 45 s active-dispatch fence.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            crate::scheduler::dispatch_cleanup_step(
                storage, handlers, instance, &step, "terminal", context,
            ),
        )
        .await;
        let uncertain = match &result {
            Err(_) => true,
            Ok(Some(Err(orch8_types::error::StepError::Permanent { message, .. }))) => {
                message.contains("timeout") || message.contains("panicked")
            }
            _ => false,
        };
        if uncertain {
            ambiguous = true;
            // Keep the permanent started receipt: lease expiry releases the
            // resume fence; reclamation classifies the dispatch ambiguous.
            continue;
        }
        let output = match result {
            Ok(Some(Ok(output))) => Some(orch8_types::output::BlockOutput {
                id: uuid::Uuid::now_v7(),
                instance_id: instance.id,
                block_id: step.id.clone(),
                output_size: u32::try_from(
                    serde_json::to_vec(&output).map_or(0, |bytes| bytes.len()),
                )
                .unwrap_or(u32::MAX),
                output,
                output_ref: None,
                attempt: 0,
                created_at: Utc::now(),
            }),
            _ => None,
        };
        // Acknowledge and retain the output under the same source-row lock;
        // expiration cannot write an old callback into a replacement run.
        if !storage
            .complete_terminal_dispatch(claim, &key, output.as_ref())
            .await?
        {
            ambiguous = true;
        }
    }
    storage
        .settle_terminal_intent(claim, ambiguous, None)
        .await?;
    Ok(())
}

async fn wake_parent(
    storage: &Arc<dyn StorageBackend>,
    claim: &TerminalClaim,
) -> Result<(), EngineError> {
    let child = &claim.snapshot.instance;
    let Some(parent_id) = child.parent_instance_id else {
        storage.settle_terminal_intent(claim, false, None).await?;
        return Ok(());
    };
    let Some(parent) = storage.get_instance(parent_id).await? else {
        storage.settle_terminal_intent(claim, false, None).await?;
        return Ok(());
    };
    if parent.tenant_id != child.tenant_id
        || parent.context.runtime.run_id != claim.snapshot.parent_run_id
        || parent.state.is_terminal()
    {
        storage.settle_terminal_intent(claim, false, None).await?;
        return Ok(());
    }
    if parent.state == InstanceState::Waiting
        && crate::evaluator::awaited_sub_sequence_child_terminal(storage.as_ref(), &parent).await?
    {
        let command = orch8_types::instance_tx::InstanceTx {
            instance_id: parent_id,
            tenant_id: parent.tenant_id.clone(),
            operation_id: uuid::Uuid::now_v7(),
            expect: orch8_types::instance_tx::TxExpectation::Run {
                state: InstanceState::Waiting,
                run_id: claim.snapshot.parent_run_id.clone(),
            },
            expected_updated_at: Some(parent.updated_at),
            claim_token: None,
            changes: vec![orch8_types::instance_tx::InstanceChange::State {
                state: InstanceState::Scheduled,
                next_fire_at: Some(Utc::now()),
            }],
            events: vec![(
                orch8_types::instance_tx::InstanceEventKind::StateChanged,
                serde_json::json!({"source":"terminal_parent_wake"}),
            )],
        };
        match storage.apply_instance_tx(&command).await {
            Ok(_) => crate::scheduler_wake::notify(storage),
            Err(orch8_types::error::StorageError::Conflict(_)) => {
                storage
                    .settle_terminal_intent(
                        claim,
                        false,
                        Some(Utc::now() + chrono::Duration::seconds(1)),
                    )
                    .await?;
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
        storage.settle_terminal_intent(claim, false, None).await?;
    } else if parent.state == InstanceState::Waiting {
        // A later block/loop activation no longer awaits this terminal child.
        storage.settle_terminal_intent(claim, false, None).await?;
    } else {
        // Running/Scheduled parents may still be about to park. This durable
        // retry closes the park race across process restarts too.
        storage
            .settle_terminal_intent(
                claim,
                false,
                Some(Utc::now() + chrono::Duration::seconds(1)),
            )
            .await?;
    }
    Ok(())
}

/// Same-run wake shared by durable delivery and the legacy park recheck hint.
/// The transaction fences a concurrent resume even if it returns to Waiting.
pub(crate) async fn wake_parent_run(
    storage: &dyn StorageBackend,
    parent: &orch8_types::instance::TaskInstance,
) -> Result<bool, orch8_types::error::StorageError> {
    let command = orch8_types::instance_tx::InstanceTx {
        instance_id: parent.id,
        tenant_id: parent.tenant_id.clone(),
        operation_id: uuid::Uuid::now_v7(),
        expect: orch8_types::instance_tx::TxExpectation::Run {
            state: InstanceState::Waiting,
            run_id: parent.context.runtime.run_id.clone(),
        },
        expected_updated_at: Some(parent.updated_at),
        claim_token: None,
        changes: vec![orch8_types::instance_tx::InstanceChange::State {
            state: InstanceState::Scheduled,
            next_fire_at: Some(Utc::now()),
        }],
        events: vec![(
            orch8_types::instance_tx::InstanceEventKind::StateChanged,
            serde_json::json!({"source":"terminal_parent_wake"}),
        )],
    };
    match storage.apply_instance_tx(&command).await {
        Ok(_) => {
            crate::scheduler_wake::notify_borrowed(storage);
            Ok(true)
        }
        Err(orch8_types::error::StorageError::Conflict(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch8_storage::testing::{
        backends::{BackendKind, TestBackend},
        fixtures::{InstanceBuilder, SequenceBuilder, StepBuilder},
    };
    use orch8_types::{
        execution::ExecutionNode,
        ids::{BlockId, ExecutionNodeId},
        sequence::{SagaDef, SagaStep},
    };
    use std::sync::Mutex;

    #[tokio::test]
    #[allow(clippy::too_many_lines)] // Keeps the cross-backend lifecycle scenario and its assertions together.
    async fn terminal_policy_matrix_runs_frozen_compensation_before_cleanup_once() {
        for backend in TestBackend::all(&BackendKind::ALL).await {
            for target in [
                InstanceState::Failed,
                InstanceState::Cancelled,
                InstanceState::Completed,
            ] {
                let storage = Arc::clone(&backend.storage);
                let compensation = StepBuilder::new("comp", "record")
                    .params(serde_json::json!({"kind":"comp","frozen_output":"{{ outputs.action.value }}"}))
                    .build();
                let cleanup = BlockDefinition::Step(Box::new(
                    StepBuilder::new("cleanup", "record")
                        .params(serde_json::json!({"kind":"cleanup","frozen_output":"{{ outputs.action.value }}"}))
                        .build(),
                ));
                let saga = SagaDef {
                    id: BlockId::new("saga"),
                    steps: vec![SagaStep {
                        id: BlockId::new("action"),
                        action: Box::new(BlockDefinition::Step(Box::new(
                            StepBuilder::new("action", "noop").build(),
                        ))),
                        compensation: Some(Box::new(BlockDefinition::Step(Box::new(compensation)))),
                    }],
                };
                let mut sequence = SequenceBuilder::new("terminal-engine")
                    .block(BlockDefinition::Saga(Box::new(saga)))
                    .build();
                sequence.on_cancel = Some(vec![cleanup.clone()]);
                sequence.on_failure = Some(vec![cleanup]);
                storage.create_sequence(&sequence).await.unwrap();
                let mut instance = InstanceBuilder::for_sequence(&sequence)
                    .state(InstanceState::Waiting)
                    .build();
                instance.context.runtime.run_id = Some(uuid::Uuid::now_v7().to_string());
                let context_ref = format!("{}:frozen-context", instance.id);
                let output_ref = format!("{}:frozen-output", instance.id);
                instance.context.data = serde_json::json!({"frozen":orch8_storage::externalizing::marker(&context_ref)});
                storage.create_instance(&instance).await.unwrap();
                async {
                    storage
                        .resources()?
                        .save_externalized_state(
                            instance.id,
                            &context_ref,
                            &serde_json::json!("original"),
                        )
                        .await
                }
                .await
                .unwrap();
                async {
                    storage
                        .resources()?
                        .save_externalized_state(
                            instance.id,
                            &output_ref,
                            &serde_json::json!({"value":"original-output"}),
                        )
                        .await
                }
                .await
                .unwrap();
                storage
                    .save_block_output(&orch8_types::output::BlockOutput {
                        id: uuid::Uuid::now_v7(),
                        instance_id: instance.id,
                        block_id: BlockId::new("action"),
                        output: serde_json::Value::Null,
                        output_ref: Some(output_ref.clone()),
                        output_size: 0,
                        attempt: 0,
                        created_at: Utc::now(),
                    })
                    .await
                    .unwrap();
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
                            "comp",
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
                        target,
                        None,
                    )
                    .await
                    .unwrap();
                // The callback must use committed evidence after the live
                // references are rewritten/deleted, for compensation and cleanup.
                async {
                    storage
                        .resources()?
                        .save_externalized_state(
                            instance.id,
                            &context_ref,
                            &serde_json::json!("replacement"),
                        )
                        .await
                }
                .await
                .unwrap();
                async {
                    storage
                        .resources()?
                        .delete_externalized_state(&output_ref)
                        .await
                }
                .await
                .unwrap();
                let seen = Arc::new(Mutex::new(Vec::new()));
                let mut handlers = HandlerRegistry::new();
                let capture = Arc::clone(&seen);
                handlers.register("record", move |context| {
                    let capture = Arc::clone(&capture);
                    async move {
                        assert_eq!(context.context.data["frozen"], "original");
                        assert_eq!(context.params["frozen_output"], "original-output");
                        capture
                            .lock()
                            .unwrap()
                            .push(context.params["kind"].as_str().unwrap().to_string());
                        Ok(serde_json::json!({"done":true}))
                    }
                });
                for _ in 0..3 {
                    let now = Utc::now();
                    let claims = storage
                        .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
                        .await
                        .unwrap();
                    for claim in claims {
                        execute(&storage, &handlers, &WebhookConfig::default(), &claim)
                            .await
                            .unwrap();
                    }
                }
                let expected = if target == InstanceState::Completed {
                    vec![]
                } else {
                    vec!["comp".to_string(), "cleanup".to_string()]
                };
                assert_eq!(
                    *seen.lock().unwrap(),
                    expected,
                    "{} {target}",
                    backend.name()
                );
                let now = Utc::now();
                assert!(
                    storage
                        .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
                        .await
                        .unwrap()
                        .is_empty()
                );
            }
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)] // Keeps the cross-backend lifecycle scenario and its assertions together.
    async fn terminal_parent_wake_is_backend_and_run_fenced() {
        for backend in TestBackend::all(&BackendKind::ALL).await {
            for replaced in [false, true] {
                let storage = Arc::clone(&backend.storage);
                let block: BlockDefinition = serde_json::from_value(
                    serde_json::json!({"type":"sub_sequence","id":"sub","sequence_name":"child"}),
                )
                .unwrap();
                let parent_sequence = SequenceBuilder::new("terminal-parent").block(block).build();
                let child_sequence = SequenceBuilder::new("terminal-parent").build();
                storage.create_sequence(&parent_sequence).await.unwrap();
                storage.create_sequence(&child_sequence).await.unwrap();
                let mut parent = InstanceBuilder::for_sequence(&parent_sequence)
                    .state(InstanceState::Waiting)
                    .build();
                parent.context.runtime.run_id = Some("parent-original".into());
                storage.create_instance(&parent).await.unwrap();
                let node_id = ExecutionNodeId::new();
                storage
                    .create_execution_node(&ExecutionNode {
                        id: node_id,
                        instance_id: parent.id,
                        block_id: BlockId::new("sub"),
                        parent_id: None,
                        block_type: BlockType::SubSequence,
                        branch_index: None,
                        state: NodeState::Waiting,
                        started_at: Some(Utc::now()),
                        completed_at: None,
                    })
                    .await
                    .unwrap();
                let mut child = InstanceBuilder::for_sequence(&child_sequence)
                    .parent(parent.id)
                    .state(InstanceState::Waiting)
                    .build();
                child.context.runtime.run_id = Some("child-run".into());
                child.metadata = serde_json::json!({"_parent_block_id":"sub","_parent_activation":node_id.to_string()});
                storage.create_instance(&child).await.unwrap();
                storage
                    .conditional_update_instance_state(
                        child.id,
                        InstanceState::Waiting,
                        InstanceState::Completed,
                        None,
                    )
                    .await
                    .unwrap();
                let now = Utc::now();
                let claim = storage
                    .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|claim| {
                        claim.instance_id == child.id && claim.policy == TerminalPolicy::ParentWake
                    })
                    .unwrap();
                let unrelated: Arc<dyn StorageBackend> = Arc::new(
                    orch8_storage::sqlite::SqliteStorage::in_memory()
                        .await
                        .unwrap(),
                );
                unrelated.create_sequence(&parent_sequence).await.unwrap();
                unrelated.create_instance(&parent).await.unwrap();
                execute(
                    &unrelated,
                    &HandlerRegistry::new(),
                    &WebhookConfig::default(),
                    &claim,
                )
                .await
                .unwrap();
                assert_eq!(
                    unrelated
                        .get_instance(parent.id)
                        .await
                        .unwrap()
                        .unwrap()
                        .state,
                    InstanceState::Waiting,
                    "foreign backend cannot consume another backend's wake"
                );
                if replaced {
                    let mut context = parent.context.clone();
                    context.runtime.run_id = Some("replacement".into());
                    storage
                        .update_instance_context(parent.id, &context)
                        .await
                        .unwrap();
                }
                execute(
                    &storage,
                    &HandlerRegistry::new(),
                    &WebhookConfig::default(),
                    &claim,
                )
                .await
                .unwrap();
                assert_eq!(
                    storage
                        .get_instance(parent.id)
                        .await
                        .unwrap()
                        .unwrap()
                        .state,
                    if replaced {
                        InstanceState::Waiting
                    } else {
                        InstanceState::Scheduled
                    },
                    "{}: old terminal intent cannot wake replacement run",
                    backend.name()
                );
            }
        }
    }
    async fn unfinished_generation(
        backend: &TestBackend,
        instance: orch8_types::ids::InstanceId,
        generation: i64,
    ) -> i64 {
        use orch8_storage::testing::backends::RawPool;
        match &backend.raw {
            RawPool::Sqlite(pool) => sqlx::query_scalar("SELECT count(*) FROM terminal_intents WHERE instance_id=?1 AND transition_version=?2 AND status NOT IN ('done','ambiguous')")
                .bind(instance.to_string()).bind(generation).fetch_one(pool).await.unwrap(),
            RawPool::Postgres(pool) => sqlx::query_scalar("SELECT count(*) FROM terminal_intents WHERE instance_id=$1 AND transition_version=$2 AND status NOT IN ('done','ambiguous')")
                .bind(instance.into_uuid()).bind(generation).fetch_one(pool).await.unwrap(),
        }
    }

    #[tokio::test]
    async fn obsolete_terminal_generations_stop_retrying_but_retain_ambiguous_evidence() {
        for backend in TestBackend::all(&BackendKind::ALL).await {
            let storage = Arc::clone(&backend.storage);
            let sequence = SequenceBuilder::new("obsolete-terminal-reconcile").build();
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
            let old = storage
                .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
                .await
                .unwrap();
            let generation = old[0].transition_version;
            storage
                .conditional_update_instance_state(
                    instance.id,
                    InstanceState::Cancelled,
                    InstanceState::Scheduled,
                    None,
                )
                .await
                .unwrap();
            storage
                .conditional_update_instance_state(
                    instance.id,
                    InstanceState::Scheduled,
                    InstanceState::Cancelled,
                    None,
                )
                .await
                .unwrap();
            for claim in old {
                execute(
                    &storage,
                    &HandlerRegistry::new(),
                    &WebhookConfig::default(),
                    &claim,
                )
                .await
                .unwrap();
            }
            // Reconciliation of obsolete compensation releases old cleanup;
            // all current policies and the obsolete cleanup then drain normally.
            for _ in 0..3 {
                let claims = storage
                    .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
                    .await
                    .unwrap();
                for claim in claims {
                    execute(
                        &storage,
                        &HandlerRegistry::new(),
                        &WebhookConfig::default(),
                        &claim,
                    )
                    .await
                    .unwrap();
                }
            }
            assert_eq!(
                unfinished_generation(&backend, instance.id, generation).await,
                0,
                "{}",
                backend.name()
            );
            let later = now + chrono::Duration::minutes(6);
            assert!(
                storage
                    .claim_terminal_intents(later, later + chrono::Duration::minutes(5), 64)
                    .await
                    .unwrap()
                    .is_empty()
            );
            // Obsolete claims are ambiguous. No retries remain, but GC must
            // preserve their evidence for operator review.
            assert!(
                !storage
                    .resources()
                    .unwrap()
                    .list_artifact_gc_candidates(later, 100)
                    .await
                    .unwrap()
                    .contains(&instance.id)
            );
        }
    }

    #[tokio::test]
    async fn nonlocal_terminal_intents_drain_without_callbacks() {
        use orch8_types::continuity::{
            ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId,
        };
        for backend in TestBackend::all(&BackendKind::ALL).await {
            let storage = Arc::clone(&backend.storage);
            let mut sequence = SequenceBuilder::new("nonlocal-terminal-reconcile").build();
            sequence.on_cancel = Some(vec![BlockDefinition::Step(Box::new(
                StepBuilder::new("cleanup", "must-not-run").build(),
            ))]);
            storage.create_sequence(&sequence).await.unwrap();
            let instance = InstanceBuilder::for_sequence(&sequence)
                .state(InstanceState::Waiting)
                .build();
            let replacement = InstanceBuilder::for_sequence(&sequence).build();
            storage.create_instance(&instance).await.unwrap();
            storage.create_instance(&replacement).await.unwrap();
            let owner = ContinuityExecution {
                continuity_id: ContinuityId::new(),
                tenant_id: instance.tenant_id.clone(),
                current_instance_id: instance.id,
                owner_runtime_id: RuntimeId::new(),
                epoch: ExecutionEpoch::initial(),
                state: OwnershipState::Owned,
                updated_at: Utc::now(),
            };
            storage
                .continuity()
                .unwrap()
                .create_continuity_execution(&owner)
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
            let now = Utc::now();
            let until = now + chrono::Duration::minutes(5);
            let claims = storage
                .claim_terminal_intents(now, until, 64)
                .await
                .unwrap();
            let generation = claims[0].transition_version;
            let next = ContinuityExecution {
                current_instance_id: replacement.id,
                epoch: owner.epoch.checked_next().unwrap(),
                ..owner.clone()
            };
            assert!(
                storage
                    .continuity()
                    .unwrap()
                    .cas_continuity_owner(
                        &owner.tenant_id,
                        owner.continuity_id,
                        owner.epoch,
                        owner.owner_runtime_id,
                        &next
                    )
                    .await
                    .unwrap()
            );
            let mut handlers = HandlerRegistry::new();
            handlers.register("must-not-run", |_| async {
                panic!("obsolete physical owner invoked a callback")
            });
            for claim in claims {
                execute(&storage, &handlers, &WebhookConfig::default(), &claim)
                    .await
                    .unwrap();
            }
            for claim in storage
                .claim_terminal_intents(now, until, 64)
                .await
                .unwrap()
            {
                execute(&storage, &handlers, &WebhookConfig::default(), &claim)
                    .await
                    .unwrap();
            }
            assert_eq!(
                unfinished_generation(&backend, instance.id, generation).await,
                0
            );
            let later = now + chrono::Duration::minutes(6);
            assert!(
                storage
                    .claim_terminal_intents(later, later + chrono::Duration::minutes(5), 64)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    async fn restore_terminal_owner(
        storage: &Arc<dyn StorageBackend>,
        owner: &orch8_types::continuity::ContinuityExecution,
    ) {
        use orch8_types::continuity::{ContinuityExecution, OwnershipState};
        let restored = ContinuityExecution {
            state: OwnershipState::Owned,
            ..owner.clone()
        };
        assert!(
            storage
                .continuity()
                .unwrap()
                .cas_continuity_owner(
                    &owner.tenant_id,
                    owner.continuity_id,
                    owner.epoch,
                    owner.owner_runtime_id,
                    &restored,
                )
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn temporary_terminal_owner_loss_retries_without_losing_callbacks() {
        use orch8_types::continuity::{
            ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId,
        };
        for backend in TestBackend::all(&BackendKind::ALL).await {
            let storage = Arc::clone(&backend.storage);
            let mut sequence = SequenceBuilder::new("temporary-terminal-reconcile").build();
            sequence.on_cancel = Some(vec![BlockDefinition::Step(Box::new(
                StepBuilder::new("cleanup", "record").build(),
            ))]);
            storage.create_sequence(&sequence).await.unwrap();
            let instance = InstanceBuilder::for_sequence(&sequence)
                .state(InstanceState::Waiting)
                .build();
            storage.create_instance(&instance).await.unwrap();
            let owner = ContinuityExecution {
                continuity_id: ContinuityId::new(),
                tenant_id: instance.tenant_id.clone(),
                current_instance_id: instance.id,
                owner_runtime_id: RuntimeId::new(),
                epoch: ExecutionEpoch::initial(),
                state: OwnershipState::Transferring,
                updated_at: Utc::now(),
            };
            storage
                .continuity()
                .unwrap()
                .create_continuity_execution(&owner)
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
            let now = Utc::now();
            let claims = storage
                .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
                .await
                .unwrap();
            let generation = claims[0].transition_version;
            let calls = Arc::new(Mutex::new(0));
            let capture = calls.clone();
            let mut handlers = HandlerRegistry::new();
            handlers.register("record", move |_| {
                let capture = capture.clone();
                async move {
                    *capture.lock().unwrap() += 1;
                    Ok(serde_json::json!({}))
                }
            });
            for claim in claims {
                execute(&storage, &handlers, &WebhookConfig::default(), &claim)
                    .await
                    .unwrap();
            }
            assert_eq!(*calls.lock().unwrap(), 0);
            assert_eq!(
                unfinished_generation(&backend, instance.id, generation).await,
                4
            );
            assert!(
                storage
                    .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
                    .await
                    .unwrap()
                    .is_empty(),
                "temporary loss receives a bounded retry instead of hot reclamation"
            );
            restore_terminal_owner(&storage, &owner).await;
            let retry = Utc::now() + chrono::Duration::seconds(31);
            for _ in 0..3 {
                for claim in storage
                    .claim_terminal_intents(retry, retry + chrono::Duration::minutes(5), 64)
                    .await
                    .unwrap()
                {
                    execute(&storage, &handlers, &WebhookConfig::default(), &claim)
                        .await
                        .unwrap();
                }
            }
            assert_eq!(*calls.lock().unwrap(), 1);
            assert_eq!(
                unfinished_generation(&backend, instance.id, generation).await,
                0
            );
        }
    }
}
