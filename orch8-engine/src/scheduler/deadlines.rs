//! Persisted timer discovery. Wake execution still revalidates the current
//! activation before applying SLA/gate semantics; the projection is an index.
use super::{
    BlockId, BlockOutput, DeadlineOutputs, Duration, EngineError, HashMap, InstanceId,
    InstanceState, SequenceDefinition, StorageBackend, SweepContext, Utc, WaitingSweepCursor,
    check_waiting_instance, prefetch_deadline_outputs, warn,
};
use orch8_types::deadline::{DeadlineKind, DeadlineRegistration};
use orch8_types::execution::{ExecutionNode, NodeState};
use orch8_types::instance::TaskInstance;
use orch8_types::sequence::BlockDefinition;

fn due(start: chrono::DateTime<Utc>, duration: Duration, strict: bool) -> chrono::DateTime<Utc> {
    let delta = chrono::Duration::from_std(duration).unwrap_or(chrono::TimeDelta::MAX);
    let due = start
        .checked_add_signed(delta)
        .unwrap_or(chrono::DateTime::<Utc>::MAX_UTC);
    // Human gates use strict `>`; an exact-equality projection would busy-loop
    // at the boundary until storage/clock precision advanced.
    if strict {
        due.checked_add_signed(chrono::Duration::microseconds(1))
            .unwrap_or(due)
    } else {
        due
    }
}

pub(crate) async fn registrations_for(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    sequence: &SequenceDefinition,
) -> Result<Vec<DeadlineRegistration>, EngineError> {
    // Timer-free sequences (including no-timeout joins) need no projection
    // reads. Their post-park recovery must not depend on unrelated timer I/O.
    if !crate::evaluator::flatten_blocks(&sequence.blocks)
        .iter()
        .any(|(_, block)| {
            matches!(block, BlockDefinition::Step(step) if step.deadline.is_some()
            || step.wait_for_input.as_ref().is_some_and(|human| human.timeout.is_some()))
        })
    {
        return Ok(Vec::new());
    }
    let tree = storage.get_execution_tree(instance.id).await?;
    let completed = storage.get_completed_block_ids(instance.id).await?;
    let keys: Vec<_> = sequence
        .blocks
        .iter()
        .filter_map(|block| {
            if let BlockDefinition::Step(step) = block {
                step.deadline.map(|_| (instance.id, &step.id))
            } else {
                None
            }
        })
        .collect();
    let outputs = storage.get_block_outputs_batch(&keys).await?;
    Ok(project(instance, sequence, &tree, &completed, &outputs))
}

pub(super) fn project(
    instance: &TaskInstance,
    sequence: &SequenceDefinition,
    tree: &[ExecutionNode],
    completed: &[BlockId],
    outputs: &HashMap<(InstanceId, BlockId), BlockOutput>,
) -> Vec<DeadlineRegistration> {
    let mut registrations = Vec::new();
    let run_id = instance.context.runtime.run_id.clone();
    for block in &sequence.blocks {
        let BlockDefinition::Step(step) = block else {
            continue;
        };
        if completed.contains(&step.id) {
            continue;
        }
        if let Some((started, duration)) = outputs
            .get(&(instance.id, step.id.clone()))
            .map(|o| o.created_at)
            .or(instance.context.runtime.started_at)
            .zip(step.deadline)
        {
            registrations.push(DeadlineRegistration {
                activation_id: format!("root:{}:{}", step.id, started.timestamp_micros()),
                run_id: run_id.clone(),
                block_id: step.id.clone(),
                node_id: None,
                kind: DeadlineKind::Sla,
                due_at: due(started, duration, false),
            });
        }
        if instance
            .context
            .runtime
            .current_step
            .as_ref()
            .is_some_and(|current| current != &step.id)
        {
            continue;
        }
        if let Some((started, duration)) = instance
            .context
            .runtime
            .current_step_started_at
            .or(instance.context.runtime.started_at)
            .zip(step.wait_for_input.as_ref().and_then(|h| h.timeout))
        {
            registrations.push(DeadlineRegistration {
                activation_id: format!("root:{}:{}", step.id, started.timestamp_micros()),
                run_id: run_id.clone(),
                block_id: step.id.clone(),
                node_id: None,
                kind: DeadlineKind::HumanInput,
                due_at: due(started, duration, true),
            });
        }
    }
    let blocks = crate::evaluator::flatten_blocks(&sequence.blocks);
    for node in tree {
        if !matches!(node.state, NodeState::Running | NodeState::Waiting) {
            continue;
        }
        let Some(started) = node.started_at else {
            continue;
        };
        let Ok(index) = blocks.binary_search_by_key(&&node.block_id, |(id, _)| *id) else {
            continue;
        };
        let BlockDefinition::Step(step) = blocks[index].1 else {
            continue;
        };
        for (kind, duration) in [
            (DeadlineKind::Sla, step.deadline),
            (
                DeadlineKind::HumanInput,
                if node.state == NodeState::Waiting {
                    step.wait_for_input.as_ref().and_then(|h| h.timeout)
                } else {
                    None
                },
            ),
        ] {
            if let Some(duration) = duration {
                registrations.push(DeadlineRegistration {
                    activation_id: format!("node:{}:{}", node.id, started.timestamp_micros()),
                    run_id: run_id.clone(),
                    block_id: step.id.clone(),
                    node_id: Some(node.id),
                    kind,
                    due_at: due(started, duration, kind == DeadlineKind::HumanInput),
                });
            }
        }
    }
    registrations
}

pub(super) async fn reconcile(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    sequence: &SequenceDefinition,
) -> Result<(), EngineError> {
    let registrations = registrations_for(storage, instance, sequence).await?;
    match storage
        .replace_waiting_deadlines(
            instance.id,
            &instance.tenant_id,
            instance.updated_at,
            &registrations,
        )
        .await
    {
        Ok(_) | Err(orch8_types::error::StorageError::Unsupported(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn process(
    ctx: &SweepContext<'_>,
    cursor: &mut WaitingSweepCursor,
    max_pages: u32,
) -> Result<(), EngineError> {
    use orch8_types::filter::InstanceFilter;
    if max_pages == 0 || ctx.batch_size == 0 {
        return Ok(());
    }
    // Indexed deadlines are the primary work source. Cursor advancement keeps
    // one corrupt/failing timer from starving later due timers in this tick.
    let mut after = None;
    for _ in 0..max_pages {
        let due = match ctx
            .storage
            .list_due_waiting_deadlines(ctx.clock.now(), after.as_ref(), ctx.batch_size)
            .await
        {
            Ok(due) => due,
            Err(orch8_types::error::StorageError::Unsupported(_)) => break,
            Err(error) => return Err(error.into()),
        };
        if due.is_empty() {
            break;
        }
        let full = due.len() >= ctx.batch_size.min(1024) as usize;
        after = due.last().map(|item| item.cursor.clone());
        let waiting: Vec<_> = due.into_iter().map(|item| item.instance).collect();
        process_page(ctx, cursor, &waiting).await?;
        if !full {
            break;
        }
    }
    // Old writers cannot maintain the new projection. One keyset page per tick
    // backfills/reconciles them without OFFSET or scanning all waiters. Keep this
    // safety path (also recovering no-timeout sub-sequence joins) until writers
    // are fenced/drained by a persisted activation policy.
    let filter = InstanceFilter {
        states: Some(vec![InstanceState::Waiting]),
        ..Default::default()
    };
    let waiting = ctx
        .storage
        .list_instances_keyset(&filter, cursor.before, ctx.batch_size)
        .await?;
    cursor.before = if waiting.len() < ctx.batch_size.min(1000) as usize {
        None
    } else {
        waiting.last().map(|instance| instance.id)
    };
    process_page(ctx, cursor, &waiting).await
}

async fn process_page(
    ctx: &SweepContext<'_>,
    cursor: &mut WaitingSweepCursor,
    waiting: &[TaskInstance],
) -> Result<(), EngineError> {
    let storage = ctx.storage;
    let sequence_cache = ctx.sequence_cache;
    // Build a map from instance -> sequence so we can collect all deadline
    // block IDs before issuing a single batch query.
    let mut instance_sequences = Vec::with_capacity(waiting.len());
    for instance in waiting {
        let Ok(seq) = sequence_cache
            .get_by_id_owned(storage, instance.sequence_id)
            .await
        else {
            continue;
        };
        instance_sequences.push((instance, seq));
    }

    // Collect all (instance_id, block_id) pairs that have a deadline.
    let mut deadline_keys = Vec::new();
    for (instance, seq) in &instance_sequences {
        for block in &seq.blocks {
            if let orch8_types::sequence::BlockDefinition::Step(step_def) = block
                && step_def.deadline.is_some()
            {
                deadline_keys.push((instance.id, &step_def.id));
            }
        }
    }
    let deadline_outputs = prefetch_deadline_outputs(storage, &deadline_keys).await?;
    let deadline_outputs_ref = DeadlineOutputs::new(&deadline_outputs);
    // Steps that already completed can no longer breach their deadline
    // (mirrors `check_fast_path_deadlines`): without this, an instance
    // Waiting on step 3 was failed for step 1's long-finished deadline.
    let mut completed = if deadline_keys.is_empty() {
        HashMap::new()
    } else {
        let mut ids: Vec<InstanceId> = deadline_keys.iter().map(|(id, _)| *id).collect();
        ids.dedup();
        storage.get_completed_block_ids_batch(&ids).await?
    };

    for (instance, seq) in instance_sequences {
        let completed_ids = completed.remove(&instance.id).unwrap_or_default();
        let features = cursor.features(&seq);
        // Per-instance failures (a lost CAS, a transient write error) must
        // not abort the sweep for every other Waiting instance.
        if let Err(e) = check_waiting_instance(
            ctx,
            instance,
            &seq,
            &deadline_outputs_ref,
            &completed_ids,
            features,
        )
        .await
        {
            warn!(
                instance_id = %instance.id,
                error = %e,
                "waiting-deadline sweep: instance check failed; continuing sweep"
            );
        }
        // Re-read the snapshot: deadline handling may have changed its state.
        // Compare-and-replace refuses a concurrent worker/context mutation.
        if let Some(current) = storage.get_instance(instance.id).await?
            && current.state == InstanceState::Waiting
            && let Err(error) = reconcile(storage.as_ref(), &current, &seq).await
        {
            warn!(instance_id = %instance.id, %error, "deadline projection reconciliation failed; retaining safety sweep");
        }
    }

    Ok(())
}
