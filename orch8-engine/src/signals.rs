use chrono::Utc;
use std::collections::HashSet;
use std::sync::Arc;
use tracing::{debug, info, instrument, warn};

use orch8_storage::StorageBackend;
use orch8_types::execution::{BlockType, ExecutionNode, NodeState};
use orch8_types::ids::{BlockId, ExecutionNodeId, InstanceId};
use orch8_types::instance::InstanceState;
use orch8_types::sequence::{BlockDefinition, SequenceDefinition};
use orch8_types::signal::{Signal, SignalAction};

use crate::error::EngineError;

/// Process pending signals for an instance before executing blocks.
/// Returns `true` if execution should be aborted (e.g., pause or cancel).
/// This borrowed variant wakes parents immediately; use the owned variant for
/// backend-lifetime-bound deferred retries.
#[instrument(skip(storage), fields(%instance_id, ?current_state))]
pub async fn process_signals(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    current_state: InstanceState,
) -> Result<bool, EngineError> {
    let signals = storage.get_pending_signals(instance_id).await?;
    process_signals_inner(storage, instance_id, current_state, signals, None, None).await
}

/// Process pre-fetched signals (from batch query).
/// Returns `true` if execution should be aborted (e.g., pause or cancel).
/// This borrowed variant wakes parents immediately; use the owned variant for
/// backend-lifetime-bound deferred retries.
pub async fn process_signals_prefetched(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    current_state: InstanceState,
    signals: Vec<Signal>,
    sequence_def: Option<&SequenceDefinition>,
) -> Result<bool, EngineError> {
    process_signals_inner(
        storage,
        instance_id,
        current_state,
        signals,
        sequence_def,
        None,
    )
    .await
}

/// Process signals with backend-owned deferred wake retries. Prefer this variant
/// when retaining an `Arc`, as the scheduler and evaluator do.
pub async fn process_signals_owned(
    storage: &Arc<dyn StorageBackend>,
    instance_id: InstanceId,
    current_state: InstanceState,
) -> Result<bool, EngineError> {
    let signals = storage.get_pending_signals(instance_id).await?;
    process_signals_inner(
        storage.as_ref(),
        instance_id,
        current_state,
        signals,
        None,
        Some(storage),
    )
    .await
}

/// Prefetched counterpart retaining the backend identity for wake retries.
pub async fn process_signals_prefetched_owned(
    storage: &Arc<dyn StorageBackend>,
    instance_id: InstanceId,
    current_state: InstanceState,
    signals: Vec<Signal>,
    sequence_def: Option<&SequenceDefinition>,
) -> Result<bool, EngineError> {
    process_signals_inner(
        storage.as_ref(),
        instance_id,
        current_state,
        signals,
        sequence_def,
        Some(storage),
    )
    .await
}

#[allow(clippy::too_many_lines)]
async fn process_signals_inner(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    current_state: InstanceState,
    signals: Vec<Signal>,
    sequence_def: Option<&SequenceDefinition>,
    wake_owner: Option<&Arc<dyn StorageBackend>>,
) -> Result<bool, EngineError> {
    if signals.is_empty() {
        return Ok(false);
    }

    // Some signal paths run outside normal sequence evaluation (for example,
    // the paused/waiting sweep and interruptible built-in handlers). Resolve
    // the definition here when the caller could not supply it so lifecycle
    // interceptors are not silently skipped on those paths.
    let relay =
        orch8_storage::delegation_publication::is_proxy_instance(storage, instance_id).await?;
    let sequence_def = if relay { None } else { sequence_def };
    let loaded_sequence = if !relay && sequence_def.is_none() {
        match storage.get_instance(instance_id).await? {
            Some(instance) => storage.get_sequence(instance.sequence_id).await?,
            None => None,
        }
    } else {
        None
    };
    let sequence_def = sequence_def.or(loaded_sequence.as_ref());

    for signal in &signals {
        // Re-read current state before every signal so control signals
        // (pause/resume/cancel) act on storage reality, not the stale
        // snapshot from when the batch was assembled. Non-aborting signals
        // (update_context, custom) see fresh state too, which is harmless.
        let current_state = storage
            .get_instance(instance_id)
            .await?
            .map_or(current_state, |i| i.state);

        info!(
            instance_id = %instance_id,
            signal_type = %signal.signal_type,
            "processing signal"
        );

        // Interceptor: on_signal
        if let Some(seq) = sequence_def
            && let Some(ref interceptors) = seq.interceptors
        {
            let signal_info = serde_json::json!({
                "signal_type": signal.signal_type.to_string(),
                "payload": signal.payload,
            });
            crate::interceptors::emit_on_signal(storage, interceptors, instance_id, &signal_info)
                .await;
        }

        // Lift `(signal_type, payload)` into a typed variant once. Decode
        // failures are non-fatal (malformed payloads must not poison the
        // whole signal queue), so they mark the signal delivered and move on.
        let action = match signal.action() {
            Ok(a) => a,
            Err(e) => {
                warn!(
                    instance_id = %instance_id,
                    signal_type = %signal.signal_type,
                    error = %e,
                    "malformed signal payload — discarding"
                );
                storage.mark_signal_delivered(signal.id).await?;
                continue;
            }
        };

        match action {
            SignalAction::Pause => {
                if current_state.can_transition_to(InstanceState::Paused) {
                    crate::lifecycle::transition_instance_delivering_signals(
                        storage,
                        instance_id,
                        None,
                        current_state,
                        InstanceState::Paused,
                        None,
                        &[signal.id],
                    )
                    .await?;
                    return Ok(true);
                }
                warn!(
                    instance_id = %instance_id,
                    current_state = %current_state,
                    "cannot pause instance in current state — marking signal delivered"
                );
                storage.mark_signal_delivered(signal.id).await?;
            }
            SignalAction::Resume => {
                if current_state == InstanceState::Paused {
                    if relay
                        && orch8_storage::delegation_publication::proxy_has_native_history(
                            storage,
                            instance_id,
                        )
                        .await?
                    {
                        warn!(%instance_id, "delegation relay requires native-history reconciliation before resume");
                        storage.mark_signal_delivered(signal.id).await?;
                        return Ok(true);
                    }
                    crate::lifecycle::transition_instance_delivering_signals(
                        storage,
                        instance_id,
                        None,
                        InstanceState::Paused,
                        if relay {
                            InstanceState::Waiting
                        } else {
                            InstanceState::Scheduled
                        },
                        (!relay).then(Utc::now),
                        &[signal.id],
                    )
                    .await?;
                    return Ok(true);
                }
                // If not paused, just mark delivered — already running.
            }
            SignalAction::Cancel => {
                if !current_state.can_transition_to(InstanceState::Cancelled) {
                    warn!(
                        instance_id = %instance_id,
                        current_state = %current_state,
                        "cannot cancel instance in current state"
                    );
                    storage.mark_signal_delivered(signal.id).await?;
                    continue;
                }

                // Scoped cancellation: if we have the sequence definition, cancel only
                // cancellable nodes and let non-cancellable ones finish.
                if let Some(seq) = sequence_def {
                    let has_non_cancellable =
                        cancel_scoped(storage, instance_id, signal.id, seq).await?;
                    if has_non_cancellable {
                        debug!(
                            instance_id = %instance_id,
                            "cancel signal: non-cancellable nodes still running, deferring full cancel"
                        );
                        // Don't abort — let the evaluator continue running
                        // non-cancellable nodes. The evaluator will check for
                        // all-terminal and complete the cancellation.
                        continue;
                    }
                }

                // No non-cancellable nodes (or no sequence def) — cancel immediately.
                crate::lifecycle::transition_instance_delivering_signals(
                    storage,
                    instance_id,
                    None,
                    current_state,
                    InstanceState::Cancelled,
                    None,
                    &[signal.id],
                )
                .await?;
                // The consumer may be an in-flight handler. Cancellation
                // invalidates its claim, so evaluation can return ClaimLost
                // before scheduler terminal handling. Notify the parent here.
                if let Some(instance) = storage.get_instance(instance_id).await? {
                    if let Some(owner) = wake_owner {
                        crate::scheduler::wake_parent_if_child(owner, &instance).await;
                    } else {
                        crate::scheduler::wake_parent_if_child_borrowed(storage, &instance).await;
                    }
                }
                // Pending/claimed worker tasks of the now-cancelled instance
                // would otherwise stay claimable and keep running external
                // side effects for a workflow that no longer exists.
                purge_live_worker_tasks(storage, instance_id).await;
                return Ok(true);
            }
            SignalAction::UpdateContext(ctx) => {
                // M-6: merge `ctx.data`'s keys into the instance's existing
                // context.data rather than overwriting the whole
                // `ExecutionContext` wholesale. The old blind-overwrite path
                // replaced `runtime` (step counters, current_step, dry_run)
                // and `audit` too, since `Signal::action()` requires a
                // caller-supplied payload to decode as a *complete*
                // `ExecutionContext` — a caller intending only to patch a
                // workflow variable would typically build that payload as
                // `ExecutionContext { data: ..., ..Default::default() }`,
                // silently resetting engine-owned bookkeeping (e.g. letting
                // `max_steps_per_instance` reset and enabling runaway loops).
                // `merge_context_data` is per-key atomic (serialized against
                // concurrent merges), so this is also safe under concurrent
                // update_context signals.
                match ctx.data.as_object() {
                    Some(fields) => {
                        for (key, value) in fields {
                            storage.merge_context_data(instance_id, key, value).await?;
                        }
                        info!(
                            instance_id = %instance_id,
                            keys = fields.len(),
                            "context data merged via signal"
                        );
                    }
                    None => {
                        warn!(
                            instance_id = %instance_id,
                            "update_context signal's data is not a JSON object — no fields to merge, skipping"
                        );
                    }
                }
            }
            SignalAction::Custom { name, .. } => {
                if relay {
                    // Native human-input evaluators and custom workflow hooks
                    // belong to the destination, never to this relay record.
                    storage.mark_signal_delivered(signal.id).await?;
                    continue;
                }
                // Human-input signals are consumed by scheduler::check_human_input
                // when the evaluator reaches the wait_for_input step. Leave them
                // pending so check_human_input (which calls get_pending_signals)
                // can see them.
                //
                // If the instance is in Waiting state (tree-based execution),
                // transition it back to Scheduled so the scheduler tick picks
                // it up and runs check_human_input.
                if name.starts_with("human_input:") {
                    debug!(
                        instance_id = %instance_id,
                        signal_name = %name,
                        "custom signal reserved for wait_for_input — deferring delivery"
                    );
                    if current_state == InstanceState::Waiting {
                        // Tree-based execution: set the matching step node back
                        // to Running so the evaluator can re-dispatch it and
                        // check_human_input will find the signal.
                        let block_id = name.strip_prefix("human_input:").unwrap_or(&name);
                        let tree = storage.get_execution_tree(instance_id).await?;
                        for node in &tree {
                            if node.block_id.as_str() == block_id
                                && node.state == orch8_types::execution::NodeState::Waiting
                            {
                                storage
                                    .update_node_state(
                                        node.id,
                                        orch8_types::execution::NodeState::Running,
                                    )
                                    .await?;
                                break;
                            }
                        }

                        crate::lifecycle::transition_instance(
                            storage,
                            instance_id,
                            None,
                            InstanceState::Waiting,
                            InstanceState::Scheduled,
                            Some(Utc::now()),
                        )
                        .await?;
                        return Ok(true);
                    }
                    continue;
                }
                info!(
                    instance_id = %instance_id,
                    signal_name = %name,
                    "custom signal received (no built-in handler)"
                );
            }
        }

        storage.mark_signal_delivered(signal.id).await?;
    }

    Ok(false)
}

pub(crate) struct ScopedCancelPlan {
    pub protected_work: bool,
    /// Controllers outside protected regions are held only to keep ancestors
    /// intact. They must not resolve a race or start more unprotected work.
    pub held_parents: HashSet<ExecutionNodeId>,
    pub cancellable: Vec<ExecutionNodeId>,
}

fn has_entered(node: &ExecutionNode) -> bool {
    matches!(node.state, NodeState::Running | NodeState::Waiting)
}

/// Keep ancestors of protected work alive so they can drive it to completion.
pub(crate) fn scoped_cancel_plan(
    tree: &[ExecutionNode],
    block_map: &[(&BlockId, &BlockDefinition)],
) -> ScopedCancelPlan {
    let (node_index, children_of) = build_tree_indexes(tree);
    let mut scope_node_ids: Vec<_> = tree
        .iter()
        .filter(|node| node.block_type == BlockType::CancellationScope && has_entered(node))
        .map(|n| n.id)
        .collect();
    scope_node_ids.sort_unstable();

    let mut protected = HashSet::new();
    let mut held_parents = HashSet::new();
    let active = |node: &&ExecutionNode| !node.state.is_terminal();
    for node in tree.iter().filter(active) {
        let protected_step = block_map
            .binary_search_by_key(&&node.block_id, |(id, _)| *id)
            .ok()
            .is_some_and(|index| {
                matches!(block_map[index].1, BlockDefinition::Step(step) if !step.cancellable)
            });
        if (has_entered(node)
            && (protected_step || node.block_type == BlockType::CancellationScope))
            || is_descendant_of_any(&node_index, node, &scope_node_ids)
            || is_inside_finally_branch(&node_index, &children_of, node)
        {
            protected.insert(node.id);
            let mut parent = node.parent_id;
            while let Some(id) = parent {
                if !held_parents.insert(id) {
                    break;
                }
                parent = node_index
                    .binary_search_by_key(&id, |n| n.id)
                    .ok()
                    .and_then(|index| node_index[index].parent_id);
            }
        }
    }
    let mut cancellable: Vec<_> = tree
        .iter()
        .filter(active)
        .filter(|node| !protected.contains(&node.id) && !held_parents.contains(&node.id))
        .map(|node| node.id)
        .collect();
    cancellable.sort_unstable();
    held_parents.retain(|id| !protected.contains(id));
    ScopedCancelPlan {
        protected_work: !protected.is_empty(),
        held_parents,
        cancellable,
    }
}

pub(crate) fn cancelled_step_blocks(
    tree: &[ExecutionNode],
    sorted_cancel_ids: &[ExecutionNodeId],
) -> Vec<String> {
    tree.iter()
        .filter(|node| {
            node.block_type == BlockType::Step && sorted_cancel_ids.binary_search(&node.id).is_ok()
        })
        .map(|node| node.block_id.as_str().to_owned())
        .collect()
}

async fn cancel_scoped(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    signal_id: uuid::Uuid,
    sequence_def: &SequenceDefinition,
) -> Result<bool, EngineError> {
    let tree = storage.get_execution_tree(instance_id).await?;
    let blocks = crate::evaluator::merged_blocks(storage, instance_id, sequence_def).await?;
    let block_map = crate::evaluator::flatten_blocks(&blocks);
    let plan = scoped_cancel_plan(&tree, &block_map);
    if plan.protected_work {
        // A restarted evaluator can resume the drain after acknowledgement.
        storage.defer_cancel_signal(instance_id, signal_id).await?;
    }

    if !plan.cancellable.is_empty() {
        // Revoke worker tasks first. If interrupted, a live node remains in
        // the next drain plan and these idempotent writes can be retried.
        let step_block_ids = cancelled_step_blocks(&tree, &plan.cancellable);
        if !step_block_ids.is_empty() {
            storage
                .cancel_worker_tasks_for_blocks(instance_id.into_uuid(), &step_block_ids)
                .await?;
        }
        storage
            .update_nodes_state(&plan.cancellable, NodeState::Cancelled)
            .await?;
    }

    Ok(plan.protected_work)
}

/// Remove the pending/claimed worker tasks of a just-cancelled instance:
/// those of its still-active step nodes (tree path), or of the step it is
/// parked on (flat path, no tree). Completed task rows of finished steps
/// are kept for history. Best-effort — the cancel itself already committed.
pub(crate) async fn purge_live_worker_tasks(storage: &dyn StorageBackend, instance_id: InstanceId) {
    let block_ids: Vec<String> = match storage.get_execution_tree(instance_id).await {
        Ok(tree) if !tree.is_empty() => tree
            .iter()
            .filter(|n| {
                n.block_type == orch8_types::execution::BlockType::Step
                    && matches!(
                        n.state,
                        NodeState::Pending | NodeState::Running | NodeState::Waiting
                    )
            })
            .map(|n| n.block_id.as_str().to_owned())
            .collect(),
        Ok(_) => match storage.get_instance(instance_id).await {
            Ok(Some(inst)) => inst
                .context
                .runtime
                .current_step
                .map(|step| vec![step.as_str().to_owned()])
                .unwrap_or_default(),
            _ => Vec::new(),
        },
        Err(e) => {
            warn!(instance_id = %instance_id, error = %e, "cancel: failed to load tree for worker-task purge");
            Vec::new()
        }
    };
    if block_ids.is_empty() {
        return;
    }
    if let Err(e) = storage
        .cancel_worker_tasks_for_blocks(instance_id.into_uuid(), &block_ids)
        .await
    {
        warn!(instance_id = %instance_id, error = %e, "cancel: failed to purge worker tasks");
    }
}

/// Nodes sorted by id (for `binary_search`) plus `(parent_id, child)` pairs
/// sorted by parent id.
type TreeIndexes<'a> = (
    Vec<&'a orch8_types::execution::ExecutionNode>,
    Vec<(
        orch8_types::ids::ExecutionNodeId,
        &'a orch8_types::execution::ExecutionNode,
    )>,
);

/// Build the lookup indexes `cancel_scoped` uses.
///
/// Children are grouped by parent so `is_inside_finally_branch` doesn't
/// rescan the whole tree once per `TryCatch` node (O(n²) on `TryCatch`-heavy
/// trees). A sorted `Vec` is used instead of a `HashMap` to avoid hashing and
/// allocation overhead on the cancellation hot path; lookups use
/// `partition_point` / `binary_search` in O(log N).
fn build_tree_indexes(tree: &[orch8_types::execution::ExecutionNode]) -> TreeIndexes<'_> {
    let mut node_index: Vec<&orch8_types::execution::ExecutionNode> = tree.iter().collect();
    node_index.sort_unstable_by_key(|n| n.id);
    let mut children_of = Vec::with_capacity(tree.len());
    for n in tree {
        if let Some(parent_id) = n.parent_id {
            children_of.push((parent_id, n));
        }
    }
    children_of.sort_unstable_by_key(|&(p, _)| p);
    (node_index, children_of)
}

/// Check if `node` is inside the `finally` branch (`branch_index` == 2) of a
/// `TryCatch` block, OR is a `TryCatch` node with an active finally branch.
/// In either case the node must not be cancelled so the finally block can
/// run to completion.
fn is_inside_finally_branch(
    node_index: &[&orch8_types::execution::ExecutionNode],
    children_of: &[(
        orch8_types::ids::ExecutionNodeId,
        &orch8_types::execution::ExecutionNode,
    )],
    node: &orch8_types::execution::ExecutionNode,
) -> bool {
    use orch8_types::execution::BlockType;

    // Case 1: The node itself is a TryCatch with active finally children.
    // Cancelling it would orphan the finally branch. (A `Pending` child is
    // active, so an all-pending finally branch is covered by the same check.)
    if node.block_type == BlockType::TryCatch && has_entered(node) {
        let start = children_of.partition_point(|&(p, _)| p < node.id);
        let mut has_active_finally = false;
        for &(p, c) in children_of.iter().skip(start) {
            if p != node.id {
                break;
            }
            if c.branch_index == Some(2)
                && matches!(
                    c.state,
                    NodeState::Pending | NodeState::Running | NodeState::Waiting
                )
            {
                has_active_finally = true;
                break;
            }
        }
        if has_active_finally {
            return true;
        }
    }

    // Case 2: Walk up looking for an ancestor with branch_index == 2
    // whose parent is a TryCatch.
    let mut current = node;
    loop {
        let Some(parent_id) = current.parent_id else {
            return false;
        };
        let Ok(idx) = node_index.binary_search_by_key(&parent_id, |n| n.id) else {
            return false;
        };
        let parent = node_index[idx];
        if current.branch_index == Some(2)
            && parent.block_type == BlockType::TryCatch
            && has_entered(parent)
        {
            return true;
        }
        current = parent;
    }
}

/// Check if `node` is a descendant of any node whose ID is in `ancestor_ids`.
fn is_descendant_of_any(
    node_index: &[&orch8_types::execution::ExecutionNode],
    node: &orch8_types::execution::ExecutionNode,
    ancestor_ids: &[orch8_types::ids::ExecutionNodeId],
) -> bool {
    let mut current_parent = node.parent_id;
    while let Some(pid) = current_parent {
        if ancestor_ids.binary_search(&pid).is_ok() {
            return true;
        }
        current_parent = node_index
            .binary_search_by_key(&pid, |n| n.id)
            .ok()
            .and_then(|idx| node_index[idx].parent_id);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch8_storage::{
        ExecutionTreeStore, InstanceStore, OutputStore, SequenceStore, SignalStore,
        sqlite::SqliteStorage,
    };
    use orch8_types::context::{ExecutionContext, RuntimeContext};
    use orch8_types::ids::{Namespace, SequenceId, TenantId};
    use orch8_types::instance::{Priority, TaskInstance};
    use orch8_types::sequence::SequenceStatus;
    use orch8_types::signal::SignalType;
    use serde_json::json;

    fn mk_signal(instance_id: InstanceId, st: SignalType, payload: serde_json::Value) -> Signal {
        Signal {
            id: uuid::Uuid::now_v7(),
            instance_id,
            signal_type: st,
            payload,
            delivered: false,
            created_at: Utc::now(),
            delivered_at: None,
        }
    }

    fn mk_instance_with_state(state: InstanceState) -> TaskInstance {
        let now = Utc::now();
        TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            state,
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

    /// Cancelling an instance must not leave its external-worker task
    /// claimable (flat path: the task belongs to the step it is parked on).
    #[tokio::test]
    async fn cancel_purges_live_worker_task_of_parked_step() {
        use orch8_storage::WorkerStore;
        use orch8_types::worker::{WorkerTask, WorkerTaskState};

        let storage = SqliteStorage::in_memory().await.unwrap();
        let mut inst = mk_instance_with_state(InstanceState::Waiting);
        inst.context.runtime.current_step = Some(orch8_types::ids::BlockId::new("s1"));
        storage.create_instance(&inst).await.unwrap();
        let task = WorkerTask {
            id: uuid::Uuid::now_v7(),
            instance_id: inst.id,
            block_id: orch8_types::ids::BlockId::new("s1"),
            handler_name: "ext".into(),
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
        storage.create_worker_task(&task).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let aborted =
            process_signals_prefetched(&storage, inst.id, InstanceState::Waiting, vec![sig], None)
                .await
                .unwrap();
        assert!(aborted);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Cancelled);
        assert!(
            storage.get_worker_task(task.id).await.unwrap().is_none(),
            "cancelled instance's worker task must not stay claimable"
        );
        assert!(
            storage
                .claim_worker_tasks("ext", "w", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn empty_signal_list_returns_false() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            InstanceId::new(),
            InstanceState::Running,
            vec![],
            None,
        )
        .await
        .unwrap();
        assert!(!r);
    }

    #[tokio::test]
    async fn pause_signal_on_running_aborts_and_pauses() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let mut inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        // Put it in Running state so pause is a valid transition.
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();
        inst.state = InstanceState::Running;

        let sig = mk_signal(inst.id, SignalType::Pause, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r =
            process_signals_prefetched(&storage, inst.id, InstanceState::Running, vec![sig], None)
                .await
                .unwrap();
        assert!(r, "pause must return true to abort execution");
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Paused);
    }

    #[tokio::test]
    async fn pause_signal_on_completed_does_not_transition() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let mut inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Completed, None)
            .await
            .unwrap();
        inst.state = InstanceState::Completed;

        let sig = mk_signal(inst.id, SignalType::Pause, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Completed,
            vec![sig.clone()],
            None,
        )
        .await
        .unwrap();
        assert!(!r);
        // Signal should have been marked delivered even though the transition was refused.
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Completed);
    }

    #[tokio::test]
    async fn resume_signal_on_paused_reschedules() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Paused);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Resume, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r =
            process_signals_prefetched(&storage, inst.id, InstanceState::Paused, vec![sig], None)
                .await
                .unwrap();
        assert!(r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Scheduled);
        assert!(stored.next_fire_at.is_some());
    }

    #[tokio::test]
    async fn resume_signal_on_running_is_noop_and_not_aborted() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Resume, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r =
            process_signals_prefetched(&storage, inst.id, InstanceState::Running, vec![sig], None)
                .await
                .unwrap();
        assert!(
            !r,
            "resume on a non-paused instance must not abort execution"
        );
    }

    #[tokio::test]
    async fn cancel_signal_on_scheduled_cancels() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Scheduled,
            vec![sig],
            None,
        )
        .await
        .unwrap();
        assert!(r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Cancelled);
    }

    #[tokio::test]
    async fn cancel_signal_on_completed_does_not_transition() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let mut inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Completed, None)
            .await
            .unwrap();
        inst.state = InstanceState::Completed;

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Completed,
            vec![sig],
            None,
        )
        .await
        .unwrap();
        assert!(!r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Completed);
    }

    #[tokio::test]
    async fn update_context_signal_updates_instance_context() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        let new_ctx = ExecutionContext {
            data: json!({"answer": 42}),
            config: json!({}),
            audit: vec![],
            runtime: RuntimeContext::default(),
        };
        let sig = mk_signal(
            inst.id,
            SignalType::UpdateContext,
            serde_json::to_value(&new_ctx).unwrap(),
        );
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Scheduled,
            vec![sig],
            None,
        )
        .await
        .unwrap();
        assert!(!r, "UpdateContext must not abort execution");
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.context.data["answer"], 42);
    }

    /// M-6: the old blind-overwrite path replaced the *entire*
    /// `ExecutionContext`, so a naive caller building the signal payload as
    /// `ExecutionContext { data: ..., ..Default::default() }` would silently
    /// wipe out unrelated `context.data` keys AND engine-owned `runtime`
    /// bookkeeping (e.g. `total_steps_executed`, used by
    /// `max_steps_per_instance` enforcement). The fix must merge only the
    /// payload's `data` keys and leave everything else on the stored
    /// instance untouched.
    #[tokio::test]
    async fn update_context_signal_merges_data_and_preserves_runtime() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let mut inst = mk_instance_with_state(InstanceState::Scheduled);
        inst.context.data = json!({"existing_key": "keep_me"});
        inst.context.runtime.total_steps_executed = 5;
        storage.create_instance(&inst).await.unwrap();

        // A naive caller's payload: only cares about `data`, everything else
        // left at its `Default` value.
        let naive_payload = ExecutionContext {
            data: json!({"answer": 42}),
            ..Default::default()
        };
        let sig = mk_signal(
            inst.id,
            SignalType::UpdateContext,
            serde_json::to_value(&naive_payload).unwrap(),
        );
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Scheduled,
            vec![sig],
            None,
        )
        .await
        .unwrap();
        assert!(!r, "UpdateContext must not abort execution");

        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.context.data["answer"], 42, "new key must apply");
        assert_eq!(
            stored.context.data["existing_key"], "keep_me",
            "pre-existing data key must survive the merge, not be wiped by overwrite"
        );
        assert_eq!(
            stored.context.runtime.total_steps_executed, 5,
            "engine-owned runtime bookkeeping must not be reset by a context-update signal"
        );
    }

    #[tokio::test]
    async fn update_context_signal_with_garbage_payload_is_swallowed() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        // payload is not a valid ExecutionContext JSON — should warn but not fail.
        let sig = mk_signal(
            inst.id,
            SignalType::UpdateContext,
            json!("not an object at all"),
        );
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Scheduled,
            vec![sig],
            None,
        )
        .await
        .unwrap();
        assert!(!r);
    }

    #[tokio::test]
    async fn custom_signal_is_logged_and_marked_delivered() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(
            inst.id,
            SignalType::Custom("my-event".into()),
            json!({"ping": "pong"}),
        );
        let sig_id = sig.id;
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Scheduled,
            vec![sig],
            None,
        )
        .await
        .unwrap();
        assert!(!r, "custom signals don't abort execution");
        // Pending list must no longer include this signal.
        let pending = storage.get_pending_signals(inst.id).await.unwrap();
        assert!(pending.iter().all(|s| s.id != sig_id));
    }

    #[tokio::test]
    async fn multiple_signals_processed_until_pause_wins() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        // Custom + UpdateContext + Pause — pause must win and abort.
        let ctx = ExecutionContext {
            data: json!({"x": 1}),
            config: json!({}),
            audit: vec![],
            runtime: RuntimeContext::default(),
        };
        let s1 = mk_signal(inst.id, SignalType::Custom("a".into()), json!({}));
        let s2 = mk_signal(
            inst.id,
            SignalType::UpdateContext,
            serde_json::to_value(&ctx).unwrap(),
        );
        let s3 = mk_signal(inst.id, SignalType::Pause, json!({}));
        storage.enqueue_signal(&s1).await.unwrap();
        storage.enqueue_signal(&s2).await.unwrap();
        storage.enqueue_signal(&s3).await.unwrap();

        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Running,
            vec![s1, s2, s3],
            None,
        )
        .await
        .unwrap();
        assert!(r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Paused);
        // Context was also updated by s2 before pause fired.
        assert_eq!(stored.context.data["x"], 1);
    }

    #[tokio::test]
    async fn cancel_on_paused_instance_cancels() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Paused);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r =
            process_signals_prefetched(&storage, inst.id, InstanceState::Paused, vec![sig], None)
                .await
                .unwrap();
        assert!(r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Cancelled);
    }

    #[tokio::test]
    async fn process_signals_public_entry_delegates_to_prefetched() {
        // Covers the public fn that fetches signals itself.
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();

        let r = process_signals(&storage, inst.id, InstanceState::Scheduled)
            .await
            .unwrap();
        assert!(r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Cancelled);
    }

    #[tokio::test]
    async fn process_signals_loads_sequence_for_on_signal_interceptor() {
        use orch8_types::interceptor::{InterceptorAction, InterceptorDef};

        let storage = SqliteStorage::in_memory().await.unwrap();
        let mut sequence = mk_sequence(vec![]);
        sequence.interceptors = Some(InterceptorDef {
            on_signal: Some(InterceptorAction {
                handler: "log".into(),
                params: json!({"message": "signal"}),
            }),
            ..Default::default()
        });
        storage.create_sequence(&sequence).await.unwrap();

        let mut instance = mk_instance_with_state(InstanceState::Running);
        instance.sequence_id = sequence.id;
        storage.create_instance(&instance).await.unwrap();
        let signal = mk_signal(
            instance.id,
            SignalType::Custom("probe".into()),
            json!({"ping": true}),
        );
        storage.enqueue_signal(&signal).await.unwrap();

        process_signals(&storage, instance.id, InstanceState::Running)
            .await
            .unwrap();

        let output = storage
            .get_block_output(
                instance.id,
                &orch8_types::ids::BlockId::new("_interceptor:on_signal"),
            )
            .await
            .unwrap();
        assert!(
            output.is_some(),
            "on_signal interceptor should be persisted"
        );
    }

    #[tokio::test]
    async fn delivered_signals_do_not_appear_in_pending_list_next_time() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Custom("n".into()), json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        process_signals(&storage, inst.id, InstanceState::Scheduled)
            .await
            .unwrap();
        // Subsequent fetch must return empty.
        let pending = storage.get_pending_signals(inst.id).await.unwrap();
        assert!(pending.is_empty());
    }

    #[tokio::test]
    async fn pause_on_paused_instance_is_ignored_but_delivered() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Paused);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Pause, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r =
            process_signals_prefetched(&storage, inst.id, InstanceState::Paused, vec![sig], None)
                .await
                .unwrap();
        assert!(!r, "pause on already-paused instance must not abort");
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Paused);
    }

    // ----- TEST_PLAN items 79, 85-89 -----

    #[tokio::test]
    async fn cancel_signal_on_running_cancels_instance() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r =
            process_signals_prefetched(&storage, inst.id, InstanceState::Running, vec![sig], None)
                .await
                .unwrap();
        assert!(r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Cancelled);
    }

    #[tokio::test]
    async fn signal_delivery_marks_delivered_flag_set() {
        // Item 89: after processing, the signal must be `delivered=true` and
        // therefore must not appear in the next get_pending_signals call.
        // (SQLite backend does not populate delivered_at — that column is
        // surfaced by Postgres only; the delivered flag is the portable
        // invariant.)
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();

        let sig = mk_signal(inst.id, SignalType::Custom("ping".into()), json!({}));
        let id = sig.id;
        storage.enqueue_signal(&sig).await.unwrap();

        // Sanity: visible in pending before processing.
        let before = storage.get_pending_signals(inst.id).await.unwrap();
        assert!(before.iter().any(|s| s.id == id));

        process_signals_prefetched(&storage, inst.id, InstanceState::Scheduled, vec![sig], None)
            .await
            .unwrap();

        let after = storage.get_pending_signals(inst.id).await.unwrap();
        assert!(
            after.iter().all(|s| s.id != id),
            "delivered signal must be absent from pending list"
        );
    }

    // ---- Scoped cancel helpers ----

    fn mk_step_block(id: &str, cancellable: bool) -> orch8_types::sequence::BlockDefinition {
        use orch8_types::ids::BlockId;
        use orch8_types::sequence::{BlockDefinition, StepDef};
        BlockDefinition::Step(Box::new(StepDef {
            id: BlockId::new(id),
            handler: "noop".into(),
            params: json!({}),
            delay: None,
            retry: None,
            timeout: None,
            rate_limit_key: None,
            rate_budget: None,
            placement: None,
            send_window: None,
            context_access: None,
            cancellable,
            wait_for_input: None,
            queue_name: None,
            deadline: None,
            on_deadline_breach: None,
            fallback_handler: None,
            cache_key: None,
            output_schema: None,
            when: None,
            compensation: None,
        }))
    }

    fn mk_sequence(blocks: Vec<orch8_types::sequence::BlockDefinition>) -> SequenceDefinition {
        use orch8_types::ids::{Namespace, SequenceId, TenantId};
        SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            name: "seq".into(),
            version: 1,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks,
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: Utc::now(),
        }
    }

    async fn insert_node(
        storage: &SqliteStorage,
        instance_id: InstanceId,
        parent_id: Option<orch8_types::ids::ExecutionNodeId>,
        block_id: &str,
        block_type: orch8_types::execution::BlockType,
        branch_index: Option<i16>,
        state: NodeState,
    ) -> orch8_types::execution::ExecutionNode {
        use orch8_types::execution::ExecutionNode;
        use orch8_types::ids::{BlockId, ExecutionNodeId};
        let node = ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id,
            parent_id,
            block_id: BlockId::new(block_id),
            block_type,
            branch_index,
            state,
            started_at: None,
            completed_at: None,
        };
        storage.create_execution_node(&node).await.unwrap();
        node
    }

    #[tokio::test]
    async fn scoped_cancel_skips_non_cancellable_steps() {
        // Item 85: a running step with `cancellable: false` must not be
        // marked Cancelled; the instance stays Running and the signal is
        // delivered so the evaluator can drain the non-cancellable work.
        use orch8_types::execution::BlockType;
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        let seq = mk_sequence(vec![mk_step_block("s1", false)]);
        insert_node(
            &storage,
            inst.id,
            None,
            "s1",
            BlockType::Step,
            None,
            NodeState::Running,
        )
        .await;

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Running,
            vec![sig],
            Some(&seq),
        )
        .await
        .unwrap();
        assert!(!r, "must not abort while non-cancellable step still active");
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Running);
        let tree = storage.get_execution_tree(inst.id).await.unwrap();
        let step = tree.iter().find(|n| n.block_id.as_str() == "s1").unwrap();
        assert_eq!(step.state, NodeState::Running);
    }

    #[tokio::test]
    async fn scoped_cancel_skips_cancellation_scope_children() {
        // Item 86: nodes inside a CancellationScope are non-cancellable, even
        // if their per-step flag says otherwise.
        use orch8_types::execution::BlockType;
        use orch8_types::sequence::{BlockDefinition, CancellationScopeDef};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        let scope = BlockDefinition::CancellationScope(Box::new(CancellationScopeDef {
            id: orch8_types::ids::BlockId::new("scope"),
            blocks: vec![mk_step_block("inner", true)],
        }));
        let seq = mk_sequence(vec![scope]);

        let scope_node = insert_node(
            &storage,
            inst.id,
            None,
            "scope",
            BlockType::CancellationScope,
            None,
            NodeState::Running,
        )
        .await;
        insert_node(
            &storage,
            inst.id,
            Some(scope_node.id),
            "inner",
            BlockType::Step,
            None,
            NodeState::Running,
        )
        .await;

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Running,
            vec![sig],
            Some(&seq),
        )
        .await
        .unwrap();
        assert!(!r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Running);
        let tree = storage.get_execution_tree(inst.id).await.unwrap();
        for n in &tree {
            assert_ne!(
                n.state,
                NodeState::Cancelled,
                "node {:?} inside CancellationScope was cancelled",
                n.block_id
            );
        }
    }

    #[tokio::test]
    async fn scoped_cancel_skips_try_catch_finally_nodes() {
        // Item 87: try-catch finally branch (branch_index == 2) is
        // non-cancellable so teardown steps always run.
        use orch8_types::execution::BlockType;
        use orch8_types::sequence::{BlockDefinition, TryCatchDef};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        let tc = BlockDefinition::TryCatch(Box::new(TryCatchDef {
            id: orch8_types::ids::BlockId::new("tc"),
            try_block: vec![mk_step_block("t", true)],
            catch_block: vec![],
            finally_block: Some(vec![mk_step_block("f", true)]),
        }));
        let seq = mk_sequence(vec![tc]);

        let tc_node = insert_node(
            &storage,
            inst.id,
            None,
            "tc",
            BlockType::TryCatch,
            None,
            NodeState::Running,
        )
        .await;
        insert_node(
            &storage,
            inst.id,
            Some(tc_node.id),
            "f",
            BlockType::Step,
            Some(2),
            NodeState::Running,
        )
        .await;

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Running,
            vec![sig],
            Some(&seq),
        )
        .await
        .unwrap();
        assert!(!r, "finally branch must keep the instance alive");
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Running);
        let tree = storage.get_execution_tree(inst.id).await.unwrap();
        let finally_node = tree.iter().find(|n| n.block_id.as_str() == "f").unwrap();
        assert_eq!(finally_node.state, NodeState::Running);
    }

    #[tokio::test]
    async fn cancel_with_all_nodes_non_cancellable_does_not_cancel_instance() {
        // Item 88: if every active node is non-cancellable the instance
        // must remain Running and the signal is consumed (delivered) but not
        // escalated to a full cancellation.
        use orch8_types::execution::BlockType;
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        let seq = mk_sequence(vec![mk_step_block("a", false), mk_step_block("b", false)]);
        insert_node(
            &storage,
            inst.id,
            None,
            "a",
            BlockType::Step,
            None,
            NodeState::Running,
        )
        .await;
        insert_node(
            &storage,
            inst.id,
            None,
            "b",
            BlockType::Step,
            None,
            NodeState::Pending,
        )
        .await;

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        let sig_id = sig.id;
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Running,
            vec![sig],
            Some(&seq),
        )
        .await
        .unwrap();
        assert!(!r);
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Running);
        // Signal is marked delivered so we don't reprocess forever.
        let pending = storage.get_pending_signals(inst.id).await.unwrap();
        assert!(pending.iter().all(|s| s.id != sig_id));
    }

    #[tokio::test]
    async fn is_descendant_of_any_detects_chain() {
        use orch8_types::execution::{BlockType, ExecutionNode};
        use orch8_types::ids::{BlockId, ExecutionNodeId};
        let instance_id = InstanceId::new();
        let root = ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id,
            parent_id: None,
            block_id: BlockId::new("root"),
            block_type: BlockType::CancellationScope,
            branch_index: None,
            state: NodeState::Running,
            started_at: None,
            completed_at: None,
        };
        let child = ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id,
            parent_id: Some(root.id),
            block_id: BlockId::new("child"),
            block_type: BlockType::Step,
            branch_index: None,
            state: NodeState::Running,
            started_at: None,
            completed_at: None,
        };
        let grandchild = ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id,
            parent_id: Some(child.id),
            block_id: BlockId::new("grandchild"),
            block_type: BlockType::Step,
            branch_index: None,
            state: NodeState::Running,
            started_at: None,
            completed_at: None,
        };
        let tree = [root.clone(), child.clone(), grandchild.clone()];
        let mut node_index: Vec<_> = tree.iter().collect();
        node_index.sort_unstable_by_key(|n| n.id);

        let mut ancestors = vec![root.id];
        ancestors.sort_unstable();

        assert!(is_descendant_of_any(&node_index, &grandchild, &ancestors));
        assert!(is_descendant_of_any(&node_index, &child, &ancestors));
        // Root is not a descendant of itself.
        assert!(!is_descendant_of_any(&node_index, &root, &ancestors));
        // Unknown ancestor — returns false.
        let missing = vec![ExecutionNodeId::new()];
        assert!(!is_descendant_of_any(&node_index, &grandchild, &missing));
    }

    // H21: pause signal on invalid state is marked delivered (no infinite retry)
    #[tokio::test]
    async fn pause_signal_on_invalid_state_is_delivered_not_retried() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Completed, None)
            .await
            .unwrap();

        let sig = mk_signal(inst.id, SignalType::Pause, json!({}));
        let sig_id = sig.id;
        storage.enqueue_signal(&sig).await.unwrap();

        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Completed,
            vec![sig],
            None,
        )
        .await
        .unwrap();
        assert!(!r);
        let pending = storage.get_pending_signals(inst.id).await.unwrap();
        assert!(
            pending.iter().all(|s| s.id != sig_id),
            "pause signal on completed must be marked delivered to prevent infinite retry"
        );
    }

    // H4: batch cancel uses single update_nodes_state call
    #[tokio::test]
    async fn scoped_cancel_batch_cancels_multiple_cancellable_nodes() {
        use orch8_types::execution::BlockType;
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        let seq = mk_sequence(vec![
            mk_step_block("a", true),
            mk_step_block("b", true),
            mk_step_block("c", true),
        ]);
        insert_node(
            &storage,
            inst.id,
            None,
            "a",
            BlockType::Step,
            None,
            NodeState::Running,
        )
        .await;
        insert_node(
            &storage,
            inst.id,
            None,
            "b",
            BlockType::Step,
            None,
            NodeState::Pending,
        )
        .await;
        insert_node(
            &storage,
            inst.id,
            None,
            "c",
            BlockType::Step,
            None,
            NodeState::Waiting,
        )
        .await;

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Running,
            vec![sig],
            Some(&seq),
        )
        .await
        .unwrap();
        assert!(r, "all nodes cancellable — full cancel should proceed");
        let tree = storage.get_execution_tree(inst.id).await.unwrap();
        for node in &tree {
            assert_eq!(
                node.state,
                NodeState::Cancelled,
                "node {} should be Cancelled",
                node.block_id
            );
        }
        let stored = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(stored.state, InstanceState::Cancelled);
    }

    // H4: mixed cancellable/non-cancellable batch cancel
    #[tokio::test]
    async fn scoped_cancel_batch_only_cancels_cancellable_nodes() {
        use orch8_types::execution::BlockType;
        let storage = SqliteStorage::in_memory().await.unwrap();
        let inst = mk_instance_with_state(InstanceState::Scheduled);
        storage.create_instance(&inst).await.unwrap();
        storage
            .update_instance_state(inst.id, InstanceState::Running, None)
            .await
            .unwrap();

        let seq = mk_sequence(vec![
            mk_step_block("cancel_me", true),
            mk_step_block("keep_me", false),
        ]);
        insert_node(
            &storage,
            inst.id,
            None,
            "cancel_me",
            BlockType::Step,
            None,
            NodeState::Running,
        )
        .await;
        insert_node(
            &storage,
            inst.id,
            None,
            "keep_me",
            BlockType::Step,
            None,
            NodeState::Running,
        )
        .await;

        let sig = mk_signal(inst.id, SignalType::Cancel, json!({}));
        storage.enqueue_signal(&sig).await.unwrap();
        let r = process_signals_prefetched(
            &storage,
            inst.id,
            InstanceState::Running,
            vec![sig],
            Some(&seq),
        )
        .await
        .unwrap();
        assert!(!r, "non-cancellable node present — should not fully cancel");
        let tree = storage.get_execution_tree(inst.id).await.unwrap();
        let cancellable = tree
            .iter()
            .find(|n| n.block_id.as_str() == "cancel_me")
            .unwrap();
        assert_eq!(cancellable.state, NodeState::Cancelled);
        let non_cancellable = tree
            .iter()
            .find(|n| n.block_id.as_str() == "keep_me")
            .unwrap();
        assert_eq!(non_cancellable.state, NodeState::Running);
    }

    mod finally_protection {
        //! Scoped cancel must never cancel a node in a try/catch `finally`
        //! branch (`branch_index == 2`), nor a try/catch whose finally branch
        //! is still active — the finally block always runs to completion.

        use super::*;
        use orch8_types::execution::{BlockType, ExecutionNode};
        use orch8_types::ids::{BlockId, ExecutionNodeId};

        fn node_id(n: u128) -> ExecutionNodeId {
            ExecutionNodeId::from_uuid(uuid::Uuid::from_u128(n))
        }

        fn mk_node(
            id: ExecutionNodeId,
            parent: Option<ExecutionNodeId>,
            block_type: BlockType,
            state: NodeState,
            branch_index: Option<i16>,
        ) -> ExecutionNode {
            ExecutionNode {
                id,
                instance_id: InstanceId::new(),
                parent_id: parent,
                block_id: BlockId::new("b"),
                block_type,
                branch_index,
                state,
                started_at: None,
                completed_at: None,
            }
        }

        fn protected(tree: &[ExecutionNode], id: ExecutionNodeId) -> bool {
            let (node_index, children_of) = build_tree_indexes(tree);
            let node = tree.iter().find(|n| n.id == id).unwrap();
            is_inside_finally_branch(&node_index, &children_of, node)
        }

        #[test]
        fn try_catch_is_protected_only_while_its_finally_branch_is_active() {
            let cases = [
                (NodeState::Pending, true),
                (NodeState::Running, true),
                (NodeState::Waiting, true),
                (NodeState::Completed, false),
                (NodeState::Failed, false),
                (NodeState::Cancelled, false),
            ];
            for (finally_state, expected) in cases {
                let tc = node_id(1);
                let tree = vec![
                    mk_node(tc, None, BlockType::TryCatch, NodeState::Running, None),
                    mk_node(
                        node_id(2),
                        Some(tc),
                        BlockType::Step,
                        NodeState::Running,
                        Some(0),
                    ),
                    mk_node(
                        node_id(3),
                        Some(tc),
                        BlockType::Step,
                        finally_state,
                        Some(2),
                    ),
                ];

                assert_eq!(protected(&tree, tc), expected, "finally {finally_state:?}");
            }
        }

        #[test]
        fn try_catch_without_children_is_cancellable() {
            let tc = node_id(1);
            let tree = vec![mk_node(
                tc,
                None,
                BlockType::TryCatch,
                NodeState::Running,
                None,
            )];

            assert!(!protected(&tree, tc));
        }

        #[test]
        fn only_nodes_under_a_try_catch_finally_branch_are_protected() {
            let (tc, try_child, catch_child, finally_child, grandchild) =
                (node_id(1), node_id(2), node_id(3), node_id(4), node_id(5));
            let (scope, scope_branch_two) = (node_id(6), node_id(7));
            let tree = vec![
                mk_node(tc, None, BlockType::TryCatch, NodeState::Running, None),
                mk_node(
                    try_child,
                    Some(tc),
                    BlockType::Step,
                    NodeState::Running,
                    Some(0),
                ),
                mk_node(
                    catch_child,
                    Some(tc),
                    BlockType::Step,
                    NodeState::Running,
                    Some(1),
                ),
                mk_node(
                    finally_child,
                    Some(tc),
                    BlockType::Step,
                    NodeState::Completed,
                    Some(2),
                ),
                mk_node(
                    grandchild,
                    Some(finally_child),
                    BlockType::Step,
                    NodeState::Running,
                    None,
                ),
                mk_node(
                    scope,
                    None,
                    BlockType::CancellationScope,
                    NodeState::Running,
                    None,
                ),
                mk_node(
                    scope_branch_two,
                    Some(scope),
                    BlockType::Step,
                    NodeState::Running,
                    Some(2),
                ),
            ];
            let cases = [
                ("try branch child", try_child, false),
                ("catch branch child", catch_child, false),
                ("finally branch child", finally_child, true),
                ("descendant of finally branch", grandchild, true),
                (
                    "branch 2 under a non-try/catch parent",
                    scope_branch_two,
                    false,
                ),
            ];
            for (case, id, expected) in cases {
                assert_eq!(protected(&tree, id), expected, "{case}");
            }
        }

        #[test]
        fn active_branch_two_children_of_neighbouring_parents_do_not_protect_a_try_catch() {
            // Parents sort as before < tc < after in the children index. Both
            // neighbours have an active branch-2 child; the try/catch's own
            // finally child is complete. A lookup that ignores the partition
            // start or does not stop at the parent boundary would see a
            // neighbour's child and wrongly protect the try/catch.
            let (before, tc, after) = (node_id(10), node_id(20), node_id(30));
            let tree = vec![
                mk_node(before, None, BlockType::Parallel, NodeState::Running, None),
                mk_node(tc, None, BlockType::TryCatch, NodeState::Running, None),
                mk_node(after, None, BlockType::Parallel, NodeState::Running, None),
                mk_node(
                    node_id(11),
                    Some(before),
                    BlockType::Step,
                    NodeState::Running,
                    Some(2),
                ),
                mk_node(
                    node_id(21),
                    Some(tc),
                    BlockType::Step,
                    NodeState::Completed,
                    Some(2),
                ),
                mk_node(
                    node_id(31),
                    Some(after),
                    BlockType::Step,
                    NodeState::Running,
                    Some(2),
                ),
            ];

            assert!(!protected(&tree, tc));
        }
    }
}
