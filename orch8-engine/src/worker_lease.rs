//! Lease expiry, timeouts, and voluntary release for external worker tasks.
//!
//! A worker task leaves the server with an effect receipt in `dispatched`
//! (every non-builtin handler is side-effecting). When the server loses track
//! of the node running it — heartbeats stop, the step times out, or the node
//! gives the task back — it must not silently hand the same effect to a second
//! node. The rules implemented here:
//!
//! * **Pure / idempotent tasks** (no unresolved receipt) are requeued: back to
//!   `pending`, lease cleared, next node claims them.
//! * **Side-effecting tasks that may have started** move their receipt to
//!   `unknown` and follow the ambiguous-effect policy used for worker-reported
//!   failures: the attempt counts as a retryable failure, so the step's retry
//!   policy either schedules a *new* attempt (new effect id) or fails the node.
//! * **Timed-out tasks** always advance the instance (retry or fail the node);
//!   a task that was never claimed abandons its receipt, since the effect
//!   provably never happened.
//!
//! Every transition is a fenced compare-and-swap on `(state, claim_epoch)`
//! applied atomically with the instance/node change by
//! [`orch8_storage::WorkerStore::resolve_worker_task`], so a racing completion always
//! wins cleanly and two reapers never double-apply.
//!
//! **Rolling upgrades.** A retry row is inserted unclaimable
//! (`awaiting_dispatch`) and only a current scheduler's re-dispatch binds its
//! effect id and clears the flag. A node from before that column re-dispatches
//! with `ON CONFLICT DO NOTHING`, so in a mixed-version fleet the row would stay
//! unclaimable forever. [`finalize_stranded_dispatches`] (run on every reaper
//! pass) heals such rows once they are older than
//! [`STRANDED_DISPATCH_GRACE`] and their step was demonstrably re-dispatched.

use std::time::Duration;

use chrono::Utc;
use orch8_storage::StorageBackend;
use orch8_types::execution::NodeState;
use orch8_types::instance::TaskInstance;
use orch8_types::worker::{
    WorkerAttemptEventKind, WorkerClaim, WorkerTask, WorkerTaskEffectResolution,
    WorkerTaskResolution, WorkerTaskResolutionAction, WorkerTaskState,
};

use crate::effect_guard::worker_task_effect_is_ambiguous;
use crate::error::EngineError;

/// Upper bound of tasks examined per reaper pass (per category).
const REAPER_BATCH: u32 = 500;

/// How long a retry row may stay `awaiting_dispatch` before the reaper
/// treats it as stranded by an older node and finalizes it. A current
/// scheduler binds the row in the same statement that re-dispatches it, so
/// any healthy row clears within one scheduler tick; the grace only absorbs
/// clock skew between the node that wrote the row and the reaper.
pub const STRANDED_DISPATCH_GRACE: Duration = Duration::from_secs(120);

/// How many times a checkpointed worker task may be resumed after its lease
/// expires. `claim_epoch` counts claims, so a task is resumed while the claim
/// that just expired is at most this number (one initial claim plus this many
/// resumptions).
pub const MAX_CHECKPOINT_RESUMES: u64 = 10;

pub const LEASE_EXPIRED_REASON: &str = "heartbeat lease expired";
pub const LEASE_EXPIRED_RESUMABLE_REASON: &str =
    "heartbeat lease expired; checkpointed activity requeued to resume (effect receipt unknown)";
pub const LEASE_EXPIRED_AMBIGUOUS_REASON: &str =
    "heartbeat lease expired after the side effect may have started (effect receipt unknown)";
pub const HEARTBEAT_TIMED_OUT_REASON: &str = "task timed out (heartbeat deadline expired)";
pub const TIMED_OUT_REASON: &str = "task timed out (timeout_ms exceeded)";
pub const RELEASED_REASON: &str = "released by runtime before starting";
pub const RELEASED_AFTER_START_REASON: &str =
    "released by runtime after starting (effect receipt unknown)";

/// Outcome counters of one reaper pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReapReport {
    /// Pure tasks returned to `pending`.
    pub requeued: u64,
    /// Side-effecting tasks resolved through the ambiguous-effect policy.
    pub ambiguous: u64,
    /// Timed-out tasks whose instance was advanced.
    pub timed_out: u64,
    /// Retry rows stranded by an older node's re-dispatch, now bound and
    /// claimable (see [`finalize_stranded_dispatches`]).
    pub stranded_finalized: u64,
}

impl ReapReport {
    #[must_use]
    pub const fn total(&self) -> u64 {
        self.requeued + self.ambiguous + self.timed_out + self.stranded_finalized
    }
}

/// One reaper pass: expired leases, then timed-out tasks.
pub async fn reap_worker_tasks(
    storage: &dyn StorageBackend,
    default_lease: Duration,
) -> Result<ReapReport, EngineError> {
    let mut report = ReapReport::default();
    for task in storage
        .list_expired_worker_leases(default_lease, REAPER_BATCH)
        .await?
    {
        match resolve_expired_lease(storage, &task, default_lease).await {
            Ok(Some(true)) => report.ambiguous += 1,
            Ok(Some(false)) => report.requeued += 1,
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(task_id = %task.id, %error, "worker lease resolution failed");
            }
        }
    }
    for task in storage.list_timed_out_worker_tasks(REAPER_BATCH).await? {
        match resolve_timed_out(storage, &task).await {
            Ok(true) => report.timed_out += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(task_id = %task.id, %error, "worker timeout resolution failed");
            }
        }
    }
    report.stranded_finalized =
        finalize_stranded_dispatches(storage, STRANDED_DISPATCH_GRACE).await?;
    Ok(report)
}

/// Self-healing for rolling upgrades: finalize retry rows left
/// `awaiting_dispatch` for longer than `grace` whose step was already
/// re-dispatched (a flat instance parked `waiting`, or the step's tree node
/// `waiting`) — i.e. an older node re-dispatched the attempt without binding
/// it. Each row gets the attempt's effect id (the receipt the older dispatch
/// created, or a fresh one) and ownership epoch, and becomes claimable, in
/// one fenced update (same pending attempt, still awaiting) — idempotent and
/// safe against a concurrent current-version re-dispatch. Rows whose step
/// was not re-dispatched yet (backoff, paused, terminal instance) are left
/// for the regular scheduler. Returns the number of rows finalized.
pub async fn finalize_stranded_dispatches(
    storage: &dyn StorageBackend,
    grace: Duration,
) -> Result<u64, EngineError> {
    let cutoff =
        Utc::now() - chrono::Duration::from_std(grace).unwrap_or_else(|_| chrono::Duration::zero());
    let mut finalized = 0;
    for task in storage
        .list_stranded_worker_dispatches(cutoff, REAPER_BATCH)
        .await?
    {
        match finalize_stranded_dispatch(storage, &task).await {
            Ok(true) => finalized += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(task_id = %task.id, %error, "stranded dispatch finalization failed");
            }
        }
    }
    Ok(finalized)
}

async fn finalize_stranded_dispatch(
    storage: &dyn StorageBackend,
    task: &WorkerTask,
) -> Result<bool, EngineError> {
    let Some(instance) = storage.get_instance(task.instance_id).await? else {
        return Ok(false);
    };
    if instance.state != orch8_types::instance::InstanceState::Waiting {
        return Ok(false);
    }
    let source = match storage
        .get_worker_dispatch_admission(&instance.tenant_id, task.id)
        .await?
    {
        Some(admission) => Some(admission.invocation),
        None => {
            storage
                .get_worker_invocation(&instance.tenant_id, task.id)
                .await?
        }
    };
    let Some(source) = source else {
        return Ok(false);
    };
    let owner = async {
        storage
            .continuity()?
            .get_continuity_execution_touching_instance(&instance.tenant_id, instance.id)
            .await
    }
    .await?;
    if !source.matches_native_scope(&instance, owner.as_ref())
        || source.block_id != task.block_id
        || source.handler_name != task.handler_name
        || source.attempt != task.attempt
        || source.instance_id != task.instance_id
        || task
            .continuity_epoch
            .is_some_and(|epoch| Some(epoch) != source.continuity_epoch)
        || task
            .context
            .pointer("/runtime/dry_run")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
            != source.dry_run
    {
        return Ok(false);
    }
    let pure = orch8_types::sequence::is_pure_remote_builtin(&task.handler_name);
    if !source.dry_run && !pure && source.continuity.is_none() {
        return Ok(false);
    }
    let tree = storage.get_execution_tree(task.instance_id).await?;
    let redispatched = match source.target {
        orch8_storage::worker_invocation::WorkerInvocationTarget::Tree { node_id, .. } => {
            tree.iter().any(|node| {
                node.id == node_id
                    && node.block_id == task.block_id
                    && node.state == NodeState::Waiting
            })
        }
        orch8_storage::worker_invocation::WorkerInvocationTarget::Flat { .. } => tree.is_empty(),
        orch8_storage::worker_invocation::WorkerInvocationTarget::Unbound { .. } => false,
    };
    if !redispatched {
        return Ok(false);
    }
    let effect_id = if source.dry_run {
        None
    } else {
        crate::effect_guard::stranded_attempt_effect_id(
            storage,
            &instance.tenant_id,
            task,
            source.effect_id,
        )
        .await?
    };
    let effect = effect_id
        .map(|id| crate::effect_guard::worker_dispatch_effect(task, id))
        .transpose()?;
    let continuity_epoch = source.continuity_epoch;
    let applied = storage
        .finalize_stranded_worker_dispatch(task.id, task.attempt, effect.as_ref(), continuity_epoch)
        .await?;
    if applied {
        tracing::warn!(
            task_id = %task.id,
            instance_id = %task.instance_id,
            block_id = %task.block_id,
            attempt = task.attempt,
            "finalized a retry row stranded by an older node's re-dispatch"
        );
    }
    Ok(applied)
}

/// Resolve one expired lease. `Some(ambiguous)` when applied, `None` when the
/// task moved on concurrently.
async fn resolve_expired_lease(
    storage: &dyn StorageBackend,
    task: &WorkerTask,
    default_lease: Duration,
) -> Result<Option<bool>, EngineError> {
    let Some(instance) = storage.get_instance(task.instance_id).await? else {
        return Ok(None);
    };
    let ambiguous = worker_task_effect_is_ambiguous(storage, &instance.tenant_id, task).await?;
    let mut resolution = if ambiguous {
        if task.checkpoint_seq > 0 && task.claim_epoch <= MAX_CHECKPOINT_RESUMES {
            // A resumable activity that durably checkpointed opted into
            // resumption: the replacement claimant continues from
            // `resume_checkpoint` under a new claim epoch (the receipt stays
            // `unknown` until that attempt reports) instead of re-running the
            // effect from scratch as a new attempt. Bounded (L3-15): a task
            // that keeps checkpointing and then losing its worker would
            // otherwise be requeued forever, bypassing the step's retry
            // policy; past the budget it takes the ambiguous-effect policy
            // below like a task that never checkpointed.
            fence(
                task,
                None,
                WorkerAttemptEventKind::Reclaimed,
                LEASE_EXPIRED_RESUMABLE_REASON,
                true,
                WorkerTaskResolutionAction::Requeue,
            )
        } else {
            let action = plan_failure_action(
                storage,
                &instance,
                task,
                true,
                LEASE_EXPIRED_AMBIGUOUS_REASON,
            )
            .await?;
            fence(
                task,
                None,
                WorkerAttemptEventKind::Reclaimed,
                LEASE_EXPIRED_AMBIGUOUS_REASON,
                true,
                action,
            )
        }
    } else {
        fence(
            task,
            None,
            WorkerAttemptEventKind::Reclaimed,
            LEASE_EXPIRED_REASON,
            true,
            WorkerTaskResolutionAction::Requeue,
        )
    };
    if ambiguous {
        resolution.effect_resolution = WorkerTaskEffectResolution::Unknown;
    }
    let applied = if ambiguous
        && task.claim_epoch == 0
        && task.effect_id.is_none()
        && matches!(resolution.action, WorkerTaskResolutionAction::Requeue)
    {
        let evidence = orch8_storage::worker_resolution::WorkerResolutionEvidence::expired_lease(
            &resolution,
            task,
            default_lease,
        );
        storage
            .resolve_worker_task_with_evidence(&resolution, &evidence)
            .await?
    } else {
        storage.resolve_worker_task(&resolution).await?
    };
    if applied {
        integrate_if_delegation(storage, task, &resolution).await?;
        tracing::info!(
            task_id = %task.id,
            instance_id = %task.instance_id,
            ambiguous,
            "worker lease expired"
        );
    }
    Ok(applied.then_some(ambiguous))
}

async fn resolve_timed_out(
    storage: &dyn StorageBackend,
    task: &WorkerTask,
) -> Result<bool, EngineError> {
    let Some(instance) = storage.get_instance(task.instance_id).await? else {
        return Ok(false);
    };
    // Pending after a checkpoint/release can have a previous claimant. Only
    // epoch zero proves nobody has ever held this task.
    let settlement = if task.state == WorkerTaskState::Pending && task.claim_epoch == 0 {
        WorkerTaskEffectResolution::Abandoned
    } else {
        WorkerTaskEffectResolution::Unknown
    };

    let now = Utc::now();
    let reason = if task.heartbeat_timeout_secs.is_some_and(|seconds| {
        task.state == WorkerTaskState::Claimed
            && task.heartbeat_at.or(task.claimed_at).is_none_or(|renewed| {
                now.signed_duration_since(renewed) >= chrono::Duration::seconds(i64::from(seconds))
            })
    }) {
        HEARTBEAT_TIMED_OUT_REASON
    } else {
        TIMED_OUT_REASON
    };
    let error_code = "States.Timeout";
    let action =
        plan_failure_action_with_error(storage, &instance, task, true, reason, Some(error_code))
            .await?;
    let mut resolution = fence(
        task,
        None,
        WorkerAttemptEventKind::TimedOut,
        reason,
        true,
        action,
    );
    resolution.effect_resolution = settlement;
    resolution.error_code = Some(error_code.into());
    let applied = storage.resolve_worker_task(&resolution).await?;
    if applied {
        integrate_if_delegation(storage, task, &resolution).await?;
        tracing::info!(task_id = %task.id, instance_id = %task.instance_id, "worker task timed out");
    }
    Ok(applied)
}

/// Voluntary give-back by the lease holder (tab closing, app backgrounding).
/// `started = false`: straight back to `pending`, receipt untouched.
/// `started = true`: identical to a lease expiry after start — requeue a pure
/// task, otherwise receipt → `unknown` and the ambiguous-effect policy.
/// Returns `false` when the caller no longer holds `claim`.
pub async fn release_worker_task(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &WorkerTask,
    claim: &WorkerClaim,
    started: bool,
) -> Result<bool, EngineError> {
    if task.state != WorkerTaskState::Claimed
        || task.claim_epoch != claim.claim_epoch
        || task.worker_id.as_deref() != Some(claim.worker_id.as_str())
    {
        return Ok(false);
    }
    let ambiguous =
        started && worker_task_effect_is_ambiguous(storage, &instance.tenant_id, task).await?;
    let mut resolution = if ambiguous {
        let action =
            plan_failure_action(storage, instance, task, true, RELEASED_AFTER_START_REASON).await?;
        fence(
            task,
            Some(claim.worker_id.clone()),
            WorkerAttemptEventKind::Reclaimed,
            RELEASED_AFTER_START_REASON,
            true,
            action,
        )
    } else {
        fence(
            task,
            Some(claim.worker_id.clone()),
            WorkerAttemptEventKind::Reclaimed,
            RELEASED_REASON,
            true,
            WorkerTaskResolutionAction::Requeue,
        )
    };
    if ambiguous {
        resolution.effect_resolution = WorkerTaskEffectResolution::Unknown;
    }
    let applied = storage.resolve_worker_task(&resolution).await?;
    if applied {
        integrate_if_delegation(storage, task, &resolution).await?;
    }
    Ok(applied)
}

/// A failure reported by the lease holder (`POST /workers/tasks/{id}/fail`,
/// gRPC `FailTask`). The effect receipt becomes `unknown` (a reported
/// failure never proves the effect did not happen). The report, effect
/// disposition, task and native action commit in the same fenced transaction:
///
/// * retryable + the step's retry policy allows another attempt → the task is
///   replaced by the next attempt (bound to a fresh effect id at re-dispatch);
/// * otherwise → the tree node (or a flat instance) fails;
/// * a delegation mailbox task → only the task fails and the failed outcome
///   is integrated into the parent;
/// * a terminal or paused instance → only the task fails (a late report never
///   resurrects or advances it).
///
/// Returns `false` when the caller no longer holds `claim` (nothing changed).
pub async fn fail_worker_task(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &WorkerTask,
    claim: &WorkerClaim,
    message: &str,
    retryable: bool,
) -> Result<bool, EngineError> {
    fail_worker_task_with_error(storage, instance, task, claim, message, retryable, None).await
}

pub async fn fail_worker_task_with_error(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &WorkerTask,
    claim: &WorkerClaim,
    message: &str,
    retryable: bool,
    error_code: Option<&str>,
) -> Result<bool, EngineError> {
    fail_worker_task_report_inner(
        storage, instance, task, claim, message, retryable, error_code, None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn fail_worker_task_with_report(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &WorkerTask,
    claim: &WorkerClaim,
    message: &str,
    retryable: bool,
    error_code: Option<&str>,
    report: orch8_storage::worker_report::WorkerReportSubmission,
) -> Result<bool, EngineError> {
    fail_worker_task_report_inner(
        storage,
        instance,
        task,
        claim,
        message,
        retryable,
        error_code,
        Some(report),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn fail_worker_task_report_inner(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &WorkerTask,
    claim: &WorkerClaim,
    message: &str,
    retryable: bool,
    error_code: Option<&str>,
    report: Option<orch8_storage::worker_report::WorkerReportSubmission>,
) -> Result<bool, EngineError> {
    if task.state != WorkerTaskState::Claimed
        || task.claim_epoch != claim.claim_epoch
        || task.worker_id.as_deref() != Some(claim.worker_id.as_str())
    {
        return Ok(false);
    }
    let delegation = crate::delegation::is_delegation_task(task);
    let action = if delegation
        || instance.state.is_terminal()
        || instance.state == orch8_types::instance::InstanceState::Paused
    {
        WorkerTaskResolutionAction::FailTaskOnly
    } else {
        plan_failure_action_with_error(storage, instance, task, retryable, message, error_code)
            .await?
    };
    let mut resolution = fence(
        task,
        Some(claim.worker_id.clone()),
        WorkerAttemptEventKind::Failed,
        message,
        retryable,
        action,
    );
    resolution.effect_resolution = WorkerTaskEffectResolution::Unknown;
    resolution.error_code = error_code.map(str::to_owned);
    let applied = if let Some(report) = report {
        let evidence = orch8_storage::worker_resolution::WorkerResolutionEvidence::reported(
            &resolution,
            report,
        );
        storage
            .resolve_reported_worker_task(&resolution, &evidence)
            .await?
    } else {
        storage.resolve_worker_task(&resolution).await?
    };
    if applied && delegation {
        crate::delegation::integrate_delegation_outcome(storage, task, Err(message)).await?;
    }
    Ok(applied)
}

async fn integrate_if_delegation(
    storage: &dyn StorageBackend,
    task: &WorkerTask,
    resolution: &WorkerTaskResolution,
) -> Result<(), EngineError> {
    if matches!(resolution.action, WorkerTaskResolutionAction::FailTaskOnly) {
        crate::delegation::integrate_delegation_outcome(storage, task, Err(&resolution.reason))
            .await?;
    }
    Ok(())
}

fn fence(
    task: &WorkerTask,
    expected_worker_id: Option<String>,
    event: WorkerAttemptEventKind,
    reason: &str,
    retryable: bool,
    action: WorkerTaskResolutionAction,
) -> WorkerTaskResolution {
    WorkerTaskResolution {
        task_id: task.id,
        instance_id: task.instance_id,
        expected_state: task.state,
        expected_claim_epoch: task.claim_epoch,
        expected_worker_id,
        holder_worker_id: task.worker_id.clone(),
        event,
        effect_resolution: WorkerTaskEffectResolution::Keep,
        error_code: None,
        reason: reason.to_owned(),
        retryable,
        action,
    }
}

/// Decide how a failed worker attempt advances its instance, mirroring the
/// worker-reported failure path: retry per the step's retry policy (writing
/// the `__retry__` marker `compute_attempt` needs so the next dispatch gets a
/// fresh attempt number and effect id), else fail the tree node (the
/// evaluator propagates), else fail a flat instance.
pub async fn plan_failure_action(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &WorkerTask,
    retryable: bool,
    message: &str,
) -> Result<WorkerTaskResolutionAction, EngineError> {
    plan_failure_action_with_error(storage, instance, task, retryable, message, None).await
}

async fn plan_failure_action_with_error(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &WorkerTask,
    retryable: bool,
    message: &str,
    error_code: Option<&str>,
) -> Result<WorkerTaskResolutionAction, EngineError> {
    use crate::handlers::step::{choose_retry, read_retry_counts};
    use orch8_types::sequence::{BlockDefinition, RetryJitter};

    let now = Utc::now();
    // A delegation never fails or retries its parent: the failed outcome is
    // integrated into the parent's context instead.
    if crate::delegation::is_delegation_task(task) {
        return Ok(WorkerTaskResolutionAction::FailTaskOnly);
    }
    let tree = storage.get_execution_tree(task.instance_id).await?;
    let live_node = tree
        .iter()
        .find(|node| {
            node.block_id == task.block_id
                && matches!(node.state, NodeState::Running | NodeState::Waiting)
        })
        .map(|node| node.id);
    let retry_policy = if instance.state.is_terminal() {
        None
    } else {
        storage
            .get_sequence(instance.sequence_id)
            .await?
            .and_then(|sequence| {
                match crate::evaluator::find_block(&sequence.blocks, &task.block_id) {
                    Some(BlockDefinition::Step(step)) => step.retry.clone(),
                    _ => None,
                }
            })
    };
    let details = error_code.map(|code| serde_json::json!({ "error_code": code }));
    let mut counts = read_retry_counts(
        storage,
        task.instance_id,
        &task.block_id,
        retry_policy.as_ref(),
    )
    .await?;
    let next_attempt = task.attempt.checked_add(1);
    let deadline = retry_policy
        .as_ref()
        .zip(next_attempt)
        .and_then(|(policy, next_attempt)| {
            if policy.rules.is_empty() && policy.jitter == RetryJitter::Legacy {
                return (retryable && u32::from(next_attempt) < policy.max_attempts).then_some(now);
            }
            if !retryable && policy.rules.is_empty() {
                return None;
            }
            choose_retry(
                policy,
                u32::from(task.attempt),
                message,
                details.as_ref(),
                &instance.context,
                now,
                &mut counts,
            )
            .map(|(_, deadline)| deadline)
        });
    if let Some((next_attempt, fire_at)) = next_attempt.zip(deadline) {
        let mut marker_output = serde_json::json!({"_retry_marker": true, "error": orch8_storage::worker_resolution::diagnostic_reason(message)});
        if let Some(error_code) = error_code {
            marker_output["error_code"] = serde_json::json!(error_code);
        }
        if retry_policy
            .as_ref()
            .is_some_and(|policy| policy.jitter != RetryJitter::Legacy || !policy.rules.is_empty())
        {
            marker_output["_retry_fire_at"] = serde_json::json!(fire_at);
        }
        if !counts.is_empty() {
            marker_output["_retry_counts"] = serde_json::json!(counts);
        }
        let retry_output = resolution_marker(task, "__retry__", marker_output, now);
        return Ok(WorkerTaskResolutionAction::Retry {
            retry_task: Box::new(reserve_retry_task(task, next_attempt, now)),
            retry_output: Some(retry_output),
            node_id: live_node,
            fire_at,
        });
    }
    if tree.is_empty() {
        Ok(WorkerTaskResolutionAction::FailInstance)
    } else {
        let failure_output = live_node.and(error_code).map(|code| {
            let output = serde_json::json!({
                "__error__": true,
                "error": orch8_storage::worker_resolution::diagnostic_reason(message),
                "error_code": code,
            });
            resolution_marker(task, "__error__", output, now)
        });
        Ok(WorkerTaskResolutionAction::FailNode {
            failure_output,
            node_id: live_node,
            fire_at: now,
        })
    }
}

fn resolution_marker(
    task: &WorkerTask,
    reference: &str,
    output: serde_json::Value,
    now: chrono::DateTime<Utc>,
) -> Box<orch8_types::output::BlockOutput> {
    let output_size = serde_json::to_vec(&output)
        .map_or(0, |bytes| u32::try_from(bytes.len()).unwrap_or(u32::MAX));
    Box::new(orch8_types::output::BlockOutput {
        id: uuid::Uuid::now_v7(),
        instance_id: task.instance_id,
        block_id: task.block_id.clone(),
        output,
        output_ref: Some(reference.into()),
        output_size,
        attempt: task.attempt,
        created_at: now,
    })
}

fn reserve_retry_task(
    task: &WorkerTask,
    next_attempt: u16,
    now: chrono::DateTime<Utc>,
) -> WorkerTask {
    WorkerTask {
        id: uuid::Uuid::now_v7(),
        attempt: next_attempt,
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
        // The re-dispatch of the next attempt creates that attempt's
        // receipt and binds its id/epoch onto this pending row; storage
        // keeps the row unclaimable (`awaiting_dispatch`) until then.
        effect_id: None,
        continuity_epoch: None,
        lease_secs: None,
        claimed_runtime_kind: None,
        ..task.clone()
    }
}

/// Apply the original accepted failure independently of worker retries and hot history.
pub async fn recover_worker_failure(
    storage: &dyn StorageBackend,
    tenant: &orch8_types::ids::TenantId,
    id: uuid::Uuid,
) -> Result<orch8_storage::worker_resolution_application::WorkerResolutionApplication, EngineError>
{
    use orch8_storage::worker_resolution_application::{
        WorkerResolutionApplication as A, WorkerResolutionIntegration,
    };
    let Some(report) = storage
        .get_worker_resolution_outcome_by_id(tenant, id)
        .await?
    else {
        return Ok(A::ReconciliationRequired);
    };
    let Some(instance) = storage.get_instance(report.instance_id).await? else {
        return Ok(A::Deferred);
    };
    let Some(source) = report.invocation.as_ref() else {
        return Ok(A::ReconciliationRequired);
    };
    if instance.state.is_terminal()
        || instance.state == orch8_types::instance::InstanceState::Running
    {
        return Ok(A::Deferred);
    }
    if instance.tenant_id != *tenant
        || instance.sequence_id != source.sequence_id
        || instance.context.runtime.run_id != source.run_id
        || instance.context.runtime.dry_run != source.dry_run
    {
        return Ok(A::ReconciliationRequired);
    }
    if source.handler_name == crate::delegation::DELEGATION_HANDLER
        || matches!(
            source.target,
            orch8_storage::worker_invocation::WorkerInvocationTarget::Unbound { .. }
        )
    {
        return Ok(A::ReconciliationRequired);
    }
    let shell = WorkerResolutionIntegration::retry_source(&report)?;
    let message = report.reason.as_str().ok_or_else(|| {
        orch8_types::error::StorageError::Constraint("invalid retained failure reason".into())
    })?;
    let action = plan_failure_action_with_error(
        storage,
        &instance,
        &shell,
        report.retryable,
        message,
        report.error_code.as_deref(),
    )
    .await?;
    let plan = WorkerResolutionIntegration::new(report, action)?;
    Ok(storage.apply_worker_resolution_integration(&plan).await?)
}
