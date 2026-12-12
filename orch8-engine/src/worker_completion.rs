//! Transport-independent worker outcome admission, acceptance and integration.
//!
//! Callers authenticate the reporter and enforce session/device bindings before
//! entering this module. Durable storage operations remain the authority for
//! acceptance and lease/continuity fencing; snapshot checks only improve errors.
use orch8_storage::StorageBackend;
use orch8_types::context::ContextTooLarge;
use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;
use orch8_types::instance::TaskInstance;
use orch8_types::step_log::StepLogEntry;
use orch8_types::worker::{
    WorkerAttemptEventKind, WorkerClaim, WorkerTask, WorkerTaskAttemptEvent, WorkerTaskState,
};
use serde_json::Value;
use uuid::Uuid;

use crate::circuit_breaker::{CircuitBreakerRegistry, is_breaker_tracked};
use crate::error::EngineError;
use crate::provenance::ProvenanceSigner;

pub const DEFAULT_BROWSER_OUTPUT_MAX_BYTES: usize = 1024 * 1024;

/// Services and admission limits shared by every worker transport.
pub struct WorkerCompletionServices<'a> {
    pub storage: &'a dyn StorageBackend,
    pub max_context_bytes: u32,
    pub browser_output_max_bytes: usize,
    pub circuit_breakers: Option<&'a CircuitBreakerRegistry>,
    pub provenance_signer: Option<ProvenanceSigner<'a>>,
}

impl<'a> WorkerCompletionServices<'a> {
    pub fn new(storage: &'a dyn StorageBackend) -> Self {
        Self {
            storage,
            max_context_bytes: orch8_types::context::DEFAULT_MAX_CONTEXT_BYTES,
            browser_output_max_bytes: DEFAULT_BROWSER_OUTPUT_MAX_BYTES,
            circuit_breakers: None,
            provenance_signer: None,
        }
    }
}

/// Authenticated scope. `None` is reserved for transports admitting root access.
pub struct WorkerReport<'a> {
    pub tenant: Option<&'a TenantId>,
    pub task_id: Uuid,
    pub claim: &'a WorkerClaim,
}

pub struct CompleteCommand<'a> {
    pub report: WorkerReport<'a>,
    /// Decoded by the transport. Hold a decoding error until after receipt lookup:
    /// a retained success acknowledges the original result even on a bad resend.
    pub output: Result<Value, String>,
    pub logs: &'a [StepLogEntry],
    pub bound_browser: bool,
    pub traceparent: Option<&'a str>,
}

pub struct FailCommand<'a> {
    pub report: WorkerReport<'a>,
    pub message: &'a str,
    pub retryable: bool,
    pub error_code: Option<&'a str>,
    pub logs: &'a [StepLogEntry],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerReportOutcome {
    Accepted,
    Replayed,
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerCommandError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error("{0}")]
    NotFound(String),
    #[error("worker task lease changed")]
    LeaseChanged,
    #[error("worker task ownership changed (continuity handoff); the lease is stale")]
    OwnershipChanged,
    #[error("{0}")]
    InvalidArgument(String),
    #[error(transparent)]
    ContextTooLarge(#[from] ContextTooLarge),
    #[error("browser step output is {actual} bytes; the maximum is {max}")]
    BrowserOutputTooLarge { actual: usize, max: usize },
}

async fn scoped_task(
    services: &WorkerCompletionServices<'_>,
    report: &WorkerReport<'_>,
) -> Result<(WorkerTask, TaskInstance), WorkerCommandError> {
    let missing = || WorkerCommandError::NotFound(format!("worker_task {}", report.task_id));
    let task = services
        .storage
        .get_worker_task(report.task_id)
        .await?
        .ok_or_else(missing)?;
    // An orphan cannot establish tenant ownership, even if its task id is known.
    let instance = services
        .storage
        .get_instance(task.instance_id)
        .await?
        .ok_or_else(missing)?;
    if report
        .tenant
        .is_some_and(|tenant| tenant != &instance.tenant_id)
    {
        return Err(missing());
    }
    Ok((task, instance))
}

fn same_lease(task: &WorkerTask, claim: &WorkerClaim) -> bool {
    task.worker_id.as_deref() == Some(claim.worker_id.as_str())
        && task.claim_epoch == claim.claim_epoch
}

async fn reject_stale(
    services: &WorkerCompletionServices<'_>,
    report: &WorkerReport<'_>,
    reason: String,
) {
    let event = WorkerTaskAttemptEvent {
        id: Uuid::now_v7(),
        task_id: report.task_id,
        claim_epoch: report.claim.claim_epoch,
        worker_id: Some(report.claim.worker_id.clone()),
        event: WorkerAttemptEventKind::StaleMutationRejected,
        reason: Some(reason),
        created_at: chrono::Utc::now(),
    };
    if let Err(error) = services
        .storage
        .record_worker_task_attempt_event(&event)
        .await
    {
        tracing::warn!(task_id = %report.task_id, %error, "failed to record stale worker mutation");
    }
}

async fn check_claim(
    services: &WorkerCompletionServices<'_>,
    report: &WorkerReport<'_>,
    task: &WorkerTask,
    instance: &TaskInstance,
    operation: &str,
) -> Result<(), WorkerCommandError> {
    if task.state != WorkerTaskState::Claimed || !same_lease(task, report.claim) {
        reject_stale(
            services,
            report,
            format!("{operation} rejected: lease changed"),
        )
        .await;
        return Err(WorkerCommandError::LeaseChanged);
    }
    if !orch8_storage::fencing::worker_task_ownership_current(
        services.storage,
        &instance.tenant_id,
        task,
    )
    .await?
    {
        reject_stale(
            services,
            report,
            format!("{operation} rejected: continuity ownership changed"),
        )
        .await;
        return Err(WorkerCommandError::OwnershipChanged);
    }
    Ok(())
}

async fn prepare_report(
    services: &WorkerCompletionServices<'_>,
    instance: &TaskInstance,
    task: &WorkerTask,
    kind: orch8_storage::worker_report::WorkerReportKind,
    logs: &[StepLogEntry],
    accounting: bool,
) -> Result<orch8_storage::worker_report::WorkerReportSubmission, WorkerCommandError> {
    let continuity = async {
        services
            .storage
            .continuity()?
            .get_continuity_execution_by_instance(&instance.tenant_id, instance.id)
            .await
    }
    .await?;
    Ok(orch8_storage::worker_report::WorkerReportSubmission::new(
        instance, task, kind, logs, accounting, continuity,
    )?)
}

/// Accept a worker result using the existing atomic effect/receipt operation,
/// then apply its durable integration. Replays never reapply supplied output or
/// append report side effects. Legacy completed rows retain their recovery path.
pub async fn complete(
    services: &WorkerCompletionServices<'_>,
    command: CompleteCommand<'_>,
) -> Result<WorkerReportOutcome, WorkerCommandError> {
    complete_inner(services, command, None).await
}

/// A callback binding is authenticated by its transport token lookup. Storage
/// still validates that exact binding atomically at acceptance.
pub async fn complete_callback(
    services: &WorkerCompletionServices<'_>,
    command: CompleteCommand<'_>,
    callback: orch8_storage::worker_callback::WorkerCallbackBinding,
) -> Result<WorkerReportOutcome, WorkerCommandError> {
    if callback.task_id != command.report.task_id
        || callback.claim != *command.report.claim
        || command
            .report
            .tenant
            .is_some_and(|tenant| tenant != &callback.tenant_id)
    {
        return Err(WorkerCommandError::LeaseChanged);
    }
    complete_inner(services, command, Some(callback)).await
}

#[allow(clippy::too_many_lines)]
async fn complete_inner(
    services: &WorkerCompletionServices<'_>,
    command: CompleteCommand<'_>,
    callback: Option<orch8_storage::worker_callback::WorkerCallbackBinding>,
) -> Result<WorkerReportOutcome, WorkerCommandError> {
    let report = &command.report;
    if let Some(receipt) = services
        .storage
        .get_worker_accepted_outcome(report.tenant, report.task_id, report.claim)
        .await?
    {
        crate::delegation::integrate_completed_worker_outcome(
            services.storage,
            &receipt.tenant_id,
            report.task_id,
            report.claim,
            services.max_context_bytes,
        )
        .await?;
        crate::scheduler_wake::notify_borrowed(services.storage);
        recover_reports(services, Some(report.task_id), 1).await?;
        return Ok(WorkerReportOutcome::Replayed);
    }
    let (task, instance) = scoped_task(services, report).await?;
    crate::trace_context::completion_span(
        report.task_id,
        task.instance_id.into_uuid(),
        command.traceparent,
    )
    .in_scope(|| tracing::info!(block_id = %task.block_id, "worker completion received"));
    let legacy_retry = task.state == WorkerTaskState::Completed && same_lease(&task, report.claim);
    if !legacy_retry {
        check_claim(services, report, &task, &instance, "complete").await?;
    }
    let output = if legacy_retry && let Some(output) = &task.output {
        output.clone()
    } else {
        command
            .output
            .map_err(WorkerCommandError::InvalidArgument)?
    };
    if !legacy_retry
        && (command.bound_browser
            || task.claimed_runtime_kind == Some(orch8_types::continuity::RuntimeKind::Browser))
    {
        let actual = serde_json::to_vec(&output)
            .map_err(|error| WorkerCommandError::InvalidArgument(error.to_string()))?
            .len();
        if actual > services.browser_output_max_bytes {
            return Err(WorkerCommandError::BrowserOutputTooLarge {
                actual,
                max: services.browser_output_max_bytes,
            });
        }
    }
    let projected = orch8_storage::worker_outcome::project_worker_completion_context(
        services.storage,
        &instance,
        &task,
        report.claim,
        &output,
    )
    .await?;
    projected.check_size(services.max_context_bytes)?;
    if !legacy_retry {
        let intent = prepare_report(
            services,
            &instance,
            &task,
            orch8_storage::worker_report::WorkerReportKind::Completed,
            command.logs,
            services.circuit_breakers.is_some() && is_breaker_tracked(&task.handler_name),
        )
        .await?;
        let completion = if let Some(callback) = callback {
            orch8_storage::worker_outcome::WorkerCompletion::for_callback(output.clone(), callback)
        } else {
            orch8_storage::worker_outcome::WorkerCompletion::new(output.clone())
        }
        .with_report(intent);
        if !services
            .storage
            .accept_reported_worker_completion(report.task_id, report.claim, &completion)
            .await?
        {
            if let Some(receipt) = services
                .storage
                .get_worker_accepted_outcome(report.tenant, report.task_id, report.claim)
                .await?
            {
                crate::scheduler_wake::notify_borrowed(services.storage);
                recover_reports(services, Some(report.task_id), 1).await?;
                crate::delegation::integrate_completed_worker_outcome(
                    services.storage,
                    &receipt.tenant_id,
                    report.task_id,
                    report.claim,
                    services.max_context_bytes,
                )
                .await?;
                return Ok(WorkerReportOutcome::Replayed);
            }
            reject_stale(
                services,
                report,
                "complete rejected: lease changed during commit".into(),
            )
            .await;
            return Err(WorkerCommandError::LeaseChanged);
        }
    }
    crate::scheduler_wake::notify_borrowed(services.storage);
    recover_reports(services, Some(report.task_id), 1).await?;
    crate::delegation::integrate_completed_worker_outcome(
        services.storage,
        &instance.tenant_id,
        report.task_id,
        report.claim,
        services.max_context_bytes,
    )
    .await?;
    Ok(if legacy_retry {
        WorkerReportOutcome::Replayed
    } else {
        WorkerReportOutcome::Accepted
    })
}

/// Apply shared error validation, retained-report replay and fenced resolution.
pub async fn fail(
    services: &WorkerCompletionServices<'_>,
    command: FailCommand<'_>,
) -> Result<WorkerReportOutcome, WorkerCommandError> {
    if command.error_code.is_some_and(|code| {
        code.is_empty() || code.len() > 256 || code.chars().any(char::is_control)
    }) {
        return Err(WorkerCommandError::InvalidArgument(
            "invalid worker error code".into(),
        ));
    }
    let report = &command.report;
    if let Some(outcome) = services
        .storage
        .get_worker_resolution_outcome(report.tenant, report.task_id, Some(report.claim))
        .await?
        && outcome.event == WorkerAttemptEventKind::Failed
    {
        crate::scheduler_wake::notify_borrowed(services.storage);
        recover_reports(services, Some(report.task_id), 1).await?;
        return Ok(WorkerReportOutcome::Replayed);
    }
    let (task, instance) = scoped_task(services, report).await?;
    if task.state == WorkerTaskState::Failed && same_lease(&task, report.claim) {
        return Ok(WorkerReportOutcome::Replayed);
    }
    check_claim(services, report, &task, &instance, "fail").await?;
    let intent = prepare_report(
        services,
        &instance,
        &task,
        orch8_storage::worker_report::WorkerReportKind::Failed,
        command.logs,
        command.retryable
            && services.circuit_breakers.is_some()
            && !crate::delegation::is_delegation_task(&task)
            && is_breaker_tracked(&task.handler_name),
    )
    .await?;
    let applied = crate::worker_lease::fail_worker_task_with_report(
        services.storage,
        &instance,
        &task,
        report.claim,
        command.message,
        command.retryable,
        command.error_code,
        intent,
    )
    .await?;
    if !applied {
        reject_stale(
            services,
            report,
            "fail rejected: lease changed during commit".into(),
        )
        .await;
        return Err(WorkerCommandError::LeaseChanged);
    }
    crate::scheduler_wake::notify_borrowed(services.storage);
    recover_reports(services, Some(report.task_id), 1).await?;
    Ok(WorkerReportOutcome::Accepted)
}

/// Drain leased report intents after acceptance and on scheduler restart/ticks.
/// Database report application and accounting have independent durable receipts.
pub async fn recover_reports(
    services: &WorkerCompletionServices<'_>,
    task: Option<Uuid>,
    limit: u32,
) -> Result<usize, WorkerCommandError> {
    let mut completed = 0;
    // Same-key accounting claims are ordered. Refill the bounded page after
    // acknowledging predecessors so one recovery pass can still drain a queue.
    while completed < limit as usize {
        let now = chrono::Utc::now();
        let remaining = limit - u32::try_from(completed).unwrap_or(limit);
        let claims = services
            .storage
            .claim_worker_reports(now, now + chrono::Duration::seconds(60), task, remaining)
            .await?;
        if claims.is_empty() {
            break;
        }
        for mut claim in claims {
            let scope = claim.report.scope().clone();
            let data = claim.report.data()?;
            if !claim.report_applied {
                let mut applied = false;
                for _ in 0..8 {
                    let (audit, provenance) =
                        prepare_report_provenance(services, &claim, &data).await?;
                    let application = orch8_storage::worker_report::WorkerReportApplication {
                        claim: claim.clone(),
                        logs: data.logs.clone(),
                        audit,
                        provenance,
                    };
                    if services.storage.apply_worker_report(&application).await? {
                        applied = true;
                        break;
                    }
                }
                if !applied {
                    return Err(StorageError::Conflict(
                        "worker report lease or provenance head changed".into(),
                    )
                    .into());
                }
                claim.report_applied = true;
            }
            if scope.accounting_required {
                if let Some(registry) = services.circuit_breakers {
                    if !registry
                        .worker_report_event(services.storage, &claim)
                        .await?
                    {
                        return Err(WorkerCommandError::LeaseChanged);
                    }
                    claim.breaker_applied = true;
                } else if !claim.breaker_applied {
                    return Err(StorageError::Unsupported(
                        "worker report requires breaker services".into(),
                    )
                    .into());
                }
            }
            if !services.storage.ack_worker_report(&claim).await? {
                return Err(StorageError::Conflict(format!(
                    "worker report {} acknowledgement lease changed",
                    scope.id
                ))
                .into());
            }
            if let Some(registry) = services.circuit_breakers {
                registry.forget_worker_report(scope.id);
            }
            completed += 1;
        }
    }
    if completed > 0 {
        crate::scheduler_wake::notify_borrowed(services.storage);
    }
    Ok(completed)
}

async fn prepare_report_provenance(
    services: &WorkerCompletionServices<'_>,
    claim: &orch8_storage::worker_report::WorkerReportClaim,
    data: &orch8_storage::worker_report::WorkerReportData,
) -> Result<
    (
        Option<orch8_types::audit::AuditLogEntry>,
        Option<orch8_types::continuity::ProvenanceEntry>,
    ),
    WorkerCommandError,
> {
    let scope = claim.report.scope();
    let Some(kind) = data
        .runtime_kind
        .filter(|_| scope.kind == orch8_storage::worker_report::WorkerReportKind::Completed)
    else {
        return Ok((None, None));
    };
    let accepted = services
        .storage
        .get_worker_accepted_outcome(Some(&scope.tenant), scope.task, &scope.claim)
        .await?
        .ok_or_else(|| StorageError::Conflict("worker report lost its accepted result".into()))?;
    let encoded = serde_json::to_vec(&accepted.output).map_err(StorageError::Serialization)?;
    let details = serde_json::json!({"task_id":scope.task,"runtime_kind":kind,"runtime_id":scope.claim.worker_id,"claim_epoch":scope.claim.claim_epoch,"effect_id":scope.effect,"output_sha256":crate::dataflow::hex_sha256(&encoded),"output_bytes":encoded.len(),"untrusted_page_data":kind==orch8_types::continuity::RuntimeKind::Browser});
    let audit = orch8_types::audit::AuditLogEntry {
        id: scope.id,
        instance_id: scope.instance,
        tenant_id: scope.tenant.clone(),
        event_type: crate::provenance::WORKER_OUTPUT_PROVENANCE_EVENT.into(),
        from_state: None,
        to_state: None,
        block_id: Some(scope.block.as_str().into()),
        details: details.clone(),
        created_at: scope.created_at,
    };
    let provenance = if let Some(execution) = &data.continuity {
        let previous = async {
            services
                .storage
                .continuity()?
                .get_provenance_head(&scope.tenant, execution.continuity_id)
                .await
        }
        .await?
        .map(|entry| entry.entry_sha256);
        let mut entry = crate::continuity::build_provenance_entry_with_summary(
            execution,
            crate::provenance::REMOTE_STEP_OUTPUT_KIND,
            Some(format!(
                "step {} output from {} runtime {}",
                scope.block,
                kind.as_str(),
                scope.claim.worker_id
            )),
            crate::dataflow::hex_sha256(details.to_string().as_bytes()),
            previous,
            chrono::Utc::now(),
        );
        entry.id = scope.id;
        if let Some(signer) = services.provenance_signer {
            entry = crate::continuity::sign_provenance_entry(
                entry,
                signer.key_id.to_owned(),
                signer.signing_key,
            );
        }
        Some(entry)
    } else {
        None
    };
    Ok((Some(audit), provenance))
}

#[cfg(test)]
mod tests;
