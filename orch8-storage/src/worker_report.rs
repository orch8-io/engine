//! Durable side effects belonging to one accepted worker report.
use chrono::{DateTime, Utc};
use orch8_types::{
    audit::AuditLogEntry,
    circuit_breaker::CircuitBreakerState,
    continuity::{ContinuityExecution, ContinuityId, EffectId, ProvenanceEntry, RuntimeKind},
    error::StorageError,
    ids::{BlockId, InstanceId, TenantId},
    instance::TaskInstance,
    step_log::StepLogEntry,
    worker::{WorkerClaim, WorkerTask},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerReportKind {
    Completed,
    Failed,
}
impl WorkerReportKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerReportScope {
    pub id: Uuid,
    pub tenant: TenantId,
    pub task: Uuid,
    pub instance: InstanceId,
    pub block: BlockId,
    pub handler: String,
    pub claim: WorkerClaim,
    pub effect: Option<EffectId>,
    pub kind: WorkerReportKind,
    pub accounting_required: bool,
    pub continuity: Option<ContinuityId>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerReportData {
    pub logs: Vec<StepLogEntry>,
    pub runtime_kind: Option<RuntimeKind>,
    pub continuity: Option<ContinuityExecution>,
}

/// Routing is immutable. Sensitive log/execution data is sealed at the wrapper.
#[derive(Clone, Serialize, Deserialize)]
pub struct WorkerReportSubmission {
    pub(crate) scope: WorkerReportScope,
    pub(crate) payload: Value,
}
impl std::fmt::Debug for WorkerReportSubmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerReportSubmission")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}
impl WorkerReportSubmission {
    pub fn new(
        instance: &TaskInstance,
        task: &WorkerTask,
        kind: WorkerReportKind,
        logs: &[StepLogEntry],
        accounting_required: bool,
        continuity: Option<ContinuityExecution>,
    ) -> Result<Self, StorageError> {
        if task.instance_id != instance.id
            || continuity.as_ref().is_some_and(|owner| {
                owner.tenant_id != instance.tenant_id || owner.current_instance_id != instance.id
            })
        {
            return Err(invalid());
        }
        let claim = WorkerClaim::new(
            task.worker_id.clone().ok_or_else(invalid)?,
            task.claim_epoch,
        );
        let scope = WorkerReportScope {
            id: Uuid::now_v7(),
            tenant: instance.tenant_id.clone(),
            task: task.id,
            instance: task.instance_id,
            block: task.block_id.clone(),
            handler: task.handler_name.clone(),
            claim,
            effect: task.effect_id,
            kind,
            accounting_required,
            continuity: continuity.as_ref().map(|owner| owner.continuity_id),
            created_at: Utc::now(),
        };
        Ok(Self {
            scope,
            payload: serde_json::to_value(WorkerReportData {
                logs: logs.to_vec(),
                runtime_kind: task.claimed_runtime_kind,
                continuity,
            })?,
        })
    }
    pub fn scope(&self) -> &WorkerReportScope {
        &self.scope
    }
    pub fn data(&self) -> Result<WorkerReportData, StorageError> {
        Ok(serde_json::from_value(self.payload.clone())?)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn validate_source(
        &self,
        tenant: &TenantId,
        task: Uuid,
        instance: InstanceId,
        block: &BlockId,
        handler: &str,
        claim: &WorkerClaim,
        effect: Option<EffectId>,
        kind: WorkerReportKind,
    ) -> Result<(), StorageError> {
        let s = &self.scope;
        if &s.tenant != tenant
            || s.task != task
            || s.instance != instance
            || &s.block != block
            || s.handler != handler
            || &s.claim != claim
            || s.effect != effect
            || s.kind != kind
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct WorkerReportClaim {
    pub breaker_generation: i64,
    pub report: WorkerReportSubmission,
    pub lease_token: Uuid,
    pub lease_until: DateTime<Utc>,
    pub report_applied: bool,
    pub breaker_applied: bool,
}
#[derive(Debug, Clone)]
pub struct WorkerReportApplication {
    pub claim: WorkerReportClaim,
    pub logs: Vec<StepLogEntry>,
    pub audit: Option<AuditLogEntry>,
    pub provenance: Option<ProvenanceEntry>,
}
impl WorkerReportApplication {
    pub(crate) fn validate(&self) -> Result<(), StorageError> {
        let scope = self.claim.report.scope();
        if self.audit.as_ref().is_some_and(|entry| {
            entry.id != scope.id
                || entry.tenant_id != scope.tenant
                || entry.instance_id != scope.instance
        }) || self.provenance.as_ref().is_some_and(|entry| {
            entry.id != scope.id
                || entry.tenant_id != scope.tenant
                || Some(entry.continuity_id) != scope.continuity
        }) {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Debug, Clone)]
pub enum WorkerBreakerChange {
    Upsert(CircuitBreakerState),
    Delete { tenant: TenantId, handler: String },
}
impl WorkerBreakerChange {
    pub(crate) fn matches(&self, scope: &WorkerReportScope) -> bool {
        match self {
            Self::Upsert(state) => {
                state.tenant_id == scope.tenant && state.handler == scope.handler
            }
            Self::Delete { tenant, handler } => {
                tenant == &scope.tenant && handler == &scope.handler
            }
        }
    }
}
pub(crate) fn invalid() -> StorageError {
    StorageError::Conflict("worker report scope or lease changed".into())
}
