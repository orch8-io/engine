//! Bounded commands over one instance snapshot and its committed event stream.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    context::ExecutionContext,
    ids::{BlockId, InstanceId, TenantId},
    instance::InstanceState,
    output::BlockOutput,
    signal::Signal,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TxExpectation {
    State(InstanceState),
    Run {
        state: InstanceState,
        run_id: Option<String>,
    },
    NotTerminal,
    Version(u64),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum InstanceChange {
    CompleteNode(crate::ids::ExecutionNodeId),
    Await(crate::await_record::AwaitMutation),
    MergeContextData {
        key: String,
        value: serde_json::Value,
    },
    Audit(crate::audit::AuditLogEntry),
    Webhooks(Vec<crate::webhook_outbox::WebhookOutboxEntry>),
    /// Replace active timers and their indexed earliest-deadline projection.
    Deadlines(Vec<crate::deadline::DeadlineRegistration>),
    State {
        state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    },
    Context(ExecutionContext),
    Output(BlockOutput),
    /// Retry a failed run while preserving completed outputs and effect evidence.
    RetryFailed {
        run_id: Uuid,
    },
    /// Explicit operator restart: cleanup and injected signals commit with the wake.
    Resume {
        blocks: Vec<BlockId>,
        context: ExecutionContext,
        signals: Vec<Signal>,
    },
    /// Mark pending signals as delivered within the same transaction as the
    /// state transition, so a crash between them cannot cause reprocessing.
    DeliverSignals(Vec<Uuid>),
    /// Cancel all pending await records when an instance reaches a terminal state
    /// from Waiting, so stale timers do not fire after the instance is dead.
    CancelAwaits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InstanceEventKind {
    ContextChanged,
    AwaitRegistered,
    AwaitResolved,
    StateChanged,
    OutputSaved,
    OutputRemoved,
    Resumed,
    DeadlineRegistered,
    CompensationDispatched,
    TerminalPolicySettled,
    TerminalReached,
    SignalDelivered,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceTx {
    pub instance_id: InstanceId,
    pub tenant_id: TenantId,
    pub operation_id: Uuid,
    pub expect: TxExpectation,
    pub expected_updated_at: Option<DateTime<Utc>>,
    pub claim_token: Option<DateTime<Utc>>,
    pub changes: Vec<InstanceChange>,
    pub events: Vec<(InstanceEventKind, serde_json::Value)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceTxResult {
    pub version: u64,
    pub last_sequence: u64,
    pub outputs_deleted: u64,
    pub replayed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct InstanceEvent {
    pub tenant_id: TenantId,
    pub instance_id: InstanceId,
    pub sequence: u64,
    pub schema_version: u32,
    pub operation_id: Uuid,
    pub kind: InstanceEventKind,
    pub created_at: DateTime<Utc>,
    pub payload: serde_json::Value,
}
