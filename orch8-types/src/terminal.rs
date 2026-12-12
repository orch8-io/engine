//! Durable terminal policy identity and frozen encrypted-at-rest execution view.
use crate::{
    execution::ExecutionNode,
    ids::{InstanceId, TenantId},
    instance::TaskInstance,
    output::BlockOutput,
    sequence::SequenceDefinition,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalPolicy {
    ParentWake,
    Compensation,
    Cleanup,
    Webhook,
}
impl TerminalPolicy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ParentWake => "parent_wake",
            Self::Compensation => "compensation",
            Self::Cleanup => "cleanup",
            Self::Webhook => "webhook",
        }
    }
}
/// Raw at-rest payload evidence copied in the terminal state transaction.
/// Codec bytes and sealed JSON are opened after the transaction ends.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TerminalExternalizedPayload {
    pub ref_key: String,
    pub payload: serde_json::Value,
    #[serde(default)]
    pub payload_hex: Option<String>,
    #[serde(default)]
    pub payload_bytes: Option<Vec<u8>>,
    pub compression: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TerminalSnapshot {
    /// New snapshots retain per-row evidence instead of unbounded JSON arrays.
    #[serde(default)]
    pub evidence_rows: bool,
    #[serde(default)]
    pub parent_run_id: Option<String>,
    pub instance: TaskInstance,
    pub sequence: Option<SequenceDefinition>,
    pub tree: Vec<ExecutionNode>,
    pub outputs: Vec<BlockOutput>,
    pub kv: serde_json::Value,
    #[serde(default)]
    pub externalized: Vec<TerminalExternalizedPayload>,
}
#[derive(Debug, Clone)]
pub struct TerminalClaim {
    pub tenant_id: TenantId,
    pub instance_id: InstanceId,
    /// Physical terminal mutation generation, independent of event-log sequence.
    pub transition_version: i64,
    pub policy: TerminalPolicy,
    pub token: Uuid,
    pub lease_until: DateTime<Utc>,
    pub snapshot: TerminalSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalDispatch {
    Acquired,
    Done,
    Ambiguous,
}
