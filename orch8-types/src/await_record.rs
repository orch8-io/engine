//! Durable human-input identity. Routing fields contain no answer payload.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ids::{BlockId, InstanceId, TenantId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AwaitKind {
    HumanInput,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AwaitStatus {
    Pending,
    Resolved,
    TimedOut,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwaitRecord {
    pub id: Uuid,
    pub tenant_id: TenantId,
    pub instance_id: InstanceId,
    pub run_id: String,
    pub block_id: BlockId,
    /// Captured step/node activation, independent of later scheduler claims.
    pub activation_id: String,
    pub generation: u64,
    pub kind: AwaitKind,
    pub status: AwaitStatus,
    pub registered_at: DateTime<Utc>,
    pub deadline_at: Option<DateTime<Utc>>,
    pub resolved_at: Option<DateTime<Utc>>,
    pub signal_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AwaitMutation {
    Register(AwaitRecord),
    Resolve {
        id: Uuid,
        generation: u64,
        status: AwaitStatus,
        signal_id: Option<Uuid>,
        resolved_at: DateTime<Utc>,
    },
}
