//! Durable timer routing metadata. No workflow inputs or output payloads live here.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    ids::{BlockId, ExecutionNodeId, InstanceId},
    instance::TaskInstance,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlineKind {
    Sla,
    HumanInput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadlineRegistration {
    /// Distinguishes loop activations and later runs of the same block.
    pub activation_id: String,
    pub run_id: Option<String>,
    pub block_id: BlockId,
    pub node_id: Option<ExecutionNodeId>,
    pub kind: DeadlineKind,
    pub due_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadlineCursor {
    pub due_at: DateTime<Utc>,
    pub instance_id: InstanceId,
}

#[derive(Debug, Clone)]
pub struct DueDeadline {
    pub cursor: DeadlineCursor,
    pub instance: TaskInstance,
}
