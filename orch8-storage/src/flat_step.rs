//! Fused local, storage-free step execution. Sessions never hold a transaction
//! across invocation, and must be dropped before invoking storage-using code.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use orch8_types::{
    context::ExecutionContext,
    error::StorageError,
    ids::{InstanceId, TenantId},
    output::BlockOutput,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use uuid::Uuid;

#[derive(Clone, Serialize)]
pub struct FlatPrepare {
    pub operation_id: Uuid,
    pub tenant_id: TenantId,
    pub instance_id: InstanceId,
    pub claim_token: DateTime<Utc>,
    pub run_id: String,
    pub metadata: Value,
    pub sentinel: BlockOutput,
    pub now: DateTime<Utc>,
    pub event: Value,
    pub sentinel_event: Value,
}

pub enum FlatPrepared {
    Ready(Box<ExecutionContext>),
    Completed,
    Unsupported,
    Lost,
}

#[derive(Clone, Serialize)]
pub struct FlatFinish {
    pub operation_id: Uuid,
    pub prepare_operation_id: Uuid,
    pub tenant_id: TenantId,
    pub instance_id: InstanceId,
    pub claim_token: DateTime<Utc>,
    pub run_id: String,
    pub sentinel_id: Uuid,
    pub output: BlockOutput,
    /// Zero disables the instance's execution ceiling. A breached ceiling
    /// takes precedence over cooperative yielding to another ready instance.
    pub max_steps: u32,
    pub now: DateTime<Utc>,
    pub output_event: Value,
    pub context_event: Value,
    pub sentinel_removed_event: Value,
    pub yield_event: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlatFinished {
    pub total_steps: u32,
    pub yielded: bool,
    pub replayed: bool,
}

/// Opaque connection lease for trusted CPU-only handlers. The caller must not
/// call another storage method while holding it (including during preparation).
#[async_trait]
pub trait FlatRun: Send {
    async fn prepare(&mut self, command: &FlatPrepare) -> Result<FlatPrepared, StorageError>;
    async fn finish(&mut self, command: &FlatFinish) -> Result<FlatFinished, StorageError>;

    /// Decorators hash plaintext before sealing randomized payloads.
    async fn prepare_encoded(
        &mut self,
        command: &FlatPrepare,
        fingerprint: &str,
    ) -> Result<FlatPrepared, StorageError>;
    async fn finish_encoded(
        &mut self,
        command: &FlatFinish,
        fingerprint: &str,
    ) -> Result<FlatFinished, StorageError>;
}

pub(crate) fn fingerprint(phase: &str, command: &impl Serialize) -> Result<String, StorageError> {
    let mut hash = Sha256::new();
    hash.update(phase.as_bytes());
    hash.update(serde_json::to_vec(command)?);
    let mut result = String::with_capacity(64);
    for byte in hash.finalize() {
        let _ = write!(result, "{byte:02x}");
    }
    Ok(result)
}
