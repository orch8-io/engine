pub mod capabilities;
pub mod ownership_parking;
pub use capabilities::{
    ContinuityStore, CoreStorage, EvaluationStore, InvariantStore, MobileSyncStore,
    OptionalCapabilities, ResourceStore,
};
mod capsule_activation;
pub mod capsule_export;
mod child_adoption;
mod child_lookup;
mod compensation_start;
mod compensation_update;
mod current_outputs;
mod delegation_claim;
pub mod delegation_definition;
pub mod delegation_input;
pub mod delegation_publication;
mod effect_attempt;
pub mod effect_resolution;
pub mod local_migration;
pub mod worker_admission;
pub mod worker_callback;
pub mod worker_claim;
pub mod worker_inventory;
pub mod worker_invocation;
pub mod worker_outcome;
pub mod worker_reconciliation;
pub mod worker_report;
pub mod worker_resolution;
pub mod worker_resolution_application;
pub use compensation_start::CompensationStart;
mod effect_dispatch;
mod effect_receipts;
pub mod portable_effects;
pub use effect_dispatch::EffectDispatchFence;
pub use effect_receipts::{
    CompensationEffect, EffectAtMostOnceAudit, EffectDuplicateWitness, EffectLedgerStatus,
    EffectReceiptCursor, EffectReceiptPage,
};
mod mobile_access;
pub use child_adoption::ChildAdoption;
pub use mobile_access::MobileInstanceAccess;
pub mod api_key_cache;
#[cfg(feature = "artifacts-local")]
pub mod artifacts;
#[cfg(not(feature = "artifacts-local"))]
#[path = "artifacts_disabled.rs"]
pub mod artifacts;
pub mod compression;
pub mod conformance;
pub mod encrypting;
pub mod externalizing;
pub mod fencing;
pub mod flat_step;
mod instance_tx;
pub mod lifecycle;
#[cfg(feature = "postgres")]
pub mod postgres;
mod push_outbox_state;
pub mod release_activation;
pub mod release_inventory;
pub mod restore;
pub mod scheduler_wake;
pub mod sqlite;
pub mod telemetry_validation;
pub mod tenancy;
#[cfg(feature = "postgres")]
pub mod tenant_partition;
pub mod terminal_externalized;
pub mod workbench;
// Test-only infrastructure (fault injection, fixtures, backend matrix).
#[cfg(any(test, feature = "test-util"))]
pub mod testing;
#[cfg(feature = "byok")]
pub mod vault;

mod traits;
pub use traits::*;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::time::Duration;
use uuid::Uuid;

use orch8_types::audit::{AuditLogEntry, ChangeCursor};
use orch8_types::circuit_breaker::CircuitBreakerState;
use orch8_types::continuity::{
    CapsuleId, CapsuleManifest, ContinuationGrant, ContinuationGrantId, ContinuationGrantState,
    ContinuityExecution, ContinuityId, ContinuityStream, EffectId, EffectReceipt, EffectState,
    ExecutionEpoch, ExecutionHandoff, HandoffId, HandoffState, PlacementDecision,
    PlacementDecisionId, ProvenanceEntry, RuntimeCapabilities, RuntimeId, StreamFrame, StreamId,
};
use orch8_types::continuity_advanced::{
    AttentionTask, AttentionTaskId, BudgetReservation, EvaluationScore, FederationEnvelope,
    InvariantId, InvariantResult, InvariantResultId, WorkflowInvariant,
};
use orch8_types::cron::CronSchedule;
pub use orch8_types::dedupe::DedupeScope;
use orch8_types::dlq::DlqIncidentReproduction;
use orch8_types::error::StorageError;
use orch8_types::execution::{ExecutionNode, NodeState};
use orch8_types::filter::{InstanceFilter, Pagination};
use orch8_types::ids::{
    BlockId, ExecutionNodeId, InstanceId, Namespace, ResourceKey, SequenceId, TenantId,
};
use orch8_types::instance::{InstanceState, TaskInstance};
use orch8_types::output::BlockOutput;
use orch8_types::plugin::PluginDef;
use orch8_types::rate_limit::{RateLimit, RateLimitCheck};
use orch8_types::sequence::SequenceDefinition;
use orch8_types::session::Session;
use orch8_types::signal::Signal;
use orch8_types::trigger::{TriggerDef, TriggerPollState};
use orch8_types::worker::{WorkerClaim, WorkerTask, WorkerTaskAttemptEvent};

/// How long a `claim_due_cron_schedules` claim is held before the schedule
/// becomes claimable again. Advancing the fire times releases it early; the
/// lease only matters when the claimer fails or crashes mid-fire.
pub const CRON_CLAIM_LEASE_SECS: i64 = 300;

/// Latest durable schema migration compiled into this release.
pub const STORAGE_SCHEMA_VERSION: u32 = 186;

/// Keep interrupted migration uploads bounded per tenant, including encrypted framing.
const MAX_MIGRATION_STAGING_BYTES: i64 = 512 * 1024 * 1024;

/// Most `OAuth2` credentials one refresh pass lists (healthy, least-failed
/// first), so a backlog of dead credentials cannot starve the rest.
pub const CREDENTIAL_REFRESH_BATCH: u32 = 100;

/// Payload the encrypting decorator substitutes for a mobile command whose
/// stored payload cannot be decrypted, so one corrupt row is skipped by the
/// caller instead of failing the whole pending-command listing.
pub const UNREADABLE_COMMAND_PAYLOAD: &str = "{\"__orch8_unreadable_payload\":true}";

/// Parse a device-supplied status timestamp (RFC 3339) and clamp anything in
/// the future to `now`: a skewed device clock would otherwise sort its rows
/// first forever and defeat the monotonic update guard.
pub(crate) fn normalize_status_timestamp(
    raw: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<chrono::DateTime<chrono::Utc>, StorageError> {
    let parsed = chrono::DateTime::parse_from_rfc3339(raw)
        .map_err(|_| {
            StorageError::Constraint(format!("updated_at is not an RFC 3339 timestamp: {raw:?}"))
        })?
        .with_timezone(&chrono::Utc);
    Ok(parsed.min(now))
}

/// Represents a single telemetry event for batch ingestion.
#[derive(Debug, Clone)]
pub struct TelemetryEvent {
    pub event_type: String,
    pub payload: String,
    pub device_id: String,
    pub os_name: String,
    pub os_version: String,
    pub app_version: String,
    pub sdk_version: String,
    pub tenant_id: String,
    pub created_at: DateTime<Utc>,
}

/// A single usage/billing event — e.g. LLM token consumption emitted by
/// `llm_call`/`agent`. Captured in a structured form so a control plane can
/// aggregate cost without scanning every block output.
#[derive(Debug, Clone)]
pub struct UsageEvent {
    pub tenant_id: String,
    pub instance_id: Option<InstanceId>,
    pub block_id: Option<String>,
    /// Usage category, e.g. `"llm_tokens"`.
    pub kind: String,
    /// Model identifier the usage is attributed to (empty if unknown).
    pub model: String,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub created_at: DateTime<Utc>,
}

pub(crate) fn validate_usage_event(event: &UsageEvent) -> Result<(), StorageError> {
    if event.input_tokens < 0 || event.output_tokens < 0 {
        return Err(StorageError::Constraint(
            "usage token counts must be non-negative".into(),
        ));
    }
    Ok(())
}

/// Usage totals for a tenant over a window, grouped by `(kind, model)`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct UsageAggregate {
    pub kind: String,
    pub model: String,
    pub events: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
}

/// Cutoffs for [`ResourceStore::delete_expired_auxiliary`]. Each field is
/// "delete matching rows older than this"; `None` leaves that table alone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuxiliaryRetention {
    /// `worker_task_attempt_events` (append-only lease evidence, L1-02).
    pub worker_attempt_events_before: Option<DateTime<Utc>>,
    /// Consumed / expired `event_inbox` rows (L1-04). Pending rows are
    /// expired by the inbox sweep first, so they get this full window again.
    pub settled_events_before: Option<DateTime<Utc>>,
    /// `sub_tenant_executions` (quota reads only the current month, L1-15).
    pub sub_tenant_executions_before: Option<DateTime<Utc>>,
    /// `telemetry_mobile_errors` (L1-15).
    pub mobile_errors_before: Option<DateTime<Utc>>,
    /// Terminal `mobile_instance_status` rows (L1-15).
    pub mobile_terminal_status_before: Option<DateTime<Utc>>,
    /// Resolved / expired `mobile_approval_requests` (L1-15).
    pub mobile_settled_approvals_before: Option<DateTime<Utc>>,
    /// `cluster_nodes` stopped and silent since before this (L1-16). A node
    /// that is still heartbeating is never removed.
    pub stopped_nodes_before: Option<DateTime<Utc>>,
    /// `worker_registrations` not seen since before this (L1-14). Live
    /// workers re-register on their next poll.
    pub worker_registrations_before: Option<DateTime<Utc>>,
}

/// Result of an instance lease heartbeat
/// ([`InstanceStore::heartbeat_instance`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum InstanceLease {
    /// The row still carries the caller's claim token.
    Held,
    /// The claim was reset by the reaper, replaced by another claim, or the
    /// instance no longer exists. The caller no longer owns the instance.
    Lost,
}

/// Outcome of a dedupe insert attempt for `emit_event`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmitDedupeOutcome {
    /// First call for (parent, key) -- caller proceeds with `candidate_child`.
    Inserted,
    /// Key already used; caller should reuse the existing child instance ID.
    AlreadyExists(orch8_types::ids::InstanceId),
}
