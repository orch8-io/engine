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
pub mod lifecycle;
#[cfg(feature = "postgres")]
pub mod postgres;
mod push_outbox_state;
pub mod release_inventory;
pub mod restore;
pub mod sqlite;
pub mod telemetry_validation;
pub mod tenancy;
#[cfg(feature = "postgres")]
pub mod tenant_partition;
pub mod workbench;
// Test-only infrastructure (fault injection, fixtures, backend matrix).
#[cfg(any(test, feature = "test-util"))]
pub mod testing;
#[cfg(feature = "byok")]
pub mod vault;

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
pub const STORAGE_SCHEMA_VERSION: u32 = 173;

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

// ============================================================================
// Sub-trait 1: SequenceStore
// ============================================================================

/// Which tenant-level (not sub-tenant-owned) sequences an embed token admits
/// besides gallery templates, which are always listable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmbedTenantLevel {
    /// No tenant-level sequence.
    None,
    /// Every tenant-level sequence.
    All,
    /// Exactly these `(namespace, name)` pairs.
    Names(Vec<(String, String)>),
}

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait SequenceStore: Send + Sync + 'static {
    async fn create_sequence(&self, seq: &SequenceDefinition) -> Result<(), StorageError>;

    async fn get_sequence(
        &self,
        id: SequenceId,
    ) -> Result<Option<SequenceDefinition>, StorageError>;

    /// Fetch several sequences in one storage round-trip. Missing IDs are
    /// omitted from the result so callers can apply their own error policy.
    async fn get_sequences(
        &self,
        ids: &[SequenceId],
    ) -> Result<Vec<SequenceDefinition>, StorageError>;

    async fn get_sequence_by_name(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
        version: Option<i32>,
    ) -> Result<Option<SequenceDefinition>, StorageError>;

    /// List all versions of a sequence by name.
    async fn list_sequence_versions(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
    ) -> Result<Vec<SequenceDefinition>, StorageError>;

    /// List all sequences across all names/versions, optionally filtered.
    ///
    /// Returns rows ordered by (`tenant_id`, namespace, name, version DESC) so
    /// the same name's versions cluster together with the newest first.
    async fn list_sequences(
        &self,
        tenant_id: Option<&TenantId>,
        namespace: Option<&Namespace>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError>;

    /// Latest non-deprecated version of every sequence name an embed
    /// sub-tenant may see, filtered in SQL (EM-02): its own sequences, gallery
    /// templates, and the tenant-level sequences admitted by `tenant_level`.
    /// At most `limit` rows, ordered by `(namespace, name)`.
    async fn list_embed_visible_sequences(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        tenant_level: &EmbedTenantLevel,
        limit: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError>;

    /// Number of distinct `(namespace, name)` sequences owned by `sub_tenant`.
    async fn count_sub_tenant_sequence_names(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
    ) -> Result<u64, StorageError>;

    /// Mark a sequence version as deprecated.
    async fn deprecate_sequence(&self, id: SequenceId) -> Result<(), StorageError>;

    /// Update the lifecycle status of a sequence.
    async fn update_sequence_status(
        &self,
        id: SequenceId,
        status: &str,
    ) -> Result<(), StorageError> {
        let _ = (id, status);
        Ok(())
    }

    /// Delete a sequence by ID.
    async fn delete_sequence(&self, id: SequenceId) -> Result<(), StorageError>;

    /// Atomically replace a sequence: delete `old_id` and insert `new` as a
    /// single unit. Used when upserting a same-name sequence with a new
    /// definition (e.g. mobile sync) so a mid-operation failure can't leave
    /// the old row deleted with the new one never created.
    ///
    /// The default impl is a **non-atomic** delete-then-create for backends
    /// that don't override it -- overriding backends must wrap both
    /// operations in a single transaction (see `sqlite::sequences::replace`).
    async fn replace_sequence(
        &self,
        old_id: SequenceId,
        new: &SequenceDefinition,
    ) -> Result<(), StorageError> {
        self.delete_sequence(old_id).await?;
        self.create_sequence(new).await
    }

    // === Workflow releases (release control plane) ===

    /// Persist a new release (state `draft`).
    async fn create_release(
        &self,
        release: &orch8_types::release::WorkflowRelease,
    ) -> Result<(), StorageError>;

    async fn get_release(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError>;

    /// List releases, optionally filtered by tenant, newest first.
    async fn list_releases(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError>;

    async fn list_release_page(
        &self,
        _tenant: &TenantId,
        _query: &release_inventory::ReleasePageFilter,
        _limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError> {
        Err(StorageError::Unsupported(
            "release inventory pagination".into(),
        ))
    }

    /// Read the newest eligible terminal states for one release variant.
    /// The cohort, sequence and canary start time apply before the limit.
    async fn list_release_terminal_states(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        variant: orch8_types::release::ReleaseVariant,
        limit: u32,
    ) -> Result<Vec<orch8_types::instance::InstanceState>, StorageError> {
        self.list_release_terminal_runs(release, variant, limit)
            .await?
            .map(|rows| rows.into_iter().map(|(_, state)| state).collect())
            .ok_or_else(|| StorageError::Unsupported("release terminal observations".into()))
    }

    /// Return the IDs and observed states for the newest eligible runs in one cohort.
    /// Stores that only provide aggregate evidence can implement the states method.
    async fn list_release_terminal_runs(
        &self,
        _release: &orch8_types::release::WorkflowRelease,
        _variant: orch8_types::release::ReleaseVariant,
        _limit: u32,
    ) -> Result<Option<Vec<(Uuid, orch8_types::instance::InstanceState)>>, StorageError> {
        Ok(None)
    }

    /// Compare-and-swap state transition. Returns `false` when the
    /// release was not in `expected` (a concurrent writer won) — the
    /// caller must NOT treat that as success. Optionally updates
    /// `canary_percent` and `canary_started_at` in the same write.
    async fn cas_release_state(
        &self,
        id: Uuid,
        expected: orch8_types::release::ReleaseState,
        next: orch8_types::release::ReleaseState,
        canary_percent: Option<u8>,
        canary_started_at: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<bool, StorageError>;

    /// Transition the observed release only if it is unchanged and each
    /// designated executor has current candidate readiness. An empty executor
    /// list still requires the release to match. Both checks run under the
    /// same write reservation as the transition.
    async fn cas_release_state_with_executors(
        &self,
        _release: &orch8_types::release::WorkflowRelease,
        _next: orch8_types::release::ReleaseState,
        _canary_percent: Option<u8>,
        _executors: &[Uuid],
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported("checked executor rollout".into()))
    }

    /// Replace a mutable target only if the observed release still matches.
    async fn cas_release_target(
        &self,
        _release: &orch8_types::release::WorkflowRelease,
        _target: Option<&orch8_types::release::ReleaseTarget>,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported("guarded release target".into()))
    }

    /// Store the historical-validation summary on the release.
    async fn set_release_validation_summary(
        &self,
        id: Uuid,
        summary: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Append one immutable audit decision.
    async fn record_release_decision(
        &self,
        decision: &orch8_types::release::ReleaseDecision,
    ) -> Result<(), StorageError>;

    /// All decisions for a release, oldest first.
    async fn list_release_decisions(
        &self,
        release_id: Uuid,
    ) -> Result<Vec<orch8_types::release::ReleaseDecision>, StorageError>;

    /// The release currently routing traffic for a baseline sequence
    /// (state `canary` or `promoted`), if any.
    async fn find_routing_release_for_sequence(
        &self,
        baseline_sequence_id: SequenceId,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError>;

    // === Manifest advisory lock (Postgres only) ===

    /// Acquire a per-tenant advisory lock for the duration of a manifest
    /// publish, returning an RAII guard that releases it on drop.
    ///
    /// Release is intentionally not a separate caller-invoked method: the
    /// caller previously had to remember to call a matching
    /// `release_manifest_lock`, and any early return (including a panic)
    /// between acquire and that call stranded the lock/connection. The
    /// guard makes release unconditional -- it runs whether the critical
    /// section returns `Ok`, `Err`, or unwinds.
    ///
    /// Backends with nothing to release (in-memory, the default impl here)
    /// return a no-op guard. `SQLite` has a real lock to release (a row in
    /// `manifest_locks`) and returns a guard that deletes it on drop.
    async fn acquire_manifest_lock(
        &self,
        _tenant_id: &str,
    ) -> Result<ManifestLockGuard, StorageError> {
        Ok(ManifestLockGuard::noop())
    }
}

/// RAII guard returned by [`SequenceStore::acquire_manifest_lock`]. Dropping
/// it runs the backend's release logic (if any) exactly once.
///
/// Holds an optional `FnOnce` rather than a backend-specific type so every
/// implementor of the object-safe [`StorageBackend`] trait can return the
/// same concrete type regardless of what (if anything) it needs to clean up.
pub struct ManifestLockGuard {
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl ManifestLockGuard {
    /// A guard with nothing to release on drop.
    #[must_use]
    pub const fn noop() -> Self {
        Self { on_drop: None }
    }

    /// A guard that runs `f` exactly once, on drop.
    #[must_use]
    pub fn new(f: impl FnOnce() + Send + 'static) -> Self {
        Self {
            on_drop: Some(Box::new(f)),
        }
    }
}

impl Drop for ManifestLockGuard {
    fn drop(&mut self) {
        if let Some(f) = self.on_drop.take() {
            f();
        }
    }
}

// ============================================================================
// Sub-trait 2: InstanceStore
// ============================================================================

/// Result of a resource read and its running-claim check in one snapshot.
/// `Value(None)` is an authorized missing resource; `Lost` must not become a
/// cache miss or authorize dispatch. This is a Rust capability result, not wire data.
#[derive(Debug)]
pub enum ClaimedRead<T> {
    Lost,
    Value(T),
}

/// Effects of a single compare-and-set lifecycle transition.
#[derive(Clone, Copy)]
pub struct LifecycleTransition<'a> {
    pub instance_id: InstanceId,
    pub claim_token: Option<DateTime<Utc>>,
    pub from: InstanceState,
    pub to: InstanceState,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub webhooks: &'a [orch8_types::webhook_outbox::WebhookOutboxEntry],
}

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait InstanceStore: Send + Sync + 'static {
    async fn create_instance(&self, instance: &TaskInstance) -> Result<(), StorageError>;

    /// Insert a child while atomically holding its parent's original running claim.
    /// False means the claim is lost or the child does not reference this parent
    /// with the same tenant, namespace and sub-tenant. No child is inserted then.
    /// Errors roll back the insert; implementations must serialize with recovery.
    async fn create_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child: &TaskInstance,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Rebind a previous child and retry it if failed, under the parent's claim.
    /// None means claim loss. Ineligible children return Some(Ineligible) with
    /// no changes. Metadata, failed-child tree/sentinel cleanup, run reset and
    /// rescheduling commit together; errors leave both instances unchanged.
    /// Replaying a committed old-to-new binding returns the child without
    /// resetting its run again.
    async fn adopt_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child_id: InstanceId,
        expected_activation: &str,
        activation: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<crate::ChildAdoption>, StorageError>;

    /// Atomically insert an instance and its tree, outputs and payloads.
    /// True means every row committed. False means this instance id already
    /// exists and no row was changed. Any error leaves no partial instance.
    /// Implementations must serialize concurrent imports of the same id.
    async fn restore_instance_snapshot(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
    ) -> Result<bool, StorageError>;

    /// Restore an instance, checkpoint history, signal inbox, and KV state in one transaction.
    async fn restore_instance_snapshot_with_history(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
        history: &crate::restore::InstanceHistory,
    ) -> Result<bool, StorageError> {
        if history.is_empty() {
            return self.restore_instance_snapshot(snapshot).await;
        }
        Err(StorageError::Unsupported(
            "atomic instance history restore".into(),
        ))
    }

    /// Identity of the migration that imported this instance as read-only history.
    async fn read_only_history_migration(
        &self,
        _instance: InstanceId,
    ) -> Result<Option<Uuid>, StorageError> {
        Ok(None)
    }

    /// Atomically enforce a tenant active-instance ceiling and insert one row.
    /// Production backends override this with a transaction/tenant lock.
    async fn create_instance_admitted(
        &self,
        instance: &TaskInstance,
        max_active_instances: u64,
    ) -> Result<(), StorageError> {
        let active = self
            .count_instances(&InstanceFilter {
                tenant_id: Some(instance.tenant_id.clone()),
                states: Some(vec![
                    InstanceState::Scheduled,
                    InstanceState::Running,
                    InstanceState::Waiting,
                    InstanceState::Paused,
                ]),
                ..InstanceFilter::default()
            })
            .await?;
        if active >= max_active_instances {
            return Err(StorageError::QuotaExceeded(
                "active-instance entitlement exhausted".into(),
            ));
        }
        self.create_instance(instance).await
    }

    async fn create_instances_batch(&self, instances: &[TaskInstance])
    -> Result<u64, StorageError>;

    /// Atomic multi-tenant counterpart to [`Self::create_instance_admitted`].
    async fn create_instances_batch_admitted(
        &self,
        instances: &[TaskInstance],
        limits: &std::collections::HashMap<TenantId, u64>,
    ) -> Result<u64, StorageError> {
        let mut requested = std::collections::HashMap::<TenantId, u64>::new();
        for instance in instances {
            *requested.entry(instance.tenant_id.clone()).or_default() += 1;
        }
        for (tenant_id, count) in requested {
            let active = self
                .count_instances(&InstanceFilter {
                    tenant_id: Some(tenant_id.clone()),
                    states: Some(vec![
                        InstanceState::Scheduled,
                        InstanceState::Running,
                        InstanceState::Waiting,
                        InstanceState::Paused,
                    ]),
                    ..InstanceFilter::default()
                })
                .await?;
            let limit = limits.get(&tenant_id).copied().unwrap_or(0);
            if active.saturating_add(count) > limit {
                return Err(StorageError::QuotaExceeded(
                    "active-instance entitlement exhausted".into(),
                ));
            }
        }
        self.create_instances_batch(instances).await
    }

    /// Persist a new instance while externalizing large `context.data` fields.
    ///
    /// Contract mirrors [`Self::update_instance_context_externalized`]:
    /// externalized payloads and the marker-swapped instance row land in the
    /// same transaction, so partial failure can't leave dangling markers in
    /// `task_instances.context`.
    ///
    /// When `threshold_bytes == 0` this degenerates to [`Self::create_instance`].
    ///
    /// The default impl is non-atomic (save refs, then insert instance) so
    /// in-memory/test backends keep compiling. Production backends override
    /// with a single transaction.
    async fn create_instance_externalized(
        &self,
        instance: &TaskInstance,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        let mut inst_clone = instance.clone();
        crate::externalizing::escape_literals(&mut inst_clone.context.data);
        let refs = crate::externalizing::externalize_fields(
            &mut inst_clone.context.data,
            &instance.id.into_uuid().to_string(),
            threshold_bytes,
        );
        if !refs.is_empty() {
            self.batch_save_externalized_state(instance.id, &refs)
                .await?;
        }
        self.create_instance(&inst_clone).await
    }

    /// Batched counterpart of [`Self::create_instance_externalized`].
    ///
    /// Each instance's context is independently externalized (its own
    /// `ref_key` prefix uses its own `instance_id`), then all externalized
    /// payloads and all instance rows commit in a single transaction on
    /// production backends.
    async fn create_instances_batch_externalized(
        &self,
        instances: &[TaskInstance],
        threshold_bytes: u32,
    ) -> Result<u64, StorageError> {
        let mut clones: Vec<TaskInstance> = Vec::with_capacity(instances.len());
        for inst in instances {
            let mut c = inst.clone();
            crate::externalizing::escape_literals(&mut c.context.data);
            let refs = crate::externalizing::externalize_fields(
                &mut c.context.data,
                &inst.id.into_uuid().to_string(),
                threshold_bytes,
            );
            if !refs.is_empty() {
                self.batch_save_externalized_state(inst.id, &refs).await?;
            }
            clones.push(c);
        }
        self.create_instances_batch(&clones).await
    }

    /// Atomically insert instances and their already-encoded payloads.
    async fn create_prepared_instances(
        &self,
        instances: &[crate::externalizing::PreparedInstance],
    ) -> Result<u64, StorageError> {
        let _ = instances;
        Err(StorageError::Unsupported(
            "atomic prepared instance writes".into(),
        ))
    }

    /// Atomically replace a context and write its already-encoded payloads.
    async fn update_prepared_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        if payloads.is_empty() {
            return self.update_instance_context(id, context).await;
        }
        Err(StorageError::Unsupported(
            "atomic prepared context writes".into(),
        ))
    }

    /// Publish a prepared context and its new payloads only if the context
    /// revision still matches, and optionally only while a scheduler claim is held.
    async fn update_prepared_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[crate::externalizing::ExternalizedRef],
        expected_updated_at: DateTime<Utc>,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        if !payloads.is_empty() {
            return Err(StorageError::Unsupported(
                "atomic prepared context writes".into(),
            ));
        }
        if let Some(token) = claim_token {
            return Ok(self
                .update_instance_context_cas_claimed(id, context, expected_updated_at, token)
                .await?
                .unwrap_or(false));
        }
        self.update_instance_context_cas(id, context, expected_updated_at)
            .await
    }

    /// Read a target only when a durable caller in `tenant` may coordinate
    /// with it. Missing/unauthorized callers and targets return None. Enforce
    /// tenant, caller sub-tenant confinement and backend-owned scope proofs in
    /// the same storage read; namespace alone is not a scope capability.
    async fn get_instance_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        target: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError>;

    /// Read under the durable mobile owner/session proof in the same database
    /// snapshot as the row. Catalog history remains readable after a legitimate
    /// session reopen, while stale handles and foreign catalogs return None.
    /// Backends without mobile catalog persistence must refuse that descriptor;
    /// never fall back to a global by-id read. Decorators preserve decryption.
    async fn get_mobile_instance(
        &self,
        access: &MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError>;

    /// Atomically authorize and cancel mobile work, preserving an existing
    /// terminal result. Returns its final terminal state, or None for a missing,
    /// foreign or stale-execution target. Retirement must serialize with the
    /// mutation. Reading historical work does not grant permission to revive it.
    async fn cancel_mobile_instance(
        &self,
        access: &MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<InstanceState>, StorageError>;

    /// Commit a mobile waiting-step answer as one owner- and version-checked
    /// transaction: context, signal and wake state all change or none do.
    /// The signal must name the currently waiting step. Decorators encrypt both
    /// context data and signal payload before forwarding the same operation.
    async fn complete_mobile_step(
        &self,
        access: &MobileInstanceAccess,
        expected_updated_at: DateTime<Utc>,
        context: &orch8_types::context::ExecutionContext,
        signal: &Signal,
    ) -> Result<bool, StorageError>;

    async fn get_instance(&self, id: InstanceId) -> Result<Option<TaskInstance>, StorageError>;

    /// Hot path. Uses `FOR UPDATE SKIP LOCKED` on Postgres.
    /// Returns instances with `next_fire_at <= now`, ordered by priority DESC, `next_fire_at` ASC.
    /// When `max_per_tenant > 0`, applies per-tenant fairness cap (noisy-neighbor protection).
    ///
    /// Each claimed row records `now` as its claim token (`claimed_at`), and
    /// the returned instances carry it as `updated_at`. Pass that value to
    /// [`InstanceStore::heartbeat_instance`] to renew — and fence — the lease.
    async fn claim_due_instances(
        &self,
        now: DateTime<Utc>,
        limit: u32,
        max_per_tenant: u32,
    ) -> Result<Vec<TaskInstance>, StorageError>;

    /// True when runnable scheduled work exists above `priority`. Used for
    /// cooperative preemption at durable step boundaries.
    async fn has_due_higher_priority(
        &self,
        now: DateTime<Utc>,
        priority: orch8_types::instance::Priority,
    ) -> Result<bool, StorageError>;

    async fn update_instance_state(
        &self,
        id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Frozen capsule sources and permanently retired physical IDs are skipped
    /// without failing unrelated entries in this internal scheduling batch.
    async fn batch_reschedule_instances(
        &self,
        ids: &[InstanceId],
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        for &id in ids {
            self.update_instance_state(id, InstanceState::Scheduled, Some(fire_at))
                .await?;
        }
        Ok(())
    }

    /// Atomically update instance state only if the current state matches
    /// `expected_state`. Returns `true` if the row was updated, `false` if
    /// the state had already moved (concurrent writer won the race).
    ///
    /// Implementations must enforce the guard in storage. A fallback to an
    /// unconditional update would silently break scheduler race protection.
    async fn conditional_update_instance_state(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError>;

    /// Change a claimed instance only while this exact claim still owns it.
    /// The state and claim token must be checked in the same database update;
    /// a heartbeat followed by a state-only CAS leaves a reclaim race.
    async fn conditional_update_claimed_instance_state(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError>;

    /// Commit a lifecycle transition, its audit event, and its webhook rows.
    /// A stale state or claim commits none of them.
    async fn commit_lifecycle_transition(
        &self,
        transition: LifecycleTransition<'_>,
    ) -> Result<bool, StorageError>;

    /// CAS the instance state AND enqueue webhook outbox rows in one
    /// transaction, so a terminal transition can never commit without its
    /// webhook events being durably queued (a crash between the two writes
    /// would otherwise lose the event). Returns whether the CAS won.
    ///
    /// Required method (it spans `task_instances` and `webhook_outbox`, so no
    /// single-trait default exists); the encrypting wrapper passes through to
    /// its inner backend.
    async fn conditional_update_instance_state_with_outbox(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError>;

    /// Claim-fenced terminal transition with webhook rows in one transaction.
    async fn conditional_update_claimed_instance_state_with_outbox(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError>;

    /// Reset the per-run bookkeeping in `context.runtime` for a NEW run:
    /// regenerate `run_id`, zero `total_steps_executed`, and clear
    /// `current_step` / `current_step_started_at` / `started_at` (the start
    /// timestamp is re-stamped on the next claim). Called by retry /
    /// resume-from-block / DLQ-retry so a resurrected instance does not
    /// phantom-re-fail against `max_steps_per_instance` and its webhooks
    /// carry a fresh run identity.
    ///
    /// The default is a read-modify-write fallback for in-memory / test
    /// backends; SQL backends override with a targeted `json_set` /
    /// `jsonb_set` UPDATE (same style as [`Self::increment_total_steps`]).
    async fn reset_instance_run(&self, id: InstanceId, run_id: &str) -> Result<(), StorageError> {
        let Some(mut inst) = self.get_instance(id).await? else {
            return Ok(());
        };
        inst.context.runtime.run_id = Some(run_id.to_string());
        inst.context.runtime.total_steps_executed = 0;
        inst.context.runtime.current_step = None;
        inst.context.runtime.current_step_started_at = None;
        inst.context.runtime.started_at = None;
        self.update_instance_context(id, &inst.context).await
    }

    async fn update_instance_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
    ) -> Result<(), StorageError>;

    /// CAS variant: update context only if `updated_at` still matches the
    /// expected timestamp. Returns `true` if the write landed, `false` if
    /// contention was detected (caller should re-read and retry).
    async fn update_instance_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        _expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        self.update_instance_context(id, context).await?;
        Ok(true)
    }

    /// Context CAS under the original running claim. None means ownership
    /// was lost; Some(false) is ordinary context contention and may be retried.
    async fn update_instance_context_cas_claimed(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<bool>, StorageError>;

    /// Merge context data only while the original running claim is held.
    async fn merge_context_data_claimed(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Ensure `runtime.run_id` and `runtime.started_at` are set, keeping
    /// whichever value is already stored for each (first writer wins per
    /// field). Stamps a fresh run identity on the first execution of a run
    /// without clobbering the `run_id` a retry/resume already regenerated,
    /// and avoids the full context clone + deserialization that
    /// `update_instance_context` incurs.
    async fn ensure_instance_run_started(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        // Default impl for test/memory backends: fall back to the full-path.
        let mut inst = self
            .get_instance(id)
            .await?
            .ok_or_else(|| StorageError::Query(format!("instance not found: {id}")))?;
        inst.context
            .runtime
            .run_id
            .get_or_insert_with(|| run_id.to_string());
        inst.context.runtime.started_at.get_or_insert(started_at);
        self.update_instance_context(id, &inst.context).await
    }

    /// Initialize run identity only while the original running claim is held.
    /// False means ownership loss, with no context or timestamp changes.
    /// Existing run fields keep their first-writer-wins semantics.
    async fn ensure_instance_run_started_claimed(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Update only the `runtime.current_step_started_at` field for an instance.
    /// Used to record when the current step began so per-step deadlines and
    /// `wait_for_input` timeouts are measured from step start rather than
    /// workflow start.
    async fn update_instance_current_step_started_at(
        &self,
        id: InstanceId,
        ts: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let mut inst = self
            .get_instance(id)
            .await?
            .ok_or_else(|| StorageError::Query(format!("instance not found: {id}")))?;
        inst.context.runtime.current_step_started_at = Some(ts);
        self.update_instance_context(id, &inst.context).await
    }

    /// Atomically increment `context.runtime.total_steps_executed` and return
    /// the new value.
    ///
    /// Avoids the read + full-context rewrite the scheduler otherwise performs
    /// per completed step, and — critically — touches only the counter path, so
    /// concurrent `context.data` mutations made *during* step execution (e.g.
    /// `merge_context_data`) are not clobbered. Returns `0` when the instance no
    /// longer exists. The default is a read-modify-write fallback for in-memory
    /// / test backends; SQL backends override it with a single targeted
    /// `json_set` / `jsonb_set` UPDATE.
    async fn increment_total_steps(&self, id: InstanceId) -> Result<u32, StorageError> {
        let Some(mut inst) = self.get_instance(id).await? else {
            return Ok(0);
        };
        inst.context.runtime.total_steps_executed =
            inst.context.runtime.total_steps_executed.saturating_add(1);
        let new_total = inst.context.runtime.total_steps_executed;
        self.update_instance_context(id, &inst.context).await?;
        Ok(new_total)
    }

    /// Persist `context` with top-level `data` fields >= `threshold_bytes`
    /// swapped for externalization markers. The payloads are written to
    /// `externalized_state` and the mutated context lands in
    /// `task_instances.context` **in the same transaction** so partial
    /// failure can't leave dangling markers.
    ///
    /// When `threshold_bytes == 0` this is equivalent to
    /// [`Self::update_instance_context`] -- no field is ever large enough to
    /// externalize. The scheduler uses this hook to enforce
    /// [`crate::externalizing`] semantics under the configured
    /// `ExternalizationMode`.
    ///
    /// The default impl is non-atomic (save refs, then update context) to
    /// keep test/memory backends compiling. Production backends
    /// (Postgres/SQLite) override this with a single transaction.
    async fn update_instance_context_externalized(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        let mut ctx_clone = context.clone();
        let refs = crate::externalizing::externalize_fields(
            &mut ctx_clone.data,
            &id.to_string(),
            threshold_bytes,
        );
        if !refs.is_empty() {
            self.batch_save_externalized_state(id, &refs).await?;
        }
        self.update_instance_context(id, &ctx_clone).await
    }

    /// Hot migration: rebind an instance to a different sequence version.
    async fn update_instance_sequence(
        &self,
        id: InstanceId,
        new_sequence_id: SequenceId,
    ) -> Result<(), StorageError>;

    /// Merge a key-value pair into context->'data' (JSONB merge).
    async fn merge_context_data(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Shallow-merge `patch` into the instance's `metadata` JSON object.
    ///
    /// Existing keys not present in `patch` are preserved; keys present in
    /// `patch` overwrite. Used by the scheduler's budget enforcement to record
    /// `paused_reason` / `budget_breach` without clobbering caller-supplied
    /// metadata.
    ///
    /// Every backend MUST implement this -- there is deliberately no default
    /// impl so a missing implementation fails at compile time rather than
    /// silently dropping the patch (same convention as
    /// [`Self::record_or_get_emit_dedupe`]).
    async fn merge_instance_metadata(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Merge metadata only while this exact running claim is held.
    async fn merge_instance_metadata_claimed(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn list_instances(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<TaskInstance>, StorageError>;

    /// Keyset-paginated listing ordered by `id` descending (instance ids are
    /// `UUIDv7`, so this is newest-first by creation time). When `before` is
    /// set only instances with `id < before` are returned, which makes the
    /// last id of one page the cursor for the next. `limit` is capped at
    /// 1000. Unlike [`Self::list_instances`], concurrent inserts/updates never
    /// shift rows between pages.
    async fn list_instances_keyset(
        &self,
        filter: &InstanceFilter,
        before: Option<InstanceId>,
        limit: u32,
    ) -> Result<Vec<TaskInstance>, StorageError>;

    /// List instances currently in the Waiting state together with their execution trees.
    /// Only instances matching `filter.tenant_id` / `filter.namespace` are returned.
    /// Ignores `filter.states` -- this method always filters to Waiting.
    async fn list_waiting_with_trees(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<(TaskInstance, Vec<ExecutionNode>)>, StorageError>;

    async fn count_instances(&self, filter: &InstanceFilter) -> Result<u64, StorageError>;

    /// True when at least one instance is in `state`. An `EXISTS` probe —
    /// unlike `count_instances(..) > 0` it does not visit every matching row
    /// (L4-16: the embedded drain loop asked this after every tick).
    async fn any_instance_in_state(&self, state: InstanceState) -> Result<bool, StorageError> {
        self.count_instances(&InstanceFilter {
            states: Some(vec![state]),
            ..InstanceFilter::default()
        })
        .await
        .map(|n| n > 0)
    }

    async fn bulk_update_state(
        &self,
        filter: &InstanceFilter,
        new_state: InstanceState,
    ) -> Result<u64, StorageError>;

    /// Shift `next_fire_at` by `offset_secs` for scheduled instances matching the filter.
    async fn bulk_reschedule(
        &self,
        filter: &InstanceFilter,
        offset_secs: i64,
    ) -> Result<u64, StorageError>;

    // === Idempotency ===

    /// Find an instance by tenant + idempotency key.
    async fn find_by_idempotency_key(
        &self,
        tenant_id: &TenantId,
        idempotency_key: &str,
    ) -> Result<Option<TaskInstance>, StorageError>;

    // === Concurrency ===

    /// Count running instances of `tenant_id` with the given concurrency key.
    /// Concurrency keys are tenant-scoped: two tenants using the same key
    /// string never share slots.
    ///
    /// Default delegates to [`Self::count_running_by_concurrency_keys`].
    async fn count_running_by_concurrency_key(
        &self,
        tenant_id: &str,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        let mut map = self
            .count_running_by_concurrency_keys(&[(tenant_id, concurrency_key)])
            .await?;
        Ok(map
            .remove(&(tenant_id.to_owned(), concurrency_key.to_owned()))
            .unwrap_or(0))
    }

    /// Batch count running instances for multiple `(tenant_id,
    /// concurrency_key)` pairs. Returns a map from pair to count; pairs with
    /// no running instance are absent.
    async fn count_running_by_concurrency_keys(
        &self,
        keys: &[(&str, &str)],
    ) -> Result<HashMap<(String, String), i64>, StorageError>;

    /// Returns the 1-based position of an instance among running instances
    /// of the same tenant with the same concurrency key, ordered by ID.
    /// Used to deterministically pick which instances proceed vs. defer.
    async fn concurrency_position(
        &self,
        instance_id: InstanceId,
        concurrency_key: &str,
    ) -> Result<i64, StorageError>;

    // === Recovery ===

    /// Find all instances that were `Running` when the engine crashed
    /// and reset them to `Scheduled` for re-execution.
    ///
    /// `Waiting` instances are deliberately out of scope: they never
    /// heartbeat, so a lease-age sweep recycles every parked gate on each
    /// pass. Their liveness is owned by the deadline/timeout sweep.
    async fn recover_stale_instances(&self, stale_threshold: Duration)
    -> Result<u64, StorageError>;

    /// Renew a `Running`/`Waiting` instance's lease by touching `updated_at`.
    ///
    /// Called periodically by the scheduler while a step is genuinely
    /// in-flight (C-1): without it, [`InstanceStore::recover_stale_instances`]
    /// cannot distinguish a step that is still legitimately executing from
    /// one whose worker died, and would reclaim (and re-dispatch) a slow but
    /// healthy step out from under itself once it outlives the stale
    /// threshold. A no-op if the instance has already left `Running`/
    /// `Waiting` (e.g. it just completed) — this is a best-effort lease
    /// renewal, not a state transition.
    ///
    /// `claimed_at` is the claim token returned by
    /// [`InstanceStore::claim_due_instances`] (the claimed instance's
    /// `updated_at`). The renewal only applies while the row still carries
    /// that token: once the stale-instance reaper has reset the row, or
    /// another claim has replaced the token, this returns
    /// [`InstanceLease::Lost`] and the caller must stop executing the
    /// instance (L6-01: two nodes running the same instance after a stall).
    async fn heartbeat_instance(
        &self,
        instance_id: InstanceId,
        claimed_at: DateTime<Utc>,
    ) -> Result<InstanceLease, StorageError>;

    /// Verify native callback entry against the exact running claim and tenant.
    /// Unlike heartbeat, completed/waiting rows with a retained token are denied.
    /// Backends must also apply any durable execution-owner/epoch fences.
    /// This read is an entry preflight; writes still require claim-bound methods.
    async fn verify_instance_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    // === Sub-Sequences ===

    /// Get child instances of a parent.
    async fn get_child_instances(
        &self,
        parent_instance_id: InstanceId,
    ) -> Result<Vec<TaskInstance>, StorageError>;

    /// Resolve the first child for an exact activation, otherwise the first
    /// legacy child whose activation key is absent and block matches. Explicit
    /// JSON null/non-string activation values are not legacy. Native backends
    /// use indexed reads; custom backends retain the existing child ordering.
    async fn get_child_for_activation(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let children = self.get_child_instances(parent_instance_id).await?;
        let exact = children.iter().position(|child| {
            child
                .metadata
                .get("_parent_activation")
                .and_then(serde_json::Value::as_str)
                == Some(activation)
        });
        let index = exact.or_else(|| {
            children.iter().position(|child| {
                child.metadata.get("_parent_activation").is_none()
                    && child
                        .metadata
                        .get("_parent_block_id")
                        .and_then(serde_json::Value::as_str)
                        == Some(block_id)
            })
        });
        Ok(index.and_then(|index| children.into_iter().nth(index)))
    }

    /// Newest eligible child for an earlier run of this block and enclosing
    /// loop/for-each activation suffix (everything after the first slash, or
    /// empty for a top-level activation). Cancelled children, any present
    /// `_superseded` key, and absent/non-string activation keys are excluded.
    /// This read does not authorize adoption: the claimed write must recheck it.
    /// Custom backends preserve their existing reverse child order by default.
    async fn get_child_for_adoption(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation_suffix: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        Ok(self
            .get_child_instances(parent_instance_id)
            .await?
            .into_iter()
            .rev()
            .find(|child| {
                child
                    .metadata
                    .get("_parent_block_id")
                    .and_then(serde_json::Value::as_str)
                    == Some(block_id)
                    && child
                        .metadata
                        .get("_parent_activation")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|value| {
                            value.split_once('/').map_or("", |(_, suffix)| suffix)
                                == activation_suffix
                        })
                    && child.state != InstanceState::Cancelled
                    && child.metadata.get("_superseded").is_none()
            }))
    }

    /// Ids of live (`scheduled`/`running`/`waiting`/`paused`) instances whose
    /// parent is already `failed` or `cancelled` (L3-07). Such a child can
    /// never be observed by its parent again; the engine cancels it. Capped
    /// at `limit` per call; the set shrinks as the engine drains it.
    async fn list_orphaned_children(&self, limit: u32) -> Result<Vec<InstanceId>, StorageError>;

    // === Dynamic Step Injection ===

    /// Append blocks to a running instance's sequence (stored as instance-level overrides).
    async fn inject_blocks(
        &self,
        instance_id: InstanceId,
        blocks_json: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Atomically merge new blocks into an instance's existing injected-blocks
    /// array at the given position, inside a single transaction.
    ///
    /// If `position` is `None`, `new_blocks_json` replaces any prior value.
    /// [`InstanceStore::inject_blocks`] remains the append-only operation.
    /// If `position` is `Some(pos)`, the
    /// current injected blocks are read, `new_blocks_json`'s entries are
    /// inserted at `pos` (clamped to the current length), and the resulting
    /// array is written back -- all within one transaction so two concurrent
    /// calls cannot lose each other's writes.
    ///
    /// Returns the final injected-blocks array actually persisted.
    async fn inject_blocks_at_position(
        &self,
        instance_id: InstanceId,
        new_blocks_json: &serde_json::Value,
        position: Option<usize>,
    ) -> Result<serde_json::Value, StorageError>;

    /// Get injected blocks for an instance.
    async fn get_injected_blocks(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<serde_json::Value>, StorageError>;

    // === Emit Event Dedupe ===

    /// Record a dedupe key for `emit_event`. If `(scope, key)` already exists,
    /// returns the previously-recorded `child_instance_id` without modifying state.
    ///
    /// `scope` selects the dedupe namespace (see [`DedupeScope`]):
    /// per-parent (retry idempotency) or per-tenant (tenant-wide at-most-once).
    ///
    /// Atomic per row. Every backend MUST implement this -- there is deliberately
    /// no default impl so that a new backend cannot silently fall back to a
    /// broken stub at runtime (see architectural finding #8).
    ///
    /// Prefer [`InstanceStore::create_instance_with_dedupe`] in production code
    /// paths: this method only records the dedupe row, so a crash between the
    /// dedupe insert and the child `create_instance` would leave an orphan row.
    /// This primitive is retained for GC tests and tools that intentionally
    /// manipulate dedupe state without creating a child.
    async fn record_or_get_emit_dedupe(
        &self,
        scope: &DedupeScope,
        key: &str,
        candidate_child: orch8_types::ids::InstanceId,
    ) -> Result<EmitDedupeOutcome, StorageError>;

    /// Atomically record a dedupe row AND create the child `TaskInstance` in a
    /// single transaction. Closes the orphan window described in architectural
    /// finding #2: before this method existed, a crash between
    /// [`InstanceStore::record_or_get_emit_dedupe`] and
    /// [`InstanceStore::create_instance`] could leave a dedupe row pointing at
    /// a non-existent child.
    ///
    /// Semantics:
    /// - If `(scope, key)` is free: inserts the dedupe row AND the instance.
    ///   Returns `Inserted`; `instance.id` is now present in `task_instances`.
    /// - If `(scope, key)` already exists: returns `AlreadyExists(existing_id)`
    ///   without creating the instance. The caller must NOT persist `instance`.
    ///
    /// Every backend MUST implement this -- no default impl (finding #8).
    async fn create_instance_with_dedupe(
        &self,
        scope: &DedupeScope,
        key: &str,
        instance: &TaskInstance,
    ) -> Result<EmitDedupeOutcome, StorageError>;

    /// Delete up to `limit` `emit_event_dedupe` rows whose `created_at` is older
    /// than `older_than`. Returns the number of rows actually deleted.
    ///
    /// This is the GC sweeper's storage primitive for dedupe TTL (default 30d).
    /// Dedupe rows are idempotency records -- once the configured TTL has
    /// elapsed a retry of the same `(parent, key)` can safely create a fresh
    /// child, because callers should not depend on dedupe beyond the window.
    ///
    /// Limit is bounded per call so a large backlog doesn't starve writers in
    /// a single long transaction -- same convention as
    /// [`ResourceStore::delete_expired_externalized_state`].
    ///
    /// Every backend MUST implement this -- there is deliberately no default
    /// impl so a missing implementation fails at compile time rather than
    /// silently returning `Ok(0)` (see architectural finding #8).
    async fn delete_expired_emit_event_dedupe(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<u64, StorageError>;

    // The following methods are needed by the default impls above.
    // They are defined in ResourceStore but must be available here for the
    // default externalization logic. We use a helper method that sub-trait
    // impls provide.

    /// Save multiple externalized state entries. Required for default
    /// `create_instance_externalized` / `update_instance_context_externalized`.
    /// Implementors that also implement `ResourceStore` should delegate to
    /// the same underlying implementation.
    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError>;
}

// ============================================================================
// Sub-trait 3: ExecutionTreeStore
// ============================================================================

#[async_trait]
pub trait ExecutionTreeStore: Send + Sync + 'static {
    async fn create_execution_node(&self, node: &ExecutionNode) -> Result<(), StorageError>;

    async fn create_execution_nodes_batch(
        &self,
        nodes: &[ExecutionNode],
    ) -> Result<(), StorageError>;

    /// Create nodes only while this exact running claim owns the instance.
    /// Nodes naming another instance or parents outside this instance return
    /// false without writing any row. Existing identities remain constraint errors.
    async fn create_execution_nodes_batch_claimed(
        &self,
        instance_id: InstanceId,
        nodes: &[ExecutionNode],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Transition one owned batch atomically with the claim check. Missing or
    /// foreign node ids return false without changing any node or timestamp.
    async fn update_nodes_state_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Activate pending owned nodes atomically with the claim check. Already
    /// running nodes remain unchanged; a lost claim or foreign id returns false.
    async fn batch_activate_nodes_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn get_execution_tree(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<ExecutionNode>, StorageError>;

    /// Enumerate a bounded page of execution nodes in immutable ID order.
    async fn get_execution_tree_page(
        &self,
        instance_id: InstanceId,
        after: Option<ExecutionNodeId>,
        limit: u32,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        let _ = (instance_id, after, limit);
        Err(StorageError::Unsupported(
            "execution tree pagination".into(),
        ))
    }

    async fn update_node_state(
        &self,
        node_id: ExecutionNodeId,
        state: NodeState,
    ) -> Result<(), StorageError>;

    /// Change a node only while its instance is Running under this claim.
    /// Serializes with instance recovery; a lost claim or mismatched node
    /// returns false without changing the node or its timestamps.
    async fn update_node_state_claimed(
        &self,
        instance_id: InstanceId,
        node_id: ExecutionNodeId,
        state: orch8_types::execution::NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Batch-activate multiple nodes from Pending to Running in a single
    /// round-trip. Only nodes that are currently Pending are updated.
    async fn batch_activate_nodes(&self, node_ids: &[ExecutionNodeId]) -> Result<(), StorageError>;

    /// Batch transition a set of nodes to the same target state in a single
    /// round-trip. Timestamps (`started_at` / `completed_at`) are updated
    /// using the same rules as [`Self::update_node_state`].
    ///
    /// Callers: iteration-boundary reset loops in `Loop` / `ForEach` that
    /// previously issued one UPDATE per descendant. For a moderately nested
    /// subtree this cuts N round-trips to 1.
    async fn update_nodes_state(
        &self,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
    ) -> Result<(), StorageError>;

    async fn get_children(
        &self,
        parent_id: ExecutionNodeId,
    ) -> Result<Vec<ExecutionNode>, StorageError>;

    /// Delete all execution tree nodes for an instance (used by retry to
    /// force the evaluator to rebuild the tree from scratch).
    async fn delete_execution_tree(&self, instance_id: InstanceId) -> Result<(), StorageError>;
}

// ============================================================================
// Sub-trait 4: OutputStore
// ============================================================================

/// Metadata for a selected replay output, without its stored payload.
pub struct ReplayOutputKey {
    pub id: Uuid,
    pub block_id: BlockId,
    pub output_ref: Option<String>,
}

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait OutputStore: Send + Sync + 'static {
    async fn save_block_output(&self, output: &BlockOutput) -> Result<(), StorageError>;

    /// Write only while the instance is Running under `claim_token`.
    /// The ownership check and write share a transaction/row lock, so recovery
    /// cannot replace the claim between them. False means no result record was written.
    async fn save_block_output_claimed(
        &self,
        output: &BlockOutput,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Read under the exact running claim, tenant and backend owner fence in
    /// one storage snapshot. Missing values differ from claim loss. No renewal.
    async fn get_block_output_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        block_id: &BlockId,
        claim_token: DateTime<Utc>,
    ) -> Result<ClaimedRead<Option<BlockOutput>>, StorageError>;

    async fn get_block_output(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<Option<BlockOutput>, StorageError>;

    /// Latest substantive output for one attempt in the supplied tenant.
    /// Missing instances, foreign owners, and missing attempts return `None`.
    async fn get_scoped_block_output_attempt(
        &self,
        _tenant: &TenantId,
        _instance_id: InstanceId,
        _block_id: &BlockId,
        _attempt: u16,
    ) -> Result<Option<BlockOutput>, StorageError> {
        Err(StorageError::Unsupported(
            "tenant-scoped exact output lookup".into(),
        ))
    }

    /// Batch-fetch the most recent `BlockOutput` for multiple
    /// `(instance_id, block_id)` pairs.
    ///
    /// Returns a map from `(InstanceId, BlockId)` to the latest output
    /// (ordered by `created_at DESC`). Missing pairs are omitted.
    ///
    /// Performance Note: `keys` accepts `&BlockId` by reference inside the tuple
    /// to avoid expensive allocations/clones in hot paths like the scheduler loop.
    async fn get_block_outputs_batch(
        &self,
        keys: &[(InstanceId, &BlockId)],
    ) -> Result<HashMap<(InstanceId, BlockId), BlockOutput>, StorageError>;

    async fn get_all_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError>;

    /// Latest substantive output per block, ordered by `(created_at, id)`.
    /// Excludes retry/in-progress markers and interceptor/SLA metadata before
    /// selecting a winner; genuine `__error__` outputs remain visible. `SQLite`
    /// and `PostgreSQL` seek selected rows without loading historical payloads.
    /// The default preserves semantics for custom backends using full history.
    async fn get_latest_completed_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        Ok(current_outputs::from_history(
            self.get_all_outputs(instance_id).await?,
        ))
    }

    /// Final comparison output per visible block, ordered by first recording.
    /// Retry markers and private block IDs are ignored when choosing either row.
    async fn get_comparison_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        Ok(current_outputs::comparison_from_history(
            self.get_all_outputs(instance_id).await?,
        ))
    }

    /// Latest current result per block, including retry diagnostics. Excludes
    /// in-progress markers and interceptor/SLA metadata before choosing each
    /// winner. Ordered by `(created_at, id)`; the provided database backends
    /// select rows before decoding payloads. Intended for current snapshots.
    async fn get_latest_diagnostic_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        Ok(current_outputs::diagnostic_from_history(
            self.get_all_outputs(instance_id).await?,
        ))
    }

    /// Return block outputs created at or after the given timestamp
    /// (inclusive). Used by SSE streaming to avoid fetching the entire
    /// history on every poll. The bound is inclusive so outputs sharing the
    /// cursor's exact timestamp (same-millisecond batches) are never skipped;
    /// callers deduplicate boundary rows by output id.
    /// When `after` is `None`, behaves like `get_all_outputs`.
    async fn get_outputs_after_created_at(
        &self,
        instance_id: InstanceId,
        after: Option<DateTime<Utc>>,
    ) -> Result<Vec<BlockOutput>, StorageError>;

    /// Return just the block IDs that have outputs for this instance.
    /// Lighter than `get_all_outputs` -- avoids deserializing full output JSON.
    ///
    /// Internal bookkeeping rows are NOT completion evidence and are excluded:
    /// `__retry__` markers (attempt-counter bookkeeping after a retryable
    /// failure) and `__in_progress__` sentinels (crash mid-handler — the
    /// effect is unknown, so the block must stay eligible for re-execution).
    /// "Completed" must imply the handler ran to completion.
    async fn get_completed_block_ids(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockId>, StorageError>;

    /// Batch variant: fetch completed block IDs for multiple instances in one query.
    async fn get_completed_block_ids_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<BlockId>>, StorageError>;

    /// Atomic: save block output + update instance state in a single transaction.
    /// Eliminates one DB round-trip on the hot path.
    ///
    /// CAS-guarded: if the instance is terminal or paused (e.g. cancelled
    /// while the step was completing), nothing is written and
    /// [`StorageError::TerminalTarget`] is returned.
    async fn save_output_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Atomically append an output and transition its instance only if its
    /// state still equals `expected_state`. Returns false and writes nothing
    /// when another writer moved the instance. A persistence error rolls back
    /// both writes, so observers cannot see the new state without its output.
    /// Callers validate the lifecycle transition before invoking this method.
    async fn save_output_and_conditional_transition(
        &self,
        output: &BlockOutput,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError>;

    /// Atomically append an output and transition only while the instance is
    /// Running under `claim_token`. False means no writes (claim lost or state
    /// changed). Output errors roll back the state transition. The token must
    /// be the evaluation's original claim, never a refreshed instance timestamp.
    async fn save_output_and_claimed_transition(
        &self,
        output: &BlockOutput,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Atomic: save block output + overwrite instance context + update state
    /// in a single transaction.
    ///
    /// Closes the crash-safety gap in external-worker completion where the
    /// previous sequence (`update_instance_context` -> `save_output_and_transition`)
    /// could leave an instance with merged context but no state transition
    /// if the server crashed between the two calls, or -- in the reversed
    /// ordering -- could let the scheduler advance on stale context.
    ///
    /// Every backend MUST implement this -- no default impl so a missing
    /// implementation fails at compile time rather than silently falling
    /// back to the non-atomic path (same convention as
    /// [`SignalStore::enqueue_signal_if_active`]).
    ///
    /// CAS-guarded like [`OutputStore::save_output_and_transition`]: returns
    /// [`StorageError::TerminalTarget`] and writes nothing when the instance
    /// is terminal or paused.
    async fn save_output_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Atomic: save block output + mark execution node Completed + update
    /// instance state in a single transaction.
    ///
    /// Closes the race where the scheduler claims an instance between
    /// `save_output_and_transition` and `update_node_state`, observes the
    /// node still Waiting, and parks the instance back to Waiting.
    ///
    /// The instance UPDATE is guarded by a CAS: it only succeeds if the
    /// current state is NOT terminal or paused. If the instance became
    /// terminal/paused between the caller's read and this write, a
    /// [`StorageError::TerminalTarget`] is returned.
    async fn save_output_complete_node_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Atomic: save block output + mark execution node Completed + merge
    /// context + update instance state in a single transaction.
    ///
    /// Combines the crash-safety of `save_output_merge_context_and_transition`
    /// with the node-state atomicity of `save_output_complete_node_and_transition`.
    ///
    /// The instance UPDATE is guarded by a CAS (see
    /// [`Self::save_output_complete_node_and_transition`]).
    async fn save_output_complete_node_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Delete every `block_outputs` row for `(instance_id, block_id)`.
    ///
    /// Returns the number of rows actually removed.
    ///
    /// Purpose: under the write-append model (migration 027) composite blocks
    /// (`Loop`, `ForEach`) persist their iteration counter as a `BlockOutput`
    /// marker keyed by their own `block_id`. When an outer iteration boundary
    /// resets a descendant subtree back to `Pending`, the descendant's
    /// previous-iteration marker must be purged too -- otherwise the
    /// next-tick `get_block_output` would return the stale counter and the
    /// top-of-handler cap guard would immediately complete the descendant
    /// without ever running its body.
    ///
    /// Step outputs are intentionally keyed by the step's own `block_id`,
    /// so they are NOT affected when a sibling composite's marker is
    /// purged -- callers should only invoke this method against composite
    /// markers whose semantics are "internal iteration state".
    ///
    /// Every backend MUST implement this -- there is deliberately no default
    /// impl so a missing implementation fails at compile time rather than
    /// silently no-oping (same convention as
    /// [`SignalStore::enqueue_signal_if_active`] and
    /// [`InstanceStore::record_or_get_emit_dedupe`]).
    async fn delete_block_outputs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<u64, StorageError>;

    /// Batch variant of [`Self::delete_block_outputs`]. Issues a single
    /// `DELETE ... IN (...)` round-trip instead of N.
    ///
    /// Used by iteration-boundary reset in composites (`Loop` / `ForEach`) to
    /// purge every descendant composite marker in one shot.
    async fn delete_block_outputs_batch(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError>;

    /// Delete owned block outputs only under this original running claim.
    /// None means ownership was lost; Some(0) is a successful empty delete.
    async fn delete_block_outputs_batch_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError>;
    /// Delete one owned output under the original running claim. Foreign ids
    /// are never deleted. Returns false only when the claim was lost.
    async fn delete_block_output_by_id_claimed(
        &self,
        instance_id: InstanceId,
        id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Keep the newest `retain` rows per selected block, ordered by `(created_at, id)`.
    /// Zero retains all outputs. A stale running claim returns `None`.
    /// Built-in backends select and delete metadata in one statement under the claim lock.
    async fn compact_block_outputs(
        &self,
        instance_id: InstanceId,
        block_ids: &[&BlockId],
        retain: u32,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<Option<u64>, StorageError> {
        if retain == 0 || block_ids.is_empty() {
            return Ok(Some(0));
        }
        let block_ids: std::collections::HashSet<_> = block_ids.iter().copied().collect();
        let mut rows = self.get_all_outputs(instance_id).await?;
        rows.retain(|row| block_ids.contains(&row.block_id));
        rows.sort_unstable_by(|a, b| {
            a.block_id
                .cmp(&b.block_id)
                .then_with(|| (b.created_at, b.id).cmp(&(a.created_at, a.id)))
        });
        let mut deleted = 0;
        for block in rows.chunk_by(|a, b| a.block_id == b.block_id) {
            for row in block.iter().skip(retain as usize) {
                if let Some(token) = claim_token {
                    if !self
                        .delete_block_output_by_id_claimed(instance_id, row.id, token)
                        .await?
                    {
                        return Ok(None);
                    }
                } else {
                    self.delete_block_output_by_id(row.id).await?;
                }
                deleted += 1;
            }
        }
        Ok(Some(deleted))
    }

    /// Delete ALL `block_outputs` for an instance.
    async fn delete_all_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError>;

    /// Delete only sentinel `block_output` rows (`output_ref` of
    /// `'__in_progress__'` — a crash mid-step — or `'__error__'` — a
    /// permanent failure) for an instance. Used by DLQ retry to clear
    /// never-finished markers from failed steps so they re-execute, while
    /// preserving real outputs from successfully completed steps (so they
    /// are skipped on retry, preventing double execution of side-effectful
    /// handlers like email sends).
    async fn delete_sentinel_block_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError>;

    /// Delete a single `block_output` row by its primary key.
    ///
    /// Used to clean up sentinel rows after a real output has been saved:
    /// the sentinel prevents double-execution on crash recovery, but once
    /// the real output is persisted the sentinel must be removed so output
    /// counts stay correct.
    async fn delete_block_output_by_id(&self, id: Uuid) -> Result<(), StorageError>;

    /// Return one page of `block_outputs` rows for an instance in execution
    /// order (`created_at ASC`, `id ASC` tiebreak).
    ///
    /// Backs `GET /instances/{id}/timeline`: unlike [`Self::get_all_outputs`]
    /// the result is bounded, so a long-running instance with thousands of
    /// loop-iteration rows cannot blow up a single response.
    async fn get_outputs_page(
        &self,
        instance_id: InstanceId,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<BlockOutput>, StorageError>;

    /// Latest substantive replay row for each block. Return `None` when
    /// raw history exceeds the caller's bound. Metadata reads omit payloads.
    async fn get_replay_output_keys(
        &self,
        instance_id: InstanceId,
        max_history_rows: u32,
    ) -> Result<Option<Vec<ReplayOutputKey>>, StorageError> {
        let mut outputs = self.get_all_outputs(instance_id).await?;
        if outputs.len() > max_history_rows as usize {
            return Ok(None);
        }
        outputs.sort_unstable_by_key(|row| (row.created_at, row.id));
        let mut seen = std::collections::HashSet::new();
        Ok(Some(
            outputs
                .into_iter()
                .rev()
                .filter(|row| {
                    !row.block_id.as_str().starts_with('_')
                        && !matches!(
                            row.output_ref.as_deref(),
                            Some("__error__" | "__retry__" | "__in_progress__")
                        )
                        && seen.insert(row.block_id.clone())
                })
                .map(|row| ReplayOutputKey {
                    id: row.id,
                    block_id: row.block_id,
                    output_ref: row.output_ref,
                })
                .collect(),
        ))
    }

    /// Load an inline output by history row ID, scoped to its owning instance.
    async fn get_inline_output_by_id(
        &self,
        instance_id: InstanceId,
        id: Uuid,
    ) -> Result<Option<BlockOutput>, StorageError> {
        Ok(self
            .get_all_outputs(instance_id)
            .await?
            .into_iter()
            .find(|row| row.id == id && row.output_ref.is_none()))
    }

    /// Copy `block_outputs` rows for the given block IDs from `src` to `dst`,
    /// inserting new rows (fresh primary keys, `instance_id = dst`) that
    /// preserve `block_id`, `output`, `output_size`, `attempt` and
    /// `created_at`. Returns the number of rows copied.
    ///
    /// Only **inline** rows (`output_ref IS NULL`) are copied. Rows with a
    /// non-null `output_ref` — externalized payload references (which are
    /// keyed by the *source* instance ID and ownership-checked on read) and
    /// internal sentinels (`__in_progress__` / `__retry__` / `__error__`) —
    /// are deliberately skipped: a copied reference would dangle or leak
    /// across instances. Callers (fork-from) must put blocks whose outputs
    /// were not copied into the re-run set instead.
    ///
    /// Every backend MUST implement this — no default impl so a missing
    /// implementation fails at compile time rather than silently no-oping
    /// (same convention as [`Self::delete_block_outputs`]).
    async fn copy_block_outputs(
        &self,
        src: InstanceId,
        dst: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError>;
}

// ============================================================================
// Sub-trait 5: SignalStore
// ============================================================================

/// Authoritative result of one atomic event-match attempt.
#[derive(Debug, Clone)]
pub struct EventMatch {
    /// The authoritative registration after this attempt.
    pub wait: orch8_types::event_correlation::EventWait,
    /// True only if this transaction consumed the candidate. Merely observing
    /// another matcher's completed wait must not report a second match.
    pub consumed: bool,
}

#[async_trait]
pub trait SignalStore: Send + Sync + 'static {
    /// Page all signals, including consumed signals, by stable signal ID.
    async fn list_signal_history_page(
        &self,
        _instance: InstanceId,
        _after: Option<Uuid>,
        _limit: u32,
    ) -> Result<Vec<Signal>, StorageError> {
        Err(StorageError::Unsupported("signal inbox history".into()))
    }

    async fn enqueue_signal(&self, signal: &Signal) -> Result<(), StorageError>;

    /// Atomically enqueue a signal, but only if the target instance exists and
    /// is NOT in a terminal state (Completed / Failed / Cancelled).
    ///
    /// Closes the TOCTOU window between a read-side terminal-state check and
    /// the INSERT into `signal_inbox`. Reads the target's state and inserts
    /// the signal row inside a single transaction, so no concurrent worker
    /// can transition the target in between.
    ///
    /// Errors:
    /// - [`StorageError::NotFound`] if the target instance does not exist.
    /// - [`StorageError::TerminalTarget`] if the target is in a terminal state
    ///   (Completed / Failed / Cancelled). This is a dedicated variant --
    ///   distinct from [`StorageError::Conflict`], which is reserved for
    ///   idempotency-key duplicates and constraint violations -- so the handler
    ///   layer can map it to a `Permanent` "cannot send signal to terminal
    ///   instance" without overloading the generic conflict path.
    /// - [`StorageError::Query`] if the target's persisted state column holds
    ///   an unknown value. The backend MUST NOT silently coerce unknown states
    ///   to `Scheduled` (or any non-terminal) -- a corrupted row should surface
    ///   as a hard error so operators notice.
    /// - Standard sqlx mappings for connection / serialization issues.
    ///
    /// Every backend MUST implement this -- no default impl so a missing
    /// implementation fails at compile time instead of silently falling back
    /// to the non-atomic [`Self::enqueue_signal`] path (same rule as the R4
    /// dedupe methods).
    async fn enqueue_signal_if_active(&self, signal: &Signal) -> Result<(), StorageError>;

    /// Authorize the durable caller and enqueue under one transaction. Uses
    /// the same owner policy as `InstanceStore::get_instance_for_caller`, with
    /// authorization serialized against owner retirement and row changes.
    /// Unauthorized is `NotFound` (including an unauthorized terminal target).
    /// Authorized terminal targets retain the `TerminalTarget` distinction.
    /// If a caller claim token is supplied, require its exact running claim
    /// under that transaction too; false means claim loss with no insert.
    /// `None` preserves trusted unclaimed callers. Reads never renew a lease.
    async fn enqueue_signal_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        signal: &Signal,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError>;

    async fn get_pending_signals(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<Signal>, StorageError>;

    // === Durable event correlation ===

    /// Insert an event. Returns `false` (and changes nothing) when the
    /// `(tenant, event_name, producer_event_id)` identity already exists.
    async fn ingest_event(
        &self,
        envelope: &orch8_types::event_correlation::EventEnvelope,
    ) -> Result<bool, StorageError>;

    async fn get_event(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError>;

    /// List events for a tenant, newest first, optionally by status.
    /// Resolve the canonical producer identity, including consumed/expired rows.
    async fn get_event_by_identity(
        &self,
        tenant_id: &str,
        event_name: &str,
        producer_event_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError>;

    async fn list_events(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError>;

    /// Read an offset page in deterministic newest-first order.
    async fn list_events_page(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError>;

    /// Pending events matching `(tenant, name ∈ names, correlation_key)`,
    /// oldest first.
    async fn find_pending_events(
        &self,
        tenant_id: &str,
        event_names: &[String],
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError>;

    /// Consume events for `instance_id`: at-most-once via a conditional
    /// update from `pending`. Returns how many were actually consumed —
    /// callers must treat fewer-than-requested as a lost race.
    async fn consume_events(
        &self,
        event_ids: &[Uuid],
        instance_id: InstanceId,
    ) -> Result<u64, StorageError>;

    /// Create-or-replace the wait registered for `(instance, block)`.
    async fn upsert_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<(), StorageError>;

    /// Atomically register/refresh parameters while retaining stored identity
    /// and matched progress. A satisfied registration is returned unchanged.
    async fn register_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<orch8_types::event_correlation::EventWait, StorageError>;

    /// Same registration under the original running claim. `None` means the
    /// claim was lost. The ownership check and registration share a transaction.
    async fn upsert_event_wait_claimed(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError>;

    /// Match a canonical pending event into the exact registration generation.
    /// Consumption, matched progress and its unique satisfaction notification
    /// commit together. `None` means that generation disappeared. A missing
    /// candidate allows already-complete joins to settle without a new event.
    /// The notification's ID must equal the wait ID and address the same block.
    async fn match_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        event_id: Option<Uuid>,
        notification: &Signal,
    ) -> Result<Option<EventMatch>, StorageError>;

    /// Remove registrations when their step activations are reset.
    async fn delete_event_waits_for_blocks(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
    ) -> Result<u64, StorageError>;
    /// `None` means the original instance claim was lost.
    async fn delete_event_waits_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError>;

    async fn get_event_wait(
        &self,
        instance_id: InstanceId,
        block_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError>;

    /// Waiting registrations that listen for `event_name` under
    /// `(tenant, correlation_key)`, oldest first.
    async fn find_waiting_event_waits(
        &self,
        tenant_id: &str,
        event_name: &str,
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventWait>, StorageError>;

    /// Persist an updated wait iff its stored status is still
    /// `expected_status` **and** its stored `matched_event_ids` still equal
    /// `expected_matched_event_ids` (the set the caller read). Returns
    /// `false` when a concurrent writer won — e.g. a sibling event of an
    /// all-join recorded its match first — so the caller re-reads and
    /// re-applies instead of overwriting that match.
    async fn update_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        expected_status: orch8_types::event_correlation::WaitStatus,
        expected_matched_event_ids: &[Uuid],
    ) -> Result<bool, StorageError>;

    /// Retention: mark pending events received before `cutoff` as
    /// expired. Returns rows affected.
    async fn expire_events_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError>;

    /// Batch variant: fetch pending signals for multiple instances in one query.
    async fn get_pending_signals_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<Signal>>, StorageError>;

    /// Acknowledge a cancel and persist its pending drain in one write.
    async fn defer_cancel_signal(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
    ) -> Result<(), StorageError>;

    /// Whether an acknowledged cancel must still be applied by the evaluator.
    async fn has_deferred_cancel(&self, instance_id: InstanceId) -> Result<bool, StorageError>;

    async fn mark_signal_delivered(&self, signal_id: Uuid) -> Result<(), StorageError>;

    /// Deliver a pending signal belonging to this instance under its original
    /// running claim. False means claim loss with no changes. A held claim
    /// returns true even for missing, foreign or already-delivered signals;
    /// those rows stay untouched, including their original delivery timestamp.
    async fn mark_signal_delivered_claimed(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Batch variant: mark multiple signals delivered in one query.
    async fn mark_signals_delivered(&self, signal_ids: &[Uuid]) -> Result<(), StorageError>;

    /// Return `(instance_id, current_state)` pairs for instances in a
    /// non-running state that have undelivered signals: `paused`/`waiting`
    /// instances with any pending signal, and `scheduled` instances only
    /// when a control signal (`pause`/`cancel`) is pending — other signals
    /// on a parked instance are consumed at its natural claim.
    ///
    /// The scheduler calls this on each tick so that resume/cancel signals
    /// queued against paused or waiting instances are processed promptly
    /// instead of waiting for the instance to be claimed via `claim_due_instances`.
    async fn get_signalled_instance_ids(
        &self,
        limit: u32,
    ) -> Result<Vec<(InstanceId, InstanceState)>, StorageError>;
}

// ============================================================================
// Sub-trait 6: WorkerStore
// ============================================================================

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait WorkerStore: Send + Sync + 'static {
    /// Verify the durable tables required to admit and publish worker steps.
    async fn verify_worker_admission(&self) -> Result<(), StorageError>;

    /// Claim and retain authenticated ownership and transport references atomically.
    async fn claim_worker_tasks_with_transport(
        &self,
        request: &worker_claim::WorkerClaimRequest,
    ) -> Result<worker_claim::WorkerClaimBatch, StorageError>;
    /// Task-only compatibility view. Delegated payloads are omitted; use the
    /// transport batch when consuming independently retained payload references.
    async fn claim_worker_tasks_with_authority(
        &self,
        request: &worker_claim::WorkerClaimRequest,
    ) -> Result<Vec<WorkerTask>, StorageError>;
    /// Bounded references for the exact verified tenant and issued generation.
    /// Missing history is unavailable, never reconstructed from mutable work.
    /// This metadata is not authorization to perform provider operations.
    async fn get_worker_delegation_context(
        &self,
        tenant: &TenantId,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<
        Option<orch8_types::delegation_definition::claim::DelegationClaimContext>,
        StorageError,
    >;
    /// Original issued claim, retained after hot task/native history cleanup.
    /// Scoped callers must supply their verified tenant. `None` is reserved for
    /// trusted root lookup when the native instance no longer exists; finding
    /// a record does not itself authorize mutation or receipt replay.
    async fn get_worker_issued_claim(
        &self,
        tenant: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<worker_claim::WorkerIssuedClaim>, StorageError>;

    /// Resolve a live callback token, scoped to the caller's authenticated tenant.
    async fn get_worker_callback(
        &self,
        tenant: Option<&TenantId>,
        token: &str,
    ) -> Result<Option<worker_callback::WorkerCallbackBinding>, StorageError> {
        let _ = (tenant, token);
        Err(StorageError::Unsupported("worker callbacks".into()))
    }

    async fn create_worker_task(&self, task: &WorkerTask) -> Result<(), StorageError>;

    /// Capture a consistent source claim, owner and activation before asynchronous
    /// preparation. Enqueue must use the returned fence without refreshing it.
    /// Returns `None` for a lost claim, invalid target or unavailable owner.
    async fn prepare_worker_dispatch(
        &self,
        instance: &TaskInstance,
        block_id: &orch8_types::ids::BlockId,
        selection: &crate::worker_invocation::WorkerDispatchSelection,
    ) -> Result<Option<crate::worker_invocation::WorkerDispatchFence>, StorageError>;

    /// Atomically admit the logical effect and publish its exact prepared task.
    async fn admit_worker_dispatch(
        &self,
        intent: &crate::worker_admission::WorkerDispatchIntent,
    ) -> Result<crate::worker_admission::WorkerDispatchPublication, StorageError>;

    /// Identity-only primitive. Remote activity producers must use atomic admission.
    /// Returns the actual queued id when an idempotent upsert retains a retry row.
    async fn create_worker_task_bound(
        &self,
        task: &WorkerTask,
        fence: &worker_invocation::WorkerDispatchFence,
    ) -> Result<Option<Uuid>, StorageError>;

    async fn get_worker_task(&self, task_id: Uuid) -> Result<Option<WorkerTask>, StorageError>;

    /// Page logical-backup records from a consistent storage snapshot.
    /// Includes stored payloads and dispatch evidence, without issued claims.
    async fn list_worker_task_archive_page(
        &self,
        instance: &TaskInstance,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<crate::restore::WorkerTaskArchive>, StorageError> {
        let _ = (instance, after, limit);
        Err(StorageError::Unsupported(
            "logical worker task backup".into(),
        ))
    }

    /// Immutable dispatch identity, independently scoped and retained after hot GC.
    async fn get_worker_dispatch_admission(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<crate::worker_admission::WorkerDispatchAdmission>, StorageError> {
        let _ = (tenant_id, task_id);
        Err(StorageError::Unsupported(
            "worker dispatch admission".into(),
        ))
    }

    async fn get_worker_invocation(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<worker_invocation::WorkerInvocation>, StorageError> {
        let _ = (tenant_id, task_id);
        Err(StorageError::Unsupported(
            "worker invocation binding".into(),
        ))
    }

    /// Atomically claim up to `limit` pending tasks for a handler.
    /// Uses `FOR UPDATE SKIP LOCKED` for safe concurrent polling.
    async fn claim_worker_tasks(
        &self,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Atomically claim up to `limit` pending tasks for a handler, scoped
    /// to a specific tenant.
    ///
    /// The tenant predicate must live INSIDE the claim's lock window.
    /// Filtering after a tenant-agnostic claim (what the HTTP handler used
    /// to do post-hoc) would mark a foreign tenant's row as claimed with
    /// this `worker_id` and then drop it from the response -- the row then
    /// stays `claimed` with no active worker, heartbeat-reapable but
    /// invisible to everyone until reap. This entry point binds the two
    /// guarantees together so a tenant-scoped poll can never touch another
    /// tenant's row.
    async fn claim_worker_tasks_for_tenant(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Atomically claim only tasks whose durable runtime requirements are
    /// satisfied by this worker's current capability advertisement.
    async fn claim_worker_tasks_matching(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: Option<&TenantId>,
        queue_name: Option<&str>,
        capabilities: &RuntimeCapabilities,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Read the original accepted result for an exact winning claim. A tenant
    /// scope is mandatory for scoped callers; None is reserved for trusted root callers.
    /// This acknowledges acceptance only, not successful native integration.
    async fn get_worker_accepted_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<crate::worker_outcome::WorkerAcceptedOutcome>, StorageError>;

    /// Bounded, fairly rotated recovery candidates. Reserved for trusted coordinators.
    async fn claim_worker_outcome_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_outcome::WorkerOutcomeRecovery>, StorageError>;

    /// Apply the exact accepted invocation and record its application in one transaction.
    async fn apply_worker_outcome_integration(
        &self,
        integration: &crate::worker_outcome::WorkerOutcomeIntegration,
    ) -> Result<crate::worker_outcome::WorkerOutcomeApplication, StorageError>;

    /// Mark a claimed task as completed and journal its original output in one transaction.
    async fn complete_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        output: &serde_json::Value,
    ) -> Result<bool, StorageError> {
        self.accept_worker_completion(
            task_id,
            claim,
            &crate::worker_outcome::WorkerCompletion::new(output.clone()),
        )
        .await
    }

    /// Atomically accept the result, settle its admitted effect and append attempt evidence.
    async fn accept_worker_completion(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError>;

    /// Mark a claimed task as failed. Verifies `worker_id` ownership.
    async fn fail_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        message: &str,
        retryable: bool,
    ) -> Result<bool, StorageError>;

    /// Update heartbeat timestamp for a claimed task. Verifies `worker_id` ownership.
    async fn heartbeat_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<bool, StorageError>;

    /// Atomically persist resumable activity progress and heartbeat the lease.
    /// Returns the next checkpoint sequence, or `None` when ownership/state or
    /// the caller's expected sequence no longer matches.
    async fn checkpoint_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        expected_seq: u64,
        checkpoint: &serde_json::Value,
    ) -> Result<Option<u64>, StorageError>;

    /// Append evidence for a rejected or externally classified mutation.
    /// Normal claim/complete/fail/reap transitions are recorded atomically by
    /// their corresponding storage operation.
    async fn record_worker_task_attempt_event(
        &self,
        event: &WorkerTaskAttemptEvent,
    ) -> Result<(), StorageError>;

    /// Return append-only attempt evidence for one task in creation order.
    async fn list_worker_task_attempt_events(
        &self,
        task_id: Uuid,
        limit: u32,
    ) -> Result<Vec<WorkerTaskAttemptEvent>, StorageError>;

    /// Delete a worker task (used when retryable failure needs re-dispatch).
    async fn delete_worker_task(&self, task_id: Uuid) -> Result<(), StorageError>;

    /// Atomically replace a failed worker task with a retry: delete the old
    /// task, insert the new one, reset the execution node to Pending, and
    /// reschedule the instance -- all in a single transaction.
    ///
    /// The original task, replacement task, instance and optional execution
    /// node must identify the same instance and block. Mismatched or missing
    /// targets return a conflict without modifying any row.
    async fn retry_worker_task(
        &self,
        old_task_id: Uuid,
        new_task: &WorkerTask,
        node_id: Option<orch8_types::ids::ExecutionNodeId>,
        instance_id: InstanceId,
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError>;

    /// Reset stale claimed tasks (no heartbeat within threshold) back to pending.
    async fn reap_stale_worker_tasks(&self, stale_threshold: Duration)
    -> Result<u64, StorageError>;

    /// Fail worker tasks whose `timeout_ms` has elapsed since `created_at`.
    /// Returns the number of tasks expired.
    async fn expire_timed_out_worker_tasks(&self) -> Result<u64, StorageError>;

    /// Claimed tasks whose lease expired: no heartbeat within the task's own
    /// `lease_secs` (set from the claimant's runtime kind) or, when unset,
    /// within `default_lease`. Read-only; the engine classifies each task
    /// (pure requeue vs ambiguous side effect) and applies a fenced
    /// [`Self::resolve_worker_task`].
    async fn list_expired_worker_leases(
        &self,
        default_lease: Duration,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Pending or claimed tasks whose `timeout_ms` elapsed since creation.
    /// Read-only; see [`Self::list_expired_worker_leases`].
    async fn list_timed_out_worker_tasks(
        &self,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Pending retry rows still flagged `awaiting_dispatch` that were
    /// created before `created_before`, oldest first. In a mixed-version
    /// fleet an older scheduler re-dispatches such a row without binding
    /// its effect id (its insert is `ON CONFLICT DO NOTHING`), which leaves
    /// the row unclaimable for new pollers; the reaper finalizes it through
    /// [`Self::finalize_stranded_worker_dispatch`]. Read-only.
    async fn list_stranded_worker_dispatches(
        &self,
        created_before: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Finalize one stranded retry row: fill `effect_id` / `continuity_epoch`
    /// where still unset and clear `awaiting_dispatch`, only under the retained
    /// invocation's exact native run, node activation and owned continuity scope.
    /// The parent and target must still be waiting. Effect-free publication needs
    /// a known pure built-in or retained dry-run proof; other handlers need a
    /// dispatched receipt for this scope and attempt. Missing legacy identity
    /// never becomes certified by finding a current node with the same block.
    /// Returns `false` (nothing changed) when the row was bound, claimed,
    /// superseded, or deleted concurrently — the operation is idempotent.
    async fn finalize_stranded_worker_dispatch(
        &self,
        task_id: Uuid,
        attempt: u16,
        effect: Option<&crate::worker_invocation::WorkerDispatchEffect>,
        continuity_epoch: Option<u64>,
    ) -> Result<bool, StorageError>;

    /// Atomically apply a fenced resolution (requeue / retry / fail node /
    /// fail instance) to a worker task and its instance. Returns `false`
    /// without side effects when the task moved on (completed, reclaimed,
    /// released, or deleted) since it was read, or when the supplied instance,
    /// replacement task or node does not belong to the original dispatch.
    async fn resolve_worker_task(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
    ) -> Result<bool, StorageError> {
        self.resolve_worker_task_with_evidence(
            resolution,
            &crate::worker_resolution::WorkerResolutionEvidence::new(resolution),
        )
        .await
    }

    /// Commit uncertainty settlement, durable report, task/native action and event together.
    async fn resolve_worker_task_with_evidence(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
        evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError>;

    /// Read retained report evidence independently of hot/native history. None claim is
    /// reserved for trusted reconciliation; worker callbacks provide their exact claim.
    async fn get_worker_resolution_outcome_by_id(
        &self,
        tenant: &TenantId,
        id: Uuid,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError>;
    async fn claim_worker_resolution_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_resolution_application::WorkerResolutionRecovery>, StorageError>;
    async fn apply_worker_resolution_integration(
        &self,
        plan: &crate::worker_resolution_application::WorkerResolutionIntegration,
    ) -> Result<crate::worker_resolution_application::WorkerResolutionApplication, StorageError>;
    async fn get_worker_resolution_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: Option<&WorkerClaim>,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError>;

    /// Delete pending/claimed worker tasks for an instance + block (used when race cancels a branch).
    async fn cancel_worker_tasks_for_block(
        &self,
        instance_id: Uuid,
        block_id: &str,
    ) -> Result<u64, StorageError>;

    /// Batch variant of [`Self::cancel_worker_tasks_for_block`]. Single
    /// round-trip for an arbitrary set of block IDs under one instance.
    ///
    /// Used at loop iteration boundaries to purge stale `worker_tasks` rows
    /// across every descendant block -- without this the
    /// `UNIQUE(instance_id, block_id)` constraint would swallow the next
    /// iteration's dispatch via `ON CONFLICT DO NOTHING`.
    async fn cancel_worker_tasks_for_blocks(
        &self,
        instance_id: Uuid,
        block_ids: &[String],
    ) -> Result<u64, StorageError>;

    /// Cancel task rows and record their cancellation events only under the
    /// original running claim. None means ownership was lost; Some(0) means
    /// the claim was held but there were no matching tasks.
    async fn cancel_worker_tasks_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError>;

    /// Recover the same issued references and compact projection in one bounded query.
    /// Decoder admission precedes LIMIT; this never mints or refreshes a claim.
    async fn held_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
        protocol: Option<
            &orch8_types::delegation_definition::protocol::DelegationProtocolCapabilities,
        >,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError>;

    /// Filter recorded issuer, tenant, worker and handlers before the delivery limit.
    /// Legacy unattributed rows retain the pre-journal rollout behavior.
    async fn held_worker_tasks_for_reporter(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// List worker tasks with optional filtering and pagination.
    async fn list_worker_tasks(
        &self,
        filter: &orch8_types::worker_filter::WorkerTaskFilter,
        pagination: &orch8_types::filter::Pagination,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Aggregate worker task statistics: counts by state, by handler, and active workers.
    /// When `tenant_id` is provided, stats are scoped to tasks belonging to that tenant's instances.
    ///
    /// `window_secs = None` counts every row (lifetime). `Some(n)` restricts the
    /// terminal states (`completed`, `failed`) to rows whose `completed_at` falls
    /// in the last `n` seconds, so per-handler failure rates reflect the current
    /// window; `pending` and `claimed` rows are live gauges and are always counted.
    async fn worker_task_stats(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        window_secs: Option<u32>,
    ) -> Result<orch8_types::worker_filter::WorkerTaskStats, StorageError>;

    /// Claimable pending worker tasks of live instances, grouped by tenant,
    /// handler, requirements, and instance priority (largest groups first,
    /// at most `limit` groups). Feeds `orch8_queue_depth{capability,region,
    /// priority_lane}` and `orch8_placement_unsatisfied`.
    async fn pending_worker_task_depth(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::placement::QueueDepthRow>, StorageError>;

    /// Queue backlog and oldest pending task for a tenant's placement preview.
    async fn placement_queue_evidence(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
    ) -> Result<Vec<orch8_types::placement::PlacementQueueEvidence>, StorageError>;

    // === Task Queue Routing ===

    /// Claim worker tasks from a specific named queue.
    async fn claim_worker_tasks_from_queue(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    /// Tenant-scoped variant of `claim_worker_tasks_from_queue`. See
    /// `claim_worker_tasks_for_tenant` for why this lives at the storage
    /// layer instead of being filtered post-claim in the HTTP handler.
    async fn claim_worker_tasks_from_queue_for_tenant(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError>;

    // === Worker Registry ===

    async fn record_worker_observation(
        &self,
        observation: &worker_inventory::WorkerObservation<'_>,
    ) -> Result<(), StorageError>;

    async fn close_worker_observation(&self, session_id: Uuid) -> Result<(), StorageError>;

    async fn worker_route_observations(
        &self,
        route: &worker_inventory::WorkerRoute<'_>,
    ) -> Result<Vec<worker_inventory::RouteObservation>, StorageError>;

    /// Upsert a worker registration (one row per `worker_id` +
    /// `handler_name`), refreshing `last_seen_at`. Called on every poll, so
    /// implementations must keep this a single cheap statement.
    async fn upsert_worker_registration(
        &self,
        registration: &orch8_types::worker::WorkerRegistration,
    ) -> Result<(), StorageError>;

    /// List worker registrations seen within the last `seen_within_secs`
    /// seconds (all rows when `None`), most recently seen first.
    async fn list_worker_registrations(
        &self,
        seen_within_secs: Option<i64>,
    ) -> Result<Vec<orch8_types::worker::WorkerRegistration>, StorageError>;

    /// Count currently-claimed worker tasks grouped by claiming worker id,
    /// optionally restricted to the owning tenant.
    async fn claimed_task_counts_by_worker(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<(String, i64)>, StorageError>;

    // === Webhook Outbox ===

    /// Insert a webhook outbox row: `pending` rows queue an event for the
    /// drain loop / in-memory fast path; `parked` rows preserve a delivery
    /// that exhausted its retries for later inspection / redelivery.
    /// Best-effort at call sites: they log on error rather than failing the
    /// originating operation.
    async fn park_webhook(
        &self,
        entry: &orch8_types::webhook_outbox::WebhookOutboxEntry,
    ) -> Result<(), StorageError>;

    /// List parked webhook deliveries (exhausted retries; the operator
    /// surface), most recently parked first. In-flight `pending` work is
    /// deliberately not listed.
    async fn list_webhook_outbox(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError>;

    /// Fetch one parked delivery by id.
    async fn get_webhook_outbox(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError>;

    /// Read only parked metadata in ascending UUID order, without reading payloads.
    async fn parked_webhook_inventory_page(
        &self,
        _after: Option<Uuid>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::ParkedWebhookSummary>, StorageError> {
        Err(StorageError::Unsupported("parked webhook inventory".into()))
    }

    /// Read parked rows by the delivery group that preceded parking.
    async fn list_parked_webhooks_for_delivery(
        &self,
        _delivery_id: Uuid,
        _limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        Err(StorageError::Unsupported(
            "parked webhook delivery lookup".into(),
        ))
    }

    /// Discard an outbox row only if it is still parked.
    async fn discard_parked_webhook_outbox(&self, _id: Uuid) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported("parked webhook discard".into()))
    }

    /// Remove a parked delivery (after a successful redelivery or a discard).
    async fn delete_webhook_outbox(&self, id: Uuid) -> Result<(), StorageError>;

    /// Claim up to `limit` due `pending` outbox rows for dispatch, flipping
    /// them to `in_flight` with `now` as the claim timestamp. `Postgres` uses
    /// `FOR UPDATE SKIP LOCKED`; `SQLite` serializes the claim in a
    /// `BEGIN IMMEDIATE` transaction (the same analogue as
    /// [`InstanceStore::claim_due_instances`]).
    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError>;

    /// Claim one specific `pending` row for the in-memory fast path. Returns
    /// `false` when the row is gone or already claimed — another dispatcher
    /// owns it and the caller must NOT dispatch a duplicate.
    async fn claim_webhook_outbox_row(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Record a failed dispatch attempt against a claimed row: bump
    /// `attempts`, store `last_error`, and clear the claim. When
    /// `next_attempt_at` is `Some` the row goes back to `pending` for that
    /// time (backoff reschedule); when `None` the delivery is exhausted and
    /// the row is `parked` (manual redelivery only — the pre-existing
    /// exhausted-delivery behavior).
    async fn fail_webhook_outbox_attempt(
        &self,
        id: Uuid,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError>;

    /// Fenced [`Self::fail_webhook_outbox_attempt`] for dispatchers: applies
    /// only while the row is still `in_flight` under the claim stamped
    /// `claimed_at` (the value returned by [`Self::claim_due_webhook_outbox`]
    /// or passed to [`Self::claim_webhook_outbox_row`]). A dispatcher whose
    /// claim went stale and was recovered/reclaimed by another node gets
    /// `false` and must not touch the row, instead of clobbering the new
    /// owner's attempt count / schedule.
    async fn fail_webhook_outbox_attempt_fenced(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError>;

    /// Fenced delete of a delivered row: removes it only while it is still
    /// `in_flight` under the claim stamped `claimed_at` (see
    /// [`Self::fail_webhook_outbox_attempt_fenced`]). Returns whether the row
    /// was deleted. [`Self::delete_webhook_outbox`] stays unfenced for the
    /// admin discard/redeliver paths.
    async fn complete_webhook_outbox_claim(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Reset `in_flight` rows whose claim predates `stale_before` back to
    /// `pending` — crash recovery for a dispatcher that died mid-dispatch.
    /// Returns the number of rows recovered.
    async fn recover_stale_webhook_claims(
        &self,
        stale_before: DateTime<Utc>,
    ) -> Result<u64, StorageError>;

    /// Retention: delete `parked` rows created before `cutoff` (exhausted or
    /// terminally failed deliveries nobody redelivered). Returns rows removed.
    async fn delete_parked_webhook_outbox_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, StorageError>;

    // === Webhook Delivery Attempts (delivery inspector) ===

    /// Record one delivery attempt (bounded, redacted metadata only).
    async fn record_webhook_attempt(
        &self,
        attempt: &orch8_types::webhook_delivery::WebhookDeliveryAttempt,
    ) -> Result<(), StorageError>;

    /// List delivery summaries (grouped by `delivery_id`), newest first.
    async fn list_webhook_deliveries(
        &self,
        filter: &orch8_types::webhook_delivery::DeliveryFilter,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliverySummary>, StorageError>;

    /// All attempts of one delivery, in attempt order.
    async fn get_webhook_delivery_attempts(
        &self,
        delivery_id: Uuid,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliveryAttempt>, StorageError>;

    /// Retention: delete attempts older than `cutoff`; returns rows removed.
    async fn delete_webhook_attempts_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError>;

    // === Queue Routing Rules ===

    /// Create a queue routing rule.
    async fn create_queue_routing_rule(
        &self,
        rule: &orch8_types::queue_routing::QueueRoutingRule,
    ) -> Result<(), StorageError>;

    /// List routing rules, optionally filtered by tenant and/or handler,
    /// ordered by `priority` DESC then `created_at` ASC. The enqueue path
    /// passes both filters; the API passes whatever the caller specifies.
    async fn list_queue_routing_rules(
        &self,
        tenant_id: Option<&TenantId>,
        handler_name: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_routing::QueueRoutingRule>, StorageError>;

    /// Fetch one routing rule by id.
    async fn get_queue_routing_rule(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::queue_routing::QueueRoutingRule>, StorageError>;

    /// Delete a routing rule.
    async fn delete_queue_routing_rule(&self, id: Uuid) -> Result<(), StorageError>;

    // === Worker Control Channel ===

    /// Queue a control command for a worker.
    async fn enqueue_worker_command(
        &self,
        command: &orch8_types::worker::WorkerCommand,
    ) -> Result<(), StorageError>;

    /// List pending commands for a worker, oldest first.
    async fn list_worker_commands(
        &self,
        worker_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError>;

    /// List one tenant's pending commands for an exact worker, oldest first.
    async fn list_scoped_worker_commands(
        &self,
        worker_id: &str,
        tenant_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError> {
        let mut commands = self.list_worker_commands(worker_id).await?;
        commands.retain(|command| command.tenant_id == tenant_id);
        Ok(commands)
    }

    /// Acknowledge (delete) a delivered command.
    async fn delete_worker_command(&self, id: Uuid) -> Result<(), StorageError>;

    // === Worker Version Pins ===

    /// List active and staged worker version rollouts, optionally scoped to a tenant.
    async fn list_worker_version_rollouts(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionRollout>, StorageError>;

    /// Stage a candidate without changing the enforced minimum.
    async fn stage_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
        min_version: &str,
    ) -> Result<orch8_types::worker::WorkerVersionRollout, StorageError>;

    /// Apply one action against the supplied revision. Returns `None` if it no longer applies.
    async fn change_worker_version_rollout(
        &self,
        tenant_id: &str,
        handler_name: &str,
        revision: uuid::Uuid,
        action: orch8_types::worker::WorkerVersionRolloutAction,
    ) -> Result<Option<orch8_types::worker::WorkerVersionRollout>, StorageError>;

    /// Immediately set the minimum version and reset any staged rollout.
    async fn upsert_worker_version_pin(
        &self,
        pin: &orch8_types::worker::WorkerVersionPin,
    ) -> Result<(), StorageError>;

    /// Fetch the pin for a `(tenant, handler)` pair, if any.
    async fn get_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<Option<orch8_types::worker::WorkerVersionPin>, StorageError>;

    /// List pins, optionally filtered by tenant.
    async fn list_worker_version_pins(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionPin>, StorageError>;

    /// Delete a `(tenant, handler)` pin.
    async fn delete_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<(), StorageError>;

    // === Queue Dispatch Config ===

    /// Create-or-update a `(tenant, queue)` dispatch config.
    async fn upsert_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
    ) -> Result<(), StorageError>;

    /// Atomically create-or-update a dispatch config, optionally retaining the
    /// current secret on conflict. Returns the row written by this operation.
    async fn set_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        preserve_secret: bool,
    ) -> Result<orch8_types::queue_dispatch::QueueDispatchConfig, StorageError>;

    /// Fetch the dispatch config for a `(tenant, queue)` pair, if any.
    async fn get_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError>;

    /// Read metadata for one exact queue. The signing secret is never returned.
    async fn get_queue_dispatch_metadata(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        Ok(self
            .list_queue_dispatch(Some(tenant_id))
            .await?
            .into_iter()
            .find(|config| config.tenant_id == tenant_id && config.queue_name == queue_name))
    }

    /// Read metadata and its revision from the same row observation.
    async fn review_queue_dispatch(
        &self,
        _tenant_id: &str,
        _queue_name: &str,
    ) -> Result<Option<(orch8_types::queue_dispatch::QueueDispatchConfig, String)>, StorageError>
    {
        Err(StorageError::Unsupported("queue dispatch revisions".into()))
    }

    /// Write only if the reviewed revision still exists, or create only if
    /// absent when the expected revision is None. Returns metadata without the
    /// signing secret. A None result means the comparison failed.
    async fn set_reviewed_queue_dispatch(
        &self,
        _config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        _preserve_secret: bool,
        _expected_revision: Option<&str>,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        Err(StorageError::Unsupported("queue dispatch revisions".into()))
    }

    /// Remove the row only while it has the reviewed revision.
    async fn delete_reviewed_queue_dispatch(
        &self,
        _tenant_id: &str,
        _queue_name: &str,
        _expected_revision: &str,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported("queue dispatch revisions".into()))
    }

    /// List dispatch configs, optionally filtered by tenant. Secrets are not
    /// returned (the `secret` field is always `None` in listed rows).
    async fn list_queue_dispatch(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError>;

    /// Delete a `(tenant, queue)` dispatch config.
    async fn delete_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<(), StorageError>;

    // === Step Logs ===

    /// Append log lines for a step (best-effort — callers log on error rather
    /// than failing the step). Called by the in-process capture layer and by
    /// worker complete/fail with reported logs.
    async fn append_step_logs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
        entries: &[orch8_types::step_log::StepLogEntry],
    ) -> Result<(), StorageError>;

    /// List all step logs for an instance, oldest first.
    async fn list_step_logs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::step_log::StepLog>, StorageError>;
}

// ============================================================================
// Sub-trait 7: SchedulingStore
// ============================================================================

#[async_trait]
pub trait SchedulingStore: Send + Sync + 'static {
    // === Cron Schedules ===

    async fn create_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError>;

    /// Publish the destination schedule and ownership epoch in one transaction.
    async fn import_cron_migration(
        &self,
        snapshot: &orch8_types::cron::CronMigrationSnapshot,
        schedule: &CronSchedule,
        epoch: i64,
        digest: &str,
    ) -> Result<(), StorageError> {
        let _ = (snapshot, schedule, epoch, digest);
        Err(StorageError::Unsupported("cron migration imports".into()))
    }

    async fn get_cron_schedule(&self, id: Uuid) -> Result<Option<CronSchedule>, StorageError>;

    async fn list_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError>;

    /// Read one live window in descending UUID order. The caller can request
    /// one extra row to establish whether another page is available.
    async fn list_cron_schedules_page(
        &self,
        tenant_id: Option<&TenantId>,
        before: Option<Uuid>,
        filter: &orch8_types::cron::CronInventoryFilter,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        let _ = (tenant_id, before, filter, limit);
        Err(StorageError::Unsupported("cron schedule pagination".into()))
    }

    /// Complete catalog enumeration for operator backups. Unlike the public
    /// list operation, this must not cap results or infer tenants from sequences.
    /// The tenant filter follows the same visibility rules as the public list.
    async fn list_all_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<CronSchedule>, StorageError>;

    async fn update_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError>;

    async fn delete_cron_schedule(&self, id: Uuid) -> Result<(), StorageError>;

    /// Read a schedule on a store that supports transactional cron review.
    async fn review_cron_schedule(&self, _id: Uuid) -> Result<Option<CronSchedule>, StorageError> {
        Err(StorageError::Unsupported(
            "guarded cron configuration".into(),
        ))
    }

    /// Update configuration only while the reviewed revision still matches.
    async fn update_reviewed_cron_schedule(
        &self,
        _schedule: &CronSchedule,
        _revision: &str,
    ) -> Result<Option<CronSchedule>, StorageError> {
        Err(StorageError::Unsupported(
            "guarded cron configuration".into(),
        ))
    }

    /// Remove a tenant's schedule only while the reviewed revision matches.
    async fn delete_reviewed_cron_schedule(
        &self,
        _id: Uuid,
        _tenant_id: &TenantId,
        _revision: &str,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "guarded cron configuration".into(),
        ))
    }

    /// Atomically claim enabled cron schedules whose `next_fire_at <= now`.
    ///
    /// **Missed-fire policy: skip.** If the scheduler was down and multiple
    /// fire windows were missed, only a single trigger fires -- the most
    /// recent due window. The `next_fire_at` is then advanced past `now` so
    /// no backfill of missed windows occurs. This prevents burst-spawning
    /// hundreds of instances after a prolonged outage.
    ///
    /// The claim is a lease: it lasts `CRON_CLAIM_LEASE_SECS` unless
    /// `advance_claimed_cron_schedule` releases it earlier, so a
    /// fire that fails or crashes mid-way is retried instead of disabling the
    /// schedule. Callers must make firing idempotent per `next_fire_at`.
    async fn claim_due_cron_schedules(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<CronSchedule>, StorageError>;

    /// Advance scheduler state only if this claim and due occurrence still
    /// match the stored row. An operator edit or a newer claim supersedes it.
    async fn advance_claimed_cron_schedule(
        &self,
        _claimed: &CronSchedule,
        _finished_at: DateTime<Utc>,
        _next_fire_at: DateTime<Utc>,
        _skipped: bool,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "guarded cron claim completion".into(),
        ))
    }

    /// After triggering, update `last_triggered_at` and `next_fire_at`.
    async fn update_cron_fire_times(
        &self,
        id: Uuid,
        last_triggered_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError>;

    /// Record a skipped occurrence (the `skip` overlap policy): increment
    /// `skipped_fires`, stamp `last_skipped_at`, and advance the fire times
    /// in one statement so the schedule does not stay due.
    async fn record_cron_skip(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError>;

    /// Non-terminal instance IDs created by this schedule (attributed via
    /// the `metadata.cron_schedule_id` stamp the cron loop writes on every
    /// fire). Used by the overlap policies to detect still-active runs.
    async fn active_instance_ids_for_cron(
        &self,
        cron_id: Uuid,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError>;

    // === Rate Limits ===

    /// Atomic check-and-increment. Single DB round-trip.
    async fn check_rate_limit(
        &self,
        tenant_id: &TenantId,
        resource_key: &ResourceKey,
        now: DateTime<Utc>,
    ) -> Result<RateLimitCheck, StorageError>;

    async fn upsert_rate_limit(&self, limit: &RateLimit) -> Result<(), StorageError>;

    // === Placement policies & global rate budgets (docs/PLACEMENT.md) ===

    /// The tenant's placement policies (empty when none were stored).
    async fn get_placement_policies(
        &self,
        tenant_id: &TenantId,
    ) -> Result<orch8_types::placement::PlacementPolicies, StorageError>;

    /// Replace the tenant's placement policies.
    async fn put_placement_policies(
        &self,
        tenant_id: &TenantId,
        policies: &orch8_types::placement::PlacementPolicies,
    ) -> Result<(), StorageError>;

    /// Create a rate budget (full bucket) or change its capacity/refill
    /// (tokens clamped to the new capacity). Returns the stored bucket.
    async fn upsert_rate_budget(
        &self,
        budget: &orch8_types::placement::RateBudget,
    ) -> Result<orch8_types::placement::RateBudget, StorageError>;

    async fn list_rate_budgets(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::placement::RateBudget>, StorageError>;

    /// Read one tenant-local bucket without loading the registry.
    async fn get_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        let _ = (tenant_id, key);
        Err(StorageError::Unsupported("exact rate budget lookup".into()))
    }

    /// Apply a rate budget change atomically with its settings comparison.
    /// Returns the written or deleted row, or None when the comparison failed.
    async fn change_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
        change: orch8_types::placement::RateBudgetChange,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        let _ = (tenant_id, key, change, now);
        Err(StorageError::Unsupported(
            "conditional rate budget change".into(),
        ))
    }

    /// `true` when a budget was deleted.
    async fn delete_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<bool, StorageError>;

    /// Atomically refill and take one token from the shared bucket.
    async fn take_rate_budget_token(
        &self,
        tenant_id: &TenantId,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<orch8_types::placement::RateBudgetCheck, StorageError>;
}

// ============================================================================
// Sub-trait 8: AdminStore
// ============================================================================

/// Configuration for saving an enabled rollback policy.
#[derive(Debug, Clone, Copy)]
pub struct RollbackPolicyUpdate<'a> {
    pub error_rate_threshold: f64,
    pub time_window_secs: i32,
    pub cooldown_secs: Option<i32>,
    pub confirmation_window_secs: Option<i32>,
    pub webhook_url: Option<&'a str>,
    /// Defaults on creation and preserves the stored value on replacement when omitted.
    pub min_samples: Option<i32>,
}

#[derive(sqlx::FromRow)]
struct TriggerInventoryRow {
    slug: String,
    sequence_name: String,
    version: Option<i32>,
    tenant_id: String,
    namespace: String,
    enabled: bool,
    trigger_type: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    secret_field_present: bool,
}

impl From<TriggerInventoryRow> for orch8_types::trigger::TriggerInventoryEntry {
    fn from(row: TriggerInventoryRow) -> Self {
        Self {
            slug: row.slug,
            sequence_name: row.sequence_name,
            version: row.version,
            tenant_id: TenantId::unchecked(row.tenant_id),
            namespace: row.namespace,
            enabled: row.enabled,
            trigger_type: row.trigger_type,
            created_at: row.created_at,
            updated_at: row.updated_at,
            secret_field_present: row.secret_field_present,
        }
    }
}

/// Executor readiness for a candidate revision, as observed by the store.
pub struct WasmExecutorReadiness {
    pub id: Uuid,
    pub name: String,
    pub status: String,
}

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait AdminStore: Send + Sync + 'static {
    // === Sessions ===

    async fn create_session(&self, session: &Session) -> Result<(), StorageError>;

    async fn get_session(&self, id: Uuid) -> Result<Option<Session>, StorageError>;

    async fn get_session_by_key(
        &self,
        tenant_id: &TenantId,
        session_key: &str,
    ) -> Result<Option<Session>, StorageError>;

    /// List tenant session metadata in descending UUID order, without fetching shared data.
    async fn list_session_summaries(
        &self,
        _tenant_id: &TenantId,
        _before: Option<Uuid>,
        _search: Option<&str>,
        _state: Option<orch8_types::session::SessionState>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::session::SessionSummary>, StorageError> {
        Err(StorageError::Unsupported("session inventory".into()))
    }

    async fn update_session_data(
        &self,
        id: Uuid,
        data: &serde_json::Value,
    ) -> Result<(), StorageError>;

    async fn update_session_state(
        &self,
        id: Uuid,
        state: orch8_types::session::SessionState,
    ) -> Result<(), StorageError>;

    /// Get all instances belonging to a session.
    async fn list_session_instances(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<TaskInstance>, StorageError>;

    async fn list_session_execution_summaries(
        &self,
        _filter: &orch8_types::session::SessionExecutionFilter<'_>,
    ) -> Result<Vec<orch8_types::session::SessionExecutionSummary>, StorageError> {
        Err(StorageError::Unsupported(
            "session execution pagination".into(),
        ))
    }

    // === Plugins ===

    async fn create_plugin(&self, plugin: &PluginDef) -> Result<(), StorageError>;

    /// Fetch a tenant's plugin alias, with the shared (empty-tenant) alias
    /// as fallback. For system callers, `None` selects a shared alias or a
    /// sole private match and rejects an ambiguous private alias.
    async fn get_plugin(
        &self,
        tenant_id: Option<&TenantId>,
        name: &str,
    ) -> Result<Option<PluginDef>, StorageError>;

    async fn list_plugins(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<PluginDef>, StorageError>;

    async fn update_plugin(&self, plugin: &PluginDef) -> Result<(), StorageError>;

    async fn delete_plugin(&self, name: &str) -> Result<(), StorageError>;

    /// Delete one exact tenant alias. An empty owner means the shared alias.
    async fn delete_plugin_exact(&self, tenant_id: &str, name: &str) -> Result<(), StorageError> {
        let _ = (tenant_id, name);
        Err(StorageError::Unsupported(
            "tenant-qualified plugin deletion".into(),
        ))
    }

    // === Triggers ===

    async fn create_trigger(&self, trigger: &TriggerDef) -> Result<(), StorageError>;

    /// Fetch a trigger by slug, scoped to `tenant_id` when `Some` (see
    /// [`Self::get_plugin`] for the rationale and the meaning of `None`).
    /// The public webhook endpoint legitimately needs `None`: resolving
    /// *which* tenant owns `slug` is the lookup's job there, not something
    /// the caller already knows.
    async fn get_trigger(
        &self,
        tenant_id: Option<&TenantId>,
        slug: &str,
    ) -> Result<Option<TriggerDef>, StorageError>;

    async fn list_triggers(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<TriggerDef>, StorageError>;

    /// Page one tenant's trigger metadata in UTF-8 slug order.
    async fn list_trigger_inventory(
        &self,
        _tenant: &TenantId,
        _after: Option<&str>,
        _search: Option<&str>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerInventoryEntry>, StorageError> {
        Err(StorageError::Unsupported("paged trigger inventory".into()))
    }

    /// List every trigger for runtime reconciliation. Unlike the public API
    /// list operation, this must not silently cap the result because omitted
    /// rows would never get background listeners.
    async fn list_all_triggers(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<TriggerDef>, StorageError>;

    async fn update_trigger(&self, trigger: &TriggerDef) -> Result<(), StorageError>;

    /// Update a trigger only if its tenant, creation time and modification time match.
    /// Backends must implement this atomically; there is no blind-write fallback.
    async fn update_trigger_cas(
        &self,
        _trigger: &TriggerDef,
        _expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported("atomic trigger updates".into()))
    }

    /// Delete the reviewed trigger only if its tenant and timestamps still match.
    async fn delete_trigger_cas(&self, _trigger: &TriggerDef) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported("atomic trigger deletion".into()))
    }

    /// Delete a trigger and its associated poll state (if any).
    async fn delete_trigger(&self, slug: &str) -> Result<(), StorageError>;

    /// Atomically claim a webhook nonce until `expires_at`.
    ///
    /// Returns `true` only for the first caller across all processes using
    /// this backend. Expired claims are removed opportunistically.
    async fn claim_webhook_nonce(
        &self,
        slug: &str,
        nonce: &str,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    // === Approval action tokens (human_review interactive approvals) ===

    /// Store freshly issued approval action tokens (hashes only).
    async fn create_approval_tokens(
        &self,
        tokens: &[orch8_types::approval_link::ApprovalActionToken],
    ) -> Result<(), StorageError>;

    /// Look up a token by its SHA-256 hash (used, expired, or live).
    async fn get_approval_token(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError>;

    /// Atomically consume a live (unused, unexpired) token and burn every
    /// sibling token of the same `(instance, block)` gate. Returns the token
    /// only for the single caller that won; `None` if it was unknown, used,
    /// or expired.
    async fn consume_approval_token(
        &self,
        token_hash: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError>;

    /// Whether the gate already has live tokens on `channel` (so a retried
    /// `human_review` does not re-send the interactive message).
    async fn has_live_approval_tokens(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
        channel: orch8_types::approval_link::ApprovalChannel,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    // === Public progress shares ===

    async fn create_progress_share(
        &self,
        share: &orch8_types::progress_share::ProgressShare,
    ) -> Result<(), StorageError>;

    async fn get_progress_share_by_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::progress_share::ProgressShare>, StorageError>;

    async fn list_progress_shares(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::progress_share::ProgressShare>, StorageError>;

    /// Revoke a share (tenant + instance scoped). Returns whether a live
    /// share was revoked.
    async fn revoke_progress_share(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        share_id: Uuid,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    // === Alert rules ===

    async fn create_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<(), StorageError>;

    /// Fetch a rule; `Some(tenant)` scopes the lookup to that tenant.
    async fn get_alert_rule(
        &self,
        tenant_id: Option<&TenantId>,
        id: Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRule>, StorageError>;

    /// List rules; `None` lists every tenant's rules (evaluator / admin).
    async fn list_alert_rules(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError>;

    /// List every alert rule for runtime evaluation. This deliberately has no
    /// API page limit: a skipped rule would never be evaluated.
    async fn list_all_alert_rules(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError>;

    /// Update a rule in place, scoped to `rule.tenant_id`. Returns whether a
    /// row matched.
    async fn update_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<bool, StorageError>;

    /// Delete a rule (and its evaluator state). Returns whether it existed.
    async fn delete_alert_rule(&self, tenant_id: &TenantId, id: Uuid)
    -> Result<bool, StorageError>;

    async fn get_alert_rule_state(
        &self,
        rule_id: Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRuleState>, StorageError>;

    /// Compare-and-swap the evaluator state: insert when `expected_version`
    /// is 0, else update only if the stored version still equals it.
    /// `state.version` is the new version to store.
    async fn cas_alert_rule_state(
        &self,
        state: &orch8_types::alert::AlertRuleState,
        expected_version: i64,
    ) -> Result<bool, StorageError>;

    // === Trigger poll state (activepieces_poll) ===

    /// Fetch the persisted poll cursor/state for a polling trigger.
    /// Returns `None` if the trigger has never polled.
    async fn get_trigger_poll_state(
        &self,
        slug: &str,
    ) -> Result<Option<TriggerPollState>, StorageError>;

    /// Insert or replace the poll cursor/state for a polling trigger.
    /// Leaves the poll lease columns untouched.
    async fn upsert_trigger_poll_state(&self, state: &TriggerPollState)
    -> Result<(), StorageError>;

    /// Acquire or renew the per-trigger poll lease for `owner` until
    /// `lease_until`. Succeeds (returns `true`) when no lease is held, the
    /// held lease expired before `now`, or `owner` already holds it; returns
    /// `false` when another owner holds a live lease. Creates the poll-state
    /// row if absent (the trigger row must exist).
    async fn try_acquire_trigger_poll_lease(
        &self,
        slug: &str,
        owner: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError>;

    // === Credentials ===

    async fn create_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError>;

    /// Fetch a credential by ID, scoped to `tenant_id` when `Some` (see
    /// [`Self::get_plugin`] for the rationale and the meaning of `None`) --
    /// a forgotten check at a new API route must not leak another tenant's
    /// OAuth token.
    async fn get_credential(
        &self,
        tenant_id: Option<&TenantId>,
        id: &str,
    ) -> Result<Option<orch8_types::credential::CredentialDef>, StorageError>;

    /// Claim-bound credential preparation. Adapters must implement this
    /// explicitly; decorators must retain the inner authorization capability.
    /// Catalog-aware stores enforce frozen account/catalog/epoch grants in the
    /// same snapshot as the claim. Legacy server stores preserve their existing
    /// tenant/global credential rules after verifying the original claim.
    async fn get_credential_for_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        token: DateTime<Utc>,
        id: &str,
    ) -> Result<ClaimedRead<Option<orch8_types::credential::CredentialDef>>, StorageError>;

    /// Enumerate redacted metadata in bytewise ID order, excluding the cursor.
    async fn credential_inventory_page(
        &self,
        _tenant_id: Option<&TenantId>,
        _after: Option<&str>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialInventoryEntry>, StorageError> {
        Err(StorageError::Unsupported("credential inventory".into()))
    }

    async fn list_credentials(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError>;

    /// Complete catalog enumeration for operator backups. Unlike the public
    /// list operation, this must not cap results or infer tenants from sequences.
    /// The tenant filter follows the same visibility rules as the public list.
    /// Include stored values and refresh tokens; metadata-only records are
    /// insufficient for restoring credentials from a backup.
    async fn list_all_credentials(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError>;

    async fn update_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError>;

    /// Compare-and-swap update: write every column of `credential` only if
    /// the stored row's `updated_at` still equals `expected_updated_at`.
    /// Returns `false` (nothing written) when a concurrent writer got there
    /// first, so a stale read-modify-write can never overwrite a freshly
    /// rotated token.
    async fn update_credential_cas(
        &self,
        credential: &orch8_types::credential::CredentialDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError>;

    /// Claim the `OAuth2` refresh of credential `id` until `lease_until`:
    /// succeeds only when no other refresh lease is live at `now`. Does not
    /// touch `updated_at`, so the claimer's later
    /// [`Self::update_credential_cas`] still matches its read.
    async fn claim_credential_refresh(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError>;

    /// Record a failed `OAuth2` refresh of credential `id`: increment its
    /// consecutive-failure count and hold its refresh lease until
    /// `now + backoff(count)`, so a dead credential is not retried (and
    /// listed) every pass. Returns the new count.
    async fn record_credential_refresh_failure(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        backoff: fn(u32) -> chrono::TimeDelta,
    ) -> Result<u32, StorageError>;

    /// Clear the refresh failure count and lease after a successful refresh.
    async fn reset_credential_refresh_failures(&self, id: &str) -> Result<(), StorageError>;

    async fn delete_credential(&self, id: &str) -> Result<(), StorageError>;

    /// List `OAuth2` credentials whose `expires_at` is within `threshold` of now
    /// (and that have a `refresh_url` + `refresh_token` configured). Used by
    /// the refresh loop -- returns an empty vec if no credentials are due.
    async fn list_credentials_due_for_refresh(
        &self,
        threshold: std::time::Duration,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError>;

    // === API keys (per-tenant authentication) ===

    /// Persist a freshly minted API key. Only the SHA-256 hash is stored.
    async fn create_api_key(
        &self,
        key: &orch8_types::api_key::ApiKeyRecord,
    ) -> Result<(), StorageError>;

    /// Look up an API key by the SHA-256 hash of the presented secret. Returns
    /// the record (including revoked/expired ones — the caller decides) or
    /// `None` when no key matches.
    async fn lookup_api_key_by_hash(
        &self,
        key_hash: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyRecord>, StorageError>;

    /// List API keys for a tenant (metadata only — never the secret).
    async fn list_api_keys(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyRecord>, StorageError>;

    /// Read one exact tenant key without selecting its stored hash.
    async fn get_api_key_metadata(
        &self,
        _tenant_id: &TenantId,
        _id: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        Err(StorageError::Unsupported("API key metadata lookup".into()))
    }

    /// Read redacted key metadata in ascending bytewise ID order.
    async fn api_key_inventory_page(
        &self,
        _tenant_id: &TenantId,
        _after: Option<&str>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        Err(StorageError::Unsupported("API key inventory paging".into()))
    }

    /// Revoke only a key owned by the selected tenant.
    async fn revoke_tenant_api_key(
        &self,
        _tenant_id: &TenantId,
        _id: &str,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "tenant API key revocation".into(),
        ))
    }

    /// Revoke a key by id. Returns `true` if a key was revoked, `false` if no
    /// key with that id exists.
    async fn revoke_api_key(&self, id: &str) -> Result<bool, StorageError>;

    /// Update `last_used_at` for a key. Fire-and-forget audit hygiene.
    async fn touch_api_key(
        &self,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError>;

    // === Cluster ===

    /// Register a new cluster node.
    async fn register_node(
        &self,
        node: &orch8_types::cluster::ClusterNode,
    ) -> Result<(), StorageError>;

    /// Update heartbeat timestamp for a node.
    async fn heartbeat_node(&self, node_id: Uuid) -> Result<(), StorageError>;

    /// Publish short-lived readiness for an exact compiled workflow revision.
    async fn record_wasm_revision_ready(
        &self,
        _node: Uuid,
        _revision: orch8_types::ids::SequenceId,
        _ready_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        Err(StorageError::Unsupported("WASM revision readiness".into()))
    }

    /// Return active executor nodes with unexpired readiness for the revision.
    async fn list_wasm_ready_nodes(
        &self,
        _revision: orch8_types::ids::SequenceId,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Uuid>, StorageError> {
        Err(StorageError::Unsupported("WASM revision readiness".into()))
    }

    /// Observe executor readiness and its status for one candidate.
    async fn list_wasm_executor_readiness(
        &self,
        revision: orch8_types::ids::SequenceId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<WasmExecutorReadiness>, StorageError> {
        let nodes = self.list_nodes().await?;
        let ready: std::collections::HashSet<_> = self
            .list_wasm_ready_nodes(revision, now)
            .await?
            .into_iter()
            .collect();
        Ok(nodes
            .into_iter()
            .map(|node| WasmExecutorReadiness {
                id: node.id,
                name: node.name,
                status: if ready.contains(&node.id) {
                    "ready"
                } else {
                    "unavailable"
                }
                .into(),
            })
            .collect())
    }

    /// Set the drain flag on a node, triggering coordinated shutdown.
    async fn drain_node(&self, node_id: Uuid) -> Result<(), StorageError>;

    /// Mark a node as stopped.
    async fn deregister_node(&self, node_id: Uuid) -> Result<(), StorageError>;

    /// List all nodes (for admin dashboard / health check).
    async fn list_nodes(&self) -> Result<Vec<orch8_types::cluster::ClusterNode>, StorageError>;

    /// Check if this node should drain (returns true if `drain = true` in DB).
    async fn should_drain(&self, node_id: Uuid) -> Result<bool, StorageError>;

    /// Remove stale nodes that haven't heartbeated within the threshold.
    async fn reap_stale_nodes(
        &self,
        stale_threshold: std::time::Duration,
    ) -> Result<u64, StorageError>;

    // === Circuit Breakers ===
    //
    // Only `Open` rows are persisted -- this is a correctness backstop so that
    // a crash mid-cooldown does not reset every tripped breaker. Implementors
    // must provide this capability; silently dropping state is not safe.

    /// Upsert an `Open` circuit breaker row. Keyed by `(tenant_id, handler)`.
    async fn upsert_circuit_breaker(&self, state: &CircuitBreakerState)
    -> Result<(), StorageError>;

    /// Return every persisted `Open` row across all tenants. Used at boot to
    /// rehydrate the in-memory registry.
    async fn list_open_circuit_breakers(&self) -> Result<Vec<CircuitBreakerState>, StorageError>;

    /// Delete any persisted circuit breaker row for `(tenant_id, handler)`.
    /// No-op if no row exists.
    async fn delete_circuit_breaker(
        &self,
        tenant_id: &TenantId,
        handler: &str,
    ) -> Result<(), StorageError>;

    // === Audit Log ===

    /// Append an audit log entry.
    async fn append_audit_log(&self, entry: &AuditLogEntry) -> Result<(), StorageError>;

    /// List audit log entries for an instance.
    /// Fast, payload-free workbench scan. `None` selects the compatibility
    /// implementation for an external adapter. `Some(vec![])` is an empty page.
    async fn get_bounded_workbench_events(
        &self,
        _instance: InstanceId,
        _tenant: &TenantId,
        _after: Option<workbench::EventKey>,
        _limit: u32,
    ) -> Result<Option<Vec<workbench::EventRow>>, StorageError> {
        Ok(None)
    }

    async fn list_audit_log(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<AuditLogEntry>, StorageError>;

    /// List audit log entries for a tenant.
    async fn list_audit_log_by_tenant(
        &self,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<AuditLogEntry>, StorageError>;

    /// Read tenant changes in ascending total order after an exclusive cursor.
    async fn list_tenant_changes(
        &self,
        tenant_id: &TenantId,
        after: Option<ChangeCursor>,
        limit: u32,
    ) -> Result<Vec<AuditLogEntry>, StorageError>;

    // === Rollback policies ===

    async fn create_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate_threshold: f64,
        time_window_secs: i32,
        cooldown_secs: Option<i32>,
        confirmation_window_secs: Option<i32>,
        webhook_url: Option<&str>,
    ) -> Result<(), StorageError>;

    /// Save the complete policy configuration and return the row written.
    async fn save_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        update: RollbackPolicyUpdate<'_>,
    ) -> Result<orch8_types::rollback::RollbackPolicy, StorageError> {
        if update.min_samples.is_some() {
            return Err(StorageError::Unsupported(
                "atomic rollback policy minimum samples".into(),
            ));
        }

        self.create_rollback_policy(
            tenant_id,
            sequence_name,
            update.error_rate_threshold,
            update.time_window_secs,
            update.cooldown_secs,
            update.confirmation_window_secs,
            update.webhook_url,
        )
        .await?;
        self.get_rollback_policy(tenant_id, sequence_name)
            .await?
            .ok_or_else(|| StorageError::Query("rollback policy missing after save".into()))
    }

    async fn get_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<Option<orch8_types::rollback::RollbackPolicy>, StorageError>;

    async fn list_rollback_policies(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackPolicy>, StorageError>;

    async fn delete_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<(), StorageError>;

    async fn record_rollback(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate: f64,
        threshold: f64,
        reason: &str,
    ) -> Result<(), StorageError>;

    async fn query_error_rate(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<Option<f64>, StorageError>;

    /// `(failed, total)` run counts for a sequence over the trailing window,
    /// measured against server receive time. The caller applies the policy's
    /// `min_samples` before trusting `failed / total`.
    async fn query_error_stats(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<(i64, i64), StorageError>;

    /// Set the minimum sample size on an existing rollback policy.
    async fn set_rollback_min_samples(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        min_samples: i32,
    ) -> Result<(), StorageError>;

    async fn list_rollback_history(
        &self,
        tenant_id: Option<&str>,
        sequence_name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackHistory>, StorageError>;

    // === Health ===

    async fn ping(&self) -> Result<(), StorageError>;
}

// ============================================================================
// Sub-trait 9: TelemetryStore
// ============================================================================

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TelemetryDashboardCoverage {
    SqliteScopedIngest,
    PostgresRetainedEvents,
}

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait TelemetryStore: Send + Sync + 'static {
    /// Coverage the backend can qualify after a successful dashboard read.
    async fn telemetry_dashboard_coverage(
        &self,
    ) -> Result<Option<TelemetryDashboardCoverage>, StorageError> {
        Ok(None)
    }

    async fn ingest_telemetry_event(
        &self,
        event_type: &str,
        payload: &str,
        device_id: &str,
        os_name: &str,
        os_version: &str,
        app_version: &str,
        sdk_version: &str,
        tenant_id: &str,
        created_at: DateTime<Utc>,
    ) -> Result<(), StorageError>;

    /// Batch-insert telemetry events in a single round-trip.
    ///
    /// Default: falls back to one-by-one insertion.
    async fn ingest_telemetry_events_batch(
        &self,
        events: &[TelemetryEvent],
    ) -> Result<u64, StorageError> {
        let mut count = 0u64;
        for e in events {
            self.ingest_telemetry_event(
                &e.event_type,
                &e.payload,
                &e.device_id,
                &e.os_name,
                &e.os_version,
                &e.app_version,
                &e.sdk_version,
                &e.tenant_id,
                e.created_at,
            )
            .await?;
            count += 1;
        }
        Ok(count)
    }

    async fn ingest_telemetry_error(
        &self,
        error_type: &str,
        message: &str,
        stack_trace: Option<&str>,
        device_id: &str,
        os_name: &str,
        os_version: &str,
        app_version: &str,
        sdk_version: &str,
        tenant_id: &str,
        instance_id: Option<&str>,
        sequence_name: Option<&str>,
    ) -> Result<(), StorageError>;

    async fn query_telemetry_dashboard(
        &self,
        query_type: &str,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<(String, i64)>, StorageError>;

    async fn delete_old_telemetry_events(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError>;

    /// Record a usage event (e.g. LLM token consumption). Best-effort, called
    /// from the hot path — callers log and continue on error.
    async fn record_usage_event(&self, event: &UsageEvent) -> Result<(), StorageError>;

    /// Aggregate a tenant's usage over `[start, end)`, grouped by `(kind, model)`.
    /// Default: empty.
    async fn query_usage(
        &self,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<UsageAggregate>, StorageError>;

    /// Sum recorded billable usage (`kind = 'llm_tokens'`) for a single
    /// instance. Returns `(input_tokens, output_tokens)`. Other kinds — e.g.
    /// `llm_cache_hit`, tokens a cache hit *saved* — are not consumption.
    ///
    /// Used by the scheduler's budget enforcement — only called for instances
    /// that actually carry a token budget.
    async fn query_instance_usage_totals(
        &self,
        instance_id: InstanceId,
    ) -> Result<(i64, i64), StorageError>;
}

// ============================================================================
// Sub-trait 10: ResourceStore
// ============================================================================

#[async_trait]
pub trait ResourceStore: Send + Sync + 'static {
    // === Instance KV State ===
    //
    // Per-instance key-value store for workflow state that persists across
    // ticks. Used by `set_state` / `get_state` / `delete_state` built-in
    // handlers and the `state.*` template root variable.

    /// Read persisted instance keys in stable order, including their expiration metadata.
    async fn list_instance_kv_page(
        &self,
        _instance: InstanceId,
        _after: Option<&str>,
        _limit: u32,
    ) -> Result<Vec<crate::restore::InstanceKvEntry>, StorageError> {
        Err(StorageError::Unsupported("instance KV history".into()))
    }

    /// Administrative KV write with an absolute expiration time.
    async fn set_instance_kv_expiring(
        &self,
        _instance: InstanceId,
        _key: &str,
        _value: &serde_json::Value,
        _expires_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "expiring instance KV state".into(),
        ))
    }

    async fn set_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Write only while the instance is Running under `claim_token`.
    /// The ownership check and write share a transaction/row lock, so recovery
    /// cannot replace the claim between them. False means no result record was written.
    async fn set_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Read under the exact running claim, tenant and backend owner fence in
    /// one storage snapshot. Missing values differ from claim loss. No renewal.
    async fn get_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        key: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<ClaimedRead<Option<serde_json::Value>>, StorageError>;

    async fn get_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError>;

    async fn get_all_instance_kv(
        &self,
        instance_id: InstanceId,
    ) -> Result<HashMap<String, serde_json::Value>, StorageError>;

    /// Delete only while Running under the original claim. Ownership and deletion
    /// share one transaction. True includes deleting an already absent key;
    /// false means ownership was lost and no key was changed.
    async fn delete_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError>;

    async fn delete_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<(), StorageError>;

    /// Delete several instance-KV entries. Concrete SQL backends override
    /// this with one bounded statement; the default preserves compatibility
    /// for third-party backends.
    async fn delete_instance_kv_batch(
        &self,
        instance_id: InstanceId,
        keys: &[String],
    ) -> Result<(), StorageError> {
        for key in keys {
            self.delete_instance_kv(instance_id, key).await?;
        }
        Ok(())
    }

    // === Shared agent knowledge ===
    //
    // Tenant-isolated, namespace-scoped records shared by workflows and agent
    // instances. The value is opaque to storage; the agent-memory handlers
    // persist text, embeddings, metadata, and provenance in it.

    async fn set_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError>;

    async fn get_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        let mut records = self
            .list_shared_knowledge(tenant_id, namespace, 10_000)
            .await?;
        Ok(records.remove(key))
    }

    async fn list_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        limit: u32,
    ) -> Result<HashMap<String, serde_json::Value>, StorageError>;

    async fn delete_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(), StorageError>;

    /// Delete several records from one tenant namespace. Concrete SQL
    /// backends override this to avoid an N+1 cleanup path.
    async fn delete_shared_knowledge_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), StorageError> {
        for key in keys {
            self.delete_shared_knowledge(tenant_id, namespace, key)
                .await?;
        }
        Ok(())
    }

    // === Artifacts (durable binary blobs) ===
    //
    // Backed by an object-store backend (local FS / S3-compatible) wired into
    // the concrete storage impl. Defaults return `Unsupported` so a backend
    // with no artifact store configured fails loudly rather than silently
    // dropping bytes — losing artifacts would break the durability contract.

    /// True when a durable artifact backend is wired into this storage. Lets
    /// callers (e.g. the retention sweeper) skip artifact work entirely when
    /// artifacts are disabled, rather than no-op'ing per instance. Default
    /// `false` — backends opt in by overriding.
    fn artifacts_enabled(&self) -> bool {
        false
    }

    async fn put_artifact(
        &self,
        _instance_id: InstanceId,
        _content_type: &str,
        _bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn put_artifact_with_id(
        &self,
        _instance_id: InstanceId,
        _artifact_id: Uuid,
        _content_type: &str,
        _bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn get_artifact(&self, _key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn put_shared_wasm_module(
        &self,
        _tenant: &str,
        _digest: &orch8_types::plugin::WasmArtifactDigest,
        _bytes: bytes::Bytes,
    ) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "shared WASM artifact storage".into(),
        ))
    }

    async fn get_shared_wasm_module(
        &self,
        _tenant: &str,
        _digest: &orch8_types::plugin::WasmArtifactDigest,
        _limit: u64,
    ) -> Result<Option<bytes::Bytes>, StorageError> {
        Err(StorageError::Unsupported(
            "shared WASM artifact storage".into(),
        ))
    }

    /// List or retire aged shared modules that have no durable reference.
    async fn collect_unused_wasm_modules(
        &self,
        _tenant: &TenantId,
        _before: chrono::DateTime<chrono::Utc>,
        _limit: u32,
        _apply: bool,
    ) -> Result<Vec<String>, StorageError> {
        Err(StorageError::Unsupported(
            "shared WASM module collection".into(),
        ))
    }

    async fn delete_artifact(&self, _key: &str) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    async fn list_artifacts(
        &self,
        _instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::artifact::ArtifactMeta>, StorageError> {
        Err(StorageError::Unsupported(
            "artifact storage is not configured".into(),
        ))
    }

    /// Delete every artifact belonging to an instance and return the count
    /// removed. Best-effort lifecycle cleanup for retention / instance deletion.
    ///
    /// Returns `Ok(0)` when no artifact backend is configured (so callers can
    /// invoke it unconditionally). For S3/R2, also configure a bucket lifecycle
    /// (TTL) policy as defense-in-depth against orphaned blobs.
    ///
    /// Provided method: lists then deletes; concrete backends inherit it.
    async fn delete_instance_artifacts(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        let metas = match self.list_artifacts(instance_id).await {
            Ok(m) => m,
            // No backend configured → nothing to clean.
            Err(StorageError::Unsupported(_)) => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut removed = 0u64;
        for m in metas {
            self.delete_artifact(&m.key).await?;
            removed += 1;
        }
        Ok(removed)
    }

    /// Return up to `limit` instances in a **terminal** state whose `updated_at`
    /// is older than `cutoff` and that have not yet had their artifacts swept
    /// (no `_artifacts_gced` marker). Drives the background artifact-retention
    /// sweeper.
    async fn list_artifact_gc_candidates(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError>;

    /// Mark an instance's artifacts as swept (idempotent) so the retention
    /// sweeper does not re-scan it.
    async fn mark_artifacts_gced(&self, instance_id: InstanceId) -> Result<(), StorageError>;

    /// Delete up to `limit` **terminal** instances (state Completed / Failed /
    /// Cancelled -- same set as [`Self::list_artifact_gc_candidates`]) whose
    /// `updated_at` is older than `cutoff`, along with their execution
    /// history: `task_instances` row deletion cascades to execution tree,
    /// block outputs, signals, worker tasks, checkpoints and externalized
    /// state (all declare `ON DELETE CASCADE`); `step_logs`, `audit_log` and
    /// `usage_events` have no FK to `task_instances` and are deleted
    /// explicitly for the same instance ids in the same transaction.
    ///
    /// Drives the opt-in instance-retention GC sweeper
    /// (`instance_retention_secs` in `SchedulerConfig`) -- unlike artifact
    /// retention this removes queryable instance history, so it is off by
    /// default. Returns the number of instances deleted.
    ///
    /// Provided: [`Self::list_instance_gc_candidates`] then
    /// [`Self::purge_terminal_instances`].
    async fn delete_terminal_instances(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        let ids = self.list_instance_gc_candidates(cutoff, limit).await?;
        if ids.is_empty() {
            return Ok(0);
        }
        self.purge_terminal_instances(&ids).await
    }

    /// Up to `limit` ids of **terminal** instances older than `cutoff`,
    /// oldest first, for the instance-retention sweep. Read outside any
    /// transaction (L1-05). Never returns the child of a parent that is still
    /// live (L3-08): the parent would find its sub-sequence child gone and
    /// spawn it again. Also never returns an instance that still has any
    /// child row: the purge cannot delete such a parent (FK) unless the whole
    /// family is in the batch, so listing it would let blocked parents at the
    /// head of the oldest-first scan starve retention (D-01). Children go
    /// first; the parent becomes a candidate on a later pass.
    /// Dispatched or unknown effect receipts also retain their instance and
    /// the current instance of their continuity, including historical effects.
    async fn list_instance_gc_candidates(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError>;

    /// Delete the given instances and all of their instance-keyed history in
    /// one transaction. Re-checks under row locks: ids that are no longer
    /// terminal (e.g. retried from the DLQ), whose parent became live, or that
    /// still have a child outside the set are skipped. Also skips instances
    /// with dispatched/unknown effects or whose continuity contains such
    /// effects. Reconciliation must resolve
    /// these receipts before their evidence can be removed by retention.
    /// Besides the `ON DELETE CASCADE` children and explicitly-deleted
    /// `step_logs` / `usage_events` / `instance_kv_state` / parent-scoped dedupe rows, this
    /// removes the worker-task attempt evidence (L1-02), event waits (L1-04)
    /// and the continuity record whose
    /// current instance is purged, with its receipts, placements, provenance
    /// and other continuity-scoped rows (L1-01). Returns the instances deleted.
    async fn purge_terminal_instances(&self, ids: &[InstanceId]) -> Result<u64, StorageError>;

    /// One bounded batch (at most `limit` rows per table) of the auxiliary
    /// retention sweep over append-only tables that have no other cleanup
    /// path; see [`AuxiliaryRetention`]. Returns the largest number of rows
    /// deleted from any single table, so a caller can keep draining while a
    /// batch comes back full.
    async fn delete_expired_auxiliary(
        &self,
        retention: &AuxiliaryRetention,
        limit: u32,
    ) -> Result<u64, StorageError>;

    /// Give space freed by the GC sweeps back to the OS where the backend
    /// needs it (L1-18). `SQLite`: `PRAGMA incremental_vacuum` (effective only
    /// on databases created with `auto_vacuum = INCREMENTAL`, the default for
    /// new files since this release) and a truncating WAL checkpoint.
    /// No-op on Postgres (autovacuum).
    async fn compact_storage(&self) -> Result<(), StorageError> {
        Ok(())
    }

    // === Externalized State ===

    /// Store a large payload externally, returning the `ref_key`.
    async fn save_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageError>;

    /// Write only while the instance is Running under `claim_token`.
    /// The ownership check and write share a transaction/row lock, so recovery
    /// cannot replace the claim between them. False means no result record was written.
    async fn save_externalized_state_claimed(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Persist multiple externalized payloads atomically in one call.
    ///
    /// The write-path counterpart of [`Self::batch_get_externalized_state`].
    /// Used when externalizing multiple context fields in the same scheduler
    /// tick so that a partial failure can't leave the `task_instances.context`
    /// markers pointing at ref-keys that don't exist.
    ///
    /// The default impl is a **non-atomic** sequential loop so test/memory
    /// backends compile -- production callers must use a backend that
    /// overrides this with a real transaction (Postgres/SQLite below).
    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        for (ref_key, payload) in entries {
            self.save_externalized_state(instance_id, ref_key, payload)
                .await?;
        }
        Ok(())
    }

    /// Retrieve an externalized payload by `ref_key`, **owned by
    /// `instance_id`**. A row whose owner differs is reported as absent:
    /// markers are plain JSON that can be forged into context/outputs, so the
    /// owner check is what keeps one instance (or tenant) from reading
    /// another's payload by naming its `ref_key`.
    async fn get_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError>;

    /// Read a complete instance payload catalog using an exclusive ref-key cursor.
    /// Returns at most min(limit, 1000) records in ref-key order, including
    /// encrypted/opaque payloads and expiry metadata. No sequence/tenant census.
    async fn list_externalized_entries(
        &self,
        instance_id: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::externalizing::ExternalizedEntry>, StorageError>;

    /// Restore a logical payload and its timestamps atomically. A ref key
    /// owned by another instance must return an error without changing it.
    async fn restore_externalized_entry(
        &self,
        entry: &crate::externalizing::ExternalizedEntry,
    ) -> Result<(), StorageError>;

    /// Retrieve multiple externalized payloads in one round-trip.
    ///
    /// Each request is an `(owner instance, ref_key)` pair; the result is
    /// keyed the same way and only contains rows actually owned by the
    /// requested instance (see [`Self::get_externalized_state`]). Absent
    /// entries mean the key did not exist for that owner (missing keys are
    /// **not** errors -- the scheduler's preload path treats them as
    /// "nothing to hydrate").
    ///
    /// The default impl just loops over [`Self::get_externalized_state`] so
    /// less-hot backends (memory/test) compile without extra work. Production
    /// backends should override with a single batched query (e.g. `ANY($1)` on
    /// Postgres, `IN (?,?,...)` on `SQLite`) to amortize round-trip cost.
    async fn batch_get_externalized_state(
        &self,
        refs: &[(InstanceId, String)],
    ) -> Result<HashMap<(InstanceId, String), serde_json::Value>, StorageError> {
        let mut out = HashMap::with_capacity(refs.len());
        for (instance_id, key) in refs {
            if let Some(v) = self.get_externalized_state(*instance_id, key).await? {
                out.insert((*instance_id, key.clone()), v);
            }
        }
        Ok(out)
    }

    /// Delete externalized state by `ref_key`.
    async fn delete_externalized_state(&self, ref_key: &str) -> Result<(), StorageError>;

    /// Delete up to `limit` `externalized_state` rows whose `expires_at` has
    /// elapsed. Returns the number of rows actually deleted.
    ///
    /// This is the GC sweeper's storage primitive (M4). Limiting per-sweep
    /// deletion prevents a single long transaction from blocking writers on a
    /// backlog of stale rows. The sweeper calls this on a fixed interval and
    /// logs the deletion count.
    ///
    /// Rows with `expires_at IS NULL` never expire and are never touched.
    /// The default impl returns `Ok(0)` so test/memory backends remain
    /// compilable without an implementation.
    async fn delete_expired_externalized_state(&self, limit: u32) -> Result<u64, StorageError>;

    // === Resource Pools ===

    async fn create_resource_pool(
        &self,
        pool: &orch8_types::pool::ResourcePool,
    ) -> Result<(), StorageError>;

    async fn get_resource_pool(
        &self,
        id: uuid::Uuid,
    ) -> Result<Option<orch8_types::pool::ResourcePool>, StorageError>;

    async fn list_resource_pools(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::pool::ResourcePool>, StorageError>;

    async fn update_pool_round_robin_index(
        &self,
        pool_id: uuid::Uuid,
        index: u32,
    ) -> Result<(), StorageError>;

    async fn delete_resource_pool(&self, id: uuid::Uuid) -> Result<(), StorageError>;

    async fn add_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError>;

    async fn list_pool_resources(
        &self,
        pool_id: uuid::Uuid,
    ) -> Result<Vec<orch8_types::pool::PoolResource>, StorageError>;

    async fn update_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError>;

    async fn delete_pool_resource(&self, id: uuid::Uuid) -> Result<(), StorageError>;

    /// Atomically increment the daily usage counter for a resource.
    /// Resets the counter if the date has changed.
    async fn increment_resource_usage(
        &self,
        resource_id: uuid::Uuid,
        today: chrono::NaiveDate,
    ) -> Result<(), StorageError>;

    // === Checkpoints ===

    /// Save a checkpoint for an instance.
    async fn save_checkpoint(
        &self,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<(), StorageError>;

    /// Apply an external checkpoint write only at the instance's current ownership epoch.
    async fn save_checkpoint_at_epoch(
        &self,
        _tenant: &TenantId,
        _expected_epoch: u64,
        _checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "checkpoint ownership fencing".into(),
        ))
    }

    /// Get the latest checkpoint for an instance.
    async fn get_latest_checkpoint(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError>;

    /// Read one checkpoint in the specified instance, regardless of its age.
    async fn get_checkpoint(
        &self,
        _instance_id: InstanceId,
        _checkpoint_id: Uuid,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        Err(StorageError::Unsupported("exact checkpoint lookup".into()))
    }

    /// List checkpoints for an instance (most recent first).
    async fn list_checkpoints(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError>;

    /// Page all checkpoints by immutable checkpoint ID for snapshot export.
    async fn list_checkpoint_page(
        &self,
        instance_id: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let _ = (instance_id, after, limit);
        Err(StorageError::Unsupported(
            "checkpoint history pagination".into(),
        ))
    }

    /// Delete old checkpoints, keeping only the latest N.
    async fn prune_checkpoints(
        &self,
        instance_id: InstanceId,
        keep: u32,
    ) -> Result<u64, StorageError>;

    /// Returns `None` when the requested epoch has lost write authority.
    async fn prune_checkpoints_at_epoch(
        &self,
        _tenant: &TenantId,
        _instance_id: InstanceId,
        _expected_epoch: u64,
        _keep: u32,
    ) -> Result<Option<u64>, StorageError> {
        Err(StorageError::Unsupported(
            "checkpoint ownership fencing".into(),
        ))
    }
}

// ============================================================================
// Sub-trait 11: MobileSyncStore
// ============================================================================

/// Device registration record.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MobileDevice {
    pub device_id: String,
    pub tenant_id: String,
    pub push_token: Option<String>,
    pub platform: String,
    pub app_version: Option<String>,
    pub active: bool,
    pub last_sync_at: Option<String>,
    pub registered_at: String,
}

/// Status update from a mobile device for a single instance.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MobileInstanceStatus {
    pub device_id: String,
    pub instance_id: String,
    pub sequence_name: Option<String>,
    pub state: String,
    pub current_step: Option<String>,
    pub handler: Option<String>,
    pub context_summary: Option<String>,
    /// JSON array of step entries from the execution tree:
    /// `[{block_id, block_type, state, handler, started_at, completed_at}]`
    pub steps: Option<String>,
    pub updated_at: String,
}

/// Approval request sent from mobile when a `wait_for_input` step is hit.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MobileApprovalRequest {
    pub id: String,
    pub device_id: String,
    pub tenant_id: String,
    pub instance_id: String,
    pub block_id: String,
    pub sequence_name: Option<String>,
    pub prompt: Option<String>,
    pub choices: Option<String>,
    pub store_as: Option<String>,
    pub timeout_secs: Option<i64>,
    pub metadata: Option<String>,
    pub state: String,
    pub resolution: Option<String>,
    pub created_at: String,
    pub resolved_at: Option<String>,
}

/// Command queued on the server for a mobile device to execute.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MobileCommand {
    pub id: String,
    pub device_id: String,
    pub command_type: String,
    pub payload: String,
    pub created_at: String,
    pub acked_at: Option<String>,
}

#[async_trait]
pub trait MobileSyncStore: Send + Sync + 'static {
    // --- Devices ---

    async fn register_mobile_device(&self, device: &MobileDevice) -> Result<(), StorageError>;

    async fn get_mobile_device(
        &self,
        device_id: &str,
    ) -> Result<Option<MobileDevice>, StorageError>;

    async fn update_device_last_sync(&self, device_id: &str) -> Result<(), StorageError>;

    async fn list_mobile_devices(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<MobileDevice>, StorageError>;

    async fn mark_stale_devices_inactive(
        &self,
        stale_threshold_secs: i64,
    ) -> Result<u64, StorageError>;

    // --- Instance Status ---

    async fn upsert_mobile_instance_status(
        &self,
        status: &MobileInstanceStatus,
    ) -> Result<(), StorageError>;

    /// Upsert many statuses in ONE statement/transaction. Rows for the same
    /// `(device_id, instance_id)` collapse to the newest; a stored row is only
    /// overwritten by an update that is not older than it (a delayed retry can
    /// neither roll state back nor revive a terminal instance), and client
    /// timestamps in the future are clamped to the server clock.
    ///
    /// # Errors
    /// `StorageError::Constraint` when an `updated_at` is not RFC 3339 (the
    /// whole batch is rejected, nothing is written).
    async fn upsert_mobile_instance_status_batch(
        &self,
        statuses: &[MobileInstanceStatus],
    ) -> Result<(), StorageError> {
        for s in statuses {
            self.upsert_mobile_instance_status(s).await?;
        }
        Ok(())
    }

    async fn list_mobile_instance_status(
        &self,
        tenant_id: Option<&str>,
        device_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<MobileInstanceStatus>, StorageError>;

    // --- Approval Requests ---

    async fn insert_mobile_approval(
        &self,
        approval: &MobileApprovalRequest,
    ) -> Result<bool, StorageError>;

    async fn get_mobile_approval(
        &self,
        id: &str,
    ) -> Result<Option<MobileApprovalRequest>, StorageError>;

    async fn resolve_mobile_approval(
        &self,
        id: &str,
        resolution: &str,
    ) -> Result<Option<MobileApprovalRequest>, StorageError>;

    async fn list_mobile_approvals(
        &self,
        tenant_id: Option<&str>,
        state: Option<&str>,
        limit: u32,
    ) -> Result<Vec<MobileApprovalRequest>, StorageError> {
        self.list_mobile_approvals_page(tenant_id, state, limit, 0)
            .await
    }

    async fn list_mobile_approvals_page(
        &self,
        tenant_id: Option<&str>,
        state: Option<&str>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<MobileApprovalRequest>, StorageError>;

    /// Insert many approval requests in one statement/transaction
    /// (`ON CONFLICT DO NOTHING` on `(device_id, instance_id, block_id)`).
    /// Returns the number of rows actually inserted.
    async fn insert_mobile_approvals_batch(
        &self,
        approvals: &[MobileApprovalRequest],
    ) -> Result<u64, StorageError> {
        let mut inserted = 0;
        for approval in approvals {
            if self.insert_mobile_approval(approval).await? {
                inserted += 1;
            }
        }
        Ok(inserted)
    }

    async fn expire_mobile_approvals(&self) -> Result<u64, StorageError>;

    // --- Commands ---

    async fn create_mobile_command(&self, command: &MobileCommand) -> Result<(), StorageError>;

    /// Insert a command whose id is deterministic (e.g. derived from a
    /// device-supplied request id). Returns `false`, writing nothing, when a
    /// command with that id already exists, so a retried request is idempotent.
    async fn create_mobile_command_if_absent(
        &self,
        command: &MobileCommand,
    ) -> Result<bool, StorageError>;

    /// Atomically persist a mobile command and its provider wake outbox row.
    async fn create_mobile_command_with_wake(
        &self,
        command: &MobileCommand,
        tenant_id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<uuid::Uuid, StorageError>;

    async fn fetch_pending_commands(
        &self,
        device_id: &str,
        limit: u32,
    ) -> Result<Vec<MobileCommand>, StorageError>;

    async fn ack_mobile_commands(
        &self,
        device_id: &str,
        command_ids: &[String],
    ) -> Result<u64, StorageError>;

    async fn cleanup_acked_commands(&self, older_than_secs: i64) -> Result<u64, StorageError>;

    async fn cleanup_expired_commands(&self, ttl_secs: i64) -> Result<u64, StorageError>;
}

// ============================================================================
// Sub-trait 12: ContinuityStore
// ============================================================================

/// Durable portable-execution state. Compare-and-swap methods are the only
/// supported way to advance ownership, handoff, and effect state.
#[async_trait]
pub trait ContinuityStore: Send + Sync + 'static {
    /// Permanent compact evidence that a relay ran on the wrong runtime.
    /// Physical identity is globally unique; this fact survives hot/native GC.
    /// It prevents automatic resume and new destination dispatch, not access checks.
    async fn is_delegation_proxy_quarantined(
        &self,
        instance_id: orch8_types::ids::InstanceId,
    ) -> Result<bool, StorageError>;
    async fn get_published_delegation_input(
        &self,
        tenant: &TenantId,
        task: uuid::Uuid,
    ) -> Result<Option<delegation_input::PublishedDelegationInput>, StorageError>;
    async fn get_published_delegation_definition(
        &self,
        tenant: &TenantId,
        task: uuid::Uuid,
    ) -> Result<Option<delegation_definition::PublishedDelegationDefinition>, StorageError>;
    async fn get_delegation_publication(
        &self,
        tenant: &TenantId,
        id: uuid::Uuid,
    ) -> Result<Option<delegation_publication::DelegationPublication>, StorageError>;
    async fn publish_delegation(
        &self,
        intent: &delegation_publication::DelegationPublishIntent,
    ) -> Result<delegation_publication::DelegationPublishResult, StorageError>;

    /// Permanent, globally unique physical identity fence, independent of tenant
    /// and continuity history GC. This does not authorize resource reads or
    /// establish that an offline owner has stopped. Use it before admitting
    /// forward execution when missing continuity history would mean legacy work.
    async fn is_physical_instance_retired(
        &self,
        instance_id: InstanceId,
    ) -> Result<bool, StorageError>;

    async fn create_continuity_execution(
        &self,
        execution: &ContinuityExecution,
    ) -> Result<(), StorageError>;

    /// Return the durable execution scope for an instance, creating the
    /// supplied candidate when absent.
    ///
    /// `create_continuity_execution` is protected by unique constraints on
    /// both continuity ID and current instance. If concurrent dispatchers race
    /// to create the same scope, the loser re-reads the winner. A create error
    /// is only suppressed when that durable winner is observable.
    async fn ensure_continuity_execution(
        &self,
        candidate: &ContinuityExecution,
    ) -> Result<ContinuityExecution, StorageError> {
        if let Some(existing) = self
            .get_continuity_execution_touching_instance(
                &candidate.tenant_id,
                candidate.current_instance_id,
            )
            .await?
        {
            return Ok(existing);
        }

        match self.create_continuity_execution(candidate).await {
            Ok(()) => Ok(candidate.clone()),
            Err(create_error) => self
                .get_continuity_execution_touching_instance(
                    &candidate.tenant_id,
                    candidate.current_instance_id,
                )
                .await?
                .ok_or(create_error),
        }
    }

    async fn get_continuity_execution(
        &self,
        tenant_id: &TenantId,
        id: ContinuityId,
    ) -> Result<Option<ContinuityExecution>, StorageError>;

    async fn get_continuity_execution_by_instance(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
    ) -> Result<Option<ContinuityExecution>, StorageError>;

    /// The continuity execution whose ownership history contains
    /// `instance_id` — either as its current instance or as a former
    /// location (a handed-off source). Callers compare
    /// `current_instance_id` to detect a superseded local instance.
    async fn get_continuity_execution_touching_instance(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
    ) -> Result<Option<ContinuityExecution>, StorageError> {
        self.get_continuity_execution_by_instance(tenant_id, instance_id)
            .await
    }

    async fn list_continuity_locations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity::ContinuityLocation>, StorageError>;

    /// Replace an owner only while the epoch/runtime compare token is current.
    /// A captured, sealed or retired source cut forbids reviving its physical
    /// source through this generic operation; abort and acknowledgement use
    /// their own atomic protocols. The next record must keep tenant/continuity.
    async fn cas_continuity_owner(
        &self,
        tenant_id: &TenantId,
        id: ContinuityId,
        expected_epoch: ExecutionEpoch,
        expected_owner: RuntimeId,
        next: &ContinuityExecution,
    ) -> Result<bool, StorageError>;

    /// Release a staged migration owner and insert its durable state in one transaction.
    async fn release_migrated_instance(
        &self,
        staged: &ContinuityExecution,
        state: &orch8_types::migration::MigratedInstanceState,
    ) -> Result<bool, StorageError> {
        if !state.is_empty() {
            return Err(StorageError::Unsupported("migration state import".into()));
        }
        let next = ContinuityExecution {
            state: orch8_types::continuity::OwnershipState::Owned,
            updated_at: chrono::Utc::now(),
            ..staged.clone()
        };
        self.cas_continuity_owner(
            &staged.tenant_id,
            staged.continuity_id,
            staged.epoch,
            staged.owner_runtime_id,
            &next,
        )
        .await
    }

    async fn create_handoff(&self, handoff: &ExecutionHandoff) -> Result<(), StorageError>;

    async fn get_handoff(
        &self,
        tenant_id: &TenantId,
        id: HandoffId,
    ) -> Result<Option<ExecutionHandoff>, StorageError>;

    async fn list_handoffs(
        &self,
        _tenant_id: &TenantId,
        _continuity_id: ContinuityId,
        _before: Option<HandoffId>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::continuity::HandoffSummary>, StorageError> {
        Err(StorageError::Unsupported("handoff history".into()))
    }

    async fn cas_handoff(
        &self,
        tenant_id: &TenantId,
        id: HandoffId,
        expected_state: HandoffState,
        expected_version: u64,
        next: &ExecutionHandoff,
    ) -> Result<bool, StorageError>;

    /// Atomically accept a handoff and transfer execution ownership. Returns
    /// false when either the handoff CAS token or ownership epoch is stale.
    async fn accept_handoff(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        accepted_handoff: &ExecutionHandoff,
        expected_execution: &ContinuityExecution,
        accepted_execution: &ContinuityExecution,
    ) -> Result<bool, StorageError>;

    /// Atomically attach an exported capsule and move ownership into the
    /// transferring state without advancing the epoch.
    async fn commit_handoff_export(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        exported_handoff: &ExecutionHandoff,
        expected_execution: &ContinuityExecution,
        transferring_execution: &ContinuityExecution,
    ) -> Result<bool, StorageError>;

    /// Commit source ownership, exported handoff, and its provenance boundary
    /// together. A conflicting chain predecessor rolls back all three writes.
    async fn commit_handoff_export_with_provenance(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        exported_handoff: &ExecutionHandoff,
        expected_execution: &ContinuityExecution,
        transferring_execution: &ContinuityExecution,
        provenance: &ProvenanceEntry,
    ) -> Result<bool, StorageError> {
        let _ = (
            tenant_id,
            expected_handoff,
            exported_handoff,
            expected_execution,
            transferring_execution,
            provenance,
        );
        Err(StorageError::Unsupported("atomic export provenance".into()))
    }

    /// Atomically schedule the paused destination and record the handoff as
    /// resumed. Returns false when either compare-and-swap token is stale.
    async fn resume_handoff(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        resumed_handoff: &ExecutionHandoff,
        destination_instance_id: InstanceId,
    ) -> Result<bool, StorageError>;

    async fn save_capsule_manifest(&self, manifest: &CapsuleManifest) -> Result<(), StorageError>;

    async fn get_capsule_manifest(
        &self,
        tenant_id: &TenantId,
        id: CapsuleId,
    ) -> Result<Option<CapsuleManifest>, StorageError>;

    /// Idempotently import a capsule by atomically claiming the destination,
    /// creating its paused local instance, and storing its checkpoint.
    async fn import_capsule_instance(
        &self,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance: &TaskInstance,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<InstanceId, StorageError>;

    /// Atomically import the checkpoint and complete output history with the
    /// paused instance and immutable capsule binding. Replays return the first
    /// instance without modifying its history. Output identities must already
    /// be remapped to the destination instance.
    ///
    /// Custom backends must implement the transaction before accepting output
    /// evidence; the fallback never publishes a partially restored instance.
    async fn import_capsule_instance_with_outputs(
        &self,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance: &TaskInstance,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
        outputs: &[orch8_types::output::BlockOutput],
    ) -> Result<InstanceId, StorageError> {
        if !outputs.is_empty() {
            return Err(StorageError::Unsupported(
                "atomic capsule output import".into(),
            ));
        }
        self.import_capsule_instance(capsule_id, destination_runtime_id, instance, checkpoint)
            .await
    }

    /// Publish complete capsule recovery state and its immutable binding in a
    /// single transaction. Validate ownership, unique identities and the tree
    /// before writing. Replays preserve all existing destination state.
    async fn import_capsule_snapshot(
        &self,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        snapshot: &crate::restore::InstanceSnapshot,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<InstanceId, StorageError> {
        if !snapshot.nodes.is_empty() || !snapshot.payloads.is_empty() {
            return Err(StorageError::Unsupported(
                "atomic capsule execution-state import".into(),
            ));
        }
        self.import_capsule_instance_with_outputs(
            capsule_id,
            destination_runtime_id,
            &snapshot.instance,
            checkpoint,
            &snapshot.outputs,
        )
        .await
    }

    /// Idempotently bind a capsule to an instance hosted by an external
    /// runtime. Unlike `import_capsule_instance`, this records control-plane
    /// evidence only; the instance and checkpoint remain in the destination
    /// runtime's local store.
    async fn record_external_capsule_import(
        &self,
        tenant_id: &TenantId,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance_id: InstanceId,
        imported_at: DateTime<Utc>,
    ) -> Result<InstanceId, StorageError>;

    /// Verify that an imported instance was created from the given capsule for
    /// the destination runtime. Import records are immutable.
    async fn is_capsule_import_instance(
        &self,
        tenant_id: &TenantId,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance_id: InstanceId,
    ) -> Result<bool, StorageError>;

    async fn upsert_runtime_capabilities(
        &self,
        tenant_id: &TenantId,
        capabilities: &RuntimeCapabilities,
    ) -> Result<(), StorageError>;

    async fn list_runtime_capabilities(
        &self,
        tenant_id: &TenantId,
        observed_after: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<RuntimeCapabilities>, StorageError>;

    /// Primary-key lookup of one *live* runtime registration (`expires_at >
    /// observed_after`). Prefer this over scanning [`list_runtime_capabilities`]
    /// whenever the runtime id is known: the list is capped, so in a tenant
    /// with thousands of phones a specific cloud/desktop runtime can fall
    /// outside the window.
    ///
    /// [`list_runtime_capabilities`]: ContinuityStore::list_runtime_capabilities
    async fn get_runtime_capability(
        &self,
        tenant_id: &TenantId,
        runtime_id: RuntimeId,
        observed_after: DateTime<Utc>,
    ) -> Result<Option<RuntimeCapabilities>, StorageError>;

    /// Live registrations restricted to `kinds` (empty = every kind), at most
    /// `per_kind_limit` per kind (most recently observed first), so a large
    /// fleet of one kind (phones) cannot crowd out the others.
    async fn list_runtime_capabilities_by_kind(
        &self,
        tenant_id: &TenantId,
        observed_after: DateTime<Utc>,
        kinds: &[orch8_types::continuity::RuntimeKind],
        per_kind_limit: u32,
    ) -> Result<Vec<RuntimeCapabilities>, StorageError>;

    /// Delete registrations that expired before `expired_before` (all tenants),
    /// at most `limit` rows. Returns the number deleted.
    async fn prune_expired_runtime_capabilities(
        &self,
        expired_before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError>;

    async fn create_effect_receipt(&self, receipt: &EffectReceipt) -> Result<(), StorageError>;

    /// Insert a deterministic receipt if absent and return the durable value.
    /// Low-level explicit-ID operation; engine preparation uses `ensure_effect_attempt`.
    async fn ensure_effect_receipt(
        &self,
        receipt: &EffectReceipt,
    ) -> Result<EffectReceipt, StorageError>;

    /// Atomically select the identity for one active logical invocation.
    /// Retry/concurrent preparation returns the same receipt. Iteration
    /// retirement clears the binding, so a new loop intent gets a fresh ID.
    /// `legacy_id` permits adoption of an existing pre-binding receipt without
    /// replaying a committed or ambiguous effect during a coordinated upgrade.
    async fn ensure_effect_attempt(
        &self,
        candidate: &EffectReceipt,
        legacy_id: orch8_types::continuity::EffectId,
    ) -> Result<EffectReceipt, StorageError> {
        let _ = (candidate, legacy_id);
        Err(StorageError::Unsupported(
            "atomic effect attempt identity".into(),
        ))
    }

    /// Find an unresolved (`dispatched` or `unknown`) receipt for this exact
    /// active retry attempt of a block; retired iteration history is excluded.
    /// Scoped to `attempt` so a prior attempt that
    /// ended `unknown` (ambiguous outcome, needs operator/verifier
    /// resolution) blocks re-entry into *that* attempt — e.g. crash
    /// recovery, or two workers racing the same attempt — without also
    /// blocking every later attempt the retry policy legitimately creates.
    async fn find_unresolved_effect_receipt(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        instance_id: InstanceId,
        block_id: &orch8_types::ids::BlockId,
        attempt: u32,
    ) -> Result<Option<EffectReceipt>, StorageError>;

    /// Retire active invocation identities at an iteration boundary. Preserve
    /// ambiguous outcomes and history required by enabled workflow invariants.
    /// Returns the number of receipts physically pruned. Custom backends must
    /// implement the atomic reset protocol before enabling loop side effects.
    async fn retire_effect_attempts_for_blocks(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        let _ = (tenant_id, instance_id, block_ids);
        Err(StorageError::Unsupported(
            "effect invocation retirement".into(),
        ))
    }

    /// As above, only while the original scheduler claim remains current.
    async fn retire_effect_attempts_for_blocks_claimed(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        let _ = (tenant_id, instance_id, block_ids, claim_token);
        Err(StorageError::Unsupported(
            "claimed effect invocation retirement".into(),
        ))
    }

    /// Retire active child invocations for a new composite attempt while
    /// preserving effect history. An unresolved receipt refuses retirement.
    async fn retire_composite_retry_effects(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<ClaimedRead<Option<EffectReceipt>>, StorageError> {
        let _ = (tenant_id, instance_id, block_ids, claim_token);
        Err(StorageError::Unsupported(
            "effect-preserving composite retry".into(),
        ))
    }

    /// Delete every effect receipt recorded for the given blocks of an
    /// instance, regardless of state or attempt. Callers that wipe
    /// `block_outputs` back to a clean, attempt-0 slate for a block (DLQ
    /// "resume from block" surgery, fork-target reset) must pair it with
    /// this call — otherwise a stale (often `unknown`) receipt from the
    /// wiped attempt survives in `effect_receipts` and
    /// `EffectGuard::begin`'s per-attempt lookup blocks the fresh re-run
    /// before it can even start.
    async fn delete_effect_receipts_for_blocks(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[orch8_types::ids::BlockId],
    ) -> Result<u64, StorageError>;

    /// Remove iteration receipts only under this original running claim.
    /// None means ownership was lost and no receipt was changed.
    async fn delete_effect_receipts_for_blocks_claimed(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError>;

    async fn get_effect_receipt(
        &self,
        tenant_id: &TenantId,
        id: EffectId,
    ) -> Result<Option<EffectReceipt>, StorageError>;

    /// Compare-and-set preparation or settlement evidence. This low-level
    /// mutation is not a runtime admission fence; dispatching runtimes must use
    /// `dispatch_effect_receipt_owned` before invoking external code.
    async fn cas_effect_receipt(
        &self,
        tenant_id: &TenantId,
        id: EffectId,
        expected_state: EffectState,
        next: &EffectReceipt,
    ) -> Result<bool, StorageError>;

    /// Commit an explicit effect settlement and its provenance together.
    /// Compares the entire expected receipt, preserves its immutable identity,
    /// and refuses stale continuity epochs or consumed chain predecessors.
    /// This is evidence settlement, never worker ownership or runtime admission.
    async fn resolve_effect_with_provenance(
        &self,
        expected: &EffectReceipt,
        next: &EffectReceipt,
        entry: &ProvenanceEntry,
    ) -> Result<effect_resolution::EffectResolutionCommit, StorageError>;

    /// Atomically transition a prepared receipt to dispatched only when it is
    /// the first active effect with the same kind, destination, and request
    /// fingerprint in this continuity execution.
    /// Dispatch only while the captured instance claim, continuity owner and
    /// epoch remain live. The authority read and receipt transition are one
    /// transaction; guarded requests also serialize their duplicate check.
    async fn dispatch_effect_receipt_owned(
        &self,
        tenant_id: &TenantId,
        next: &EffectReceipt,
        fence: &EffectDispatchFence,
        at_most_once: bool,
    ) -> Result<orch8_types::continuity::EffectDispatchOutcome, StorageError> {
        let _ = (tenant_id, next, fence, at_most_once);
        Err(StorageError::Unsupported(
            "atomic owned effect dispatch".into(),
        ))
    }

    /// Legacy duplicate-check primitive without instance/ownership admission.
    /// Runtime dispatch uses `dispatch_effect_receipt_owned` instead.
    async fn dispatch_effect_receipt_at_most_once(
        &self,
        tenant_id: &TenantId,
        next: &EffectReceipt,
    ) -> Result<orch8_types::continuity::EffectDispatchOutcome, StorageError>;

    async fn list_effect_receipts(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<EffectReceipt>, StorageError>;

    /// List unresolved effects for one tenant, oldest first.
    async fn list_unknown_effect_receipts(
        &self,
        tenant_id: &TenantId,
        limit: u32,
        after: Option<(DateTime<Utc>, orch8_types::continuity::EffectId)>,
    ) -> Result<Vec<EffectReceipt>, StorageError>;

    /// Read complete compensation evidence from one SELECT snapshot. Decode
    /// raw rows incrementally and retain compact actionable outcomes plus all
    /// unsettled work. Memory scales with plan evidence, not raw history.
    async fn collect_compensation_effects(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<Vec<CompensationEffect>, StorageError> {
        let _ = (tenant_id, continuity_id);
        Err(StorageError::Unsupported(
            "complete compensation evidence".into(),
        ))
    }

    /// State counts over the complete ledger plus at most 16 unresolved and
    /// unknown witnesses, all from one backend snapshot. No prefix verdicts.
    async fn summarize_effect_receipts(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<EffectLedgerStatus, StorageError> {
        let _ = (tenant_id, continuity_id);
        Err(StorageError::Unsupported(
            "complete effect state summary".into(),
        ))
    }

    /// Audit all dispatched/committed/unknown/verified receipts in one backend
    /// snapshot. The result bounds witnesses, never the rows used for verdicts.
    /// A proposed dispatch replaces its stored ID rather than counting it twice.
    async fn audit_effect_at_most_once(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        kind: orch8_types::continuity::EffectKind,
        candidate: Option<&EffectReceipt>,
    ) -> Result<EffectAtMostOnceAudit, StorageError> {
        let _ = (tenant_id, continuity_id, kind, candidate);
        Err(StorageError::Unsupported(
            "complete effect guard audit".into(),
        ))
    }

    /// Keyset page of at most 1,000 receipts, ordered by physical SQL
    /// (`created_at`, `id`). Use this for complete enumeration; the legacy list
    /// is capped at 10,000. Zero limit returns an empty terminal page.
    /// Pages do not establish a snapshot: exporters must also fence writers.
    async fn page_effect_receipts(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        after: Option<&EffectReceiptCursor>,
        limit: u32,
    ) -> Result<EffectReceiptPage, StorageError> {
        let _ = (tenant_id, continuity_id, after, limit);
        Err(StorageError::Unsupported(
            "effect receipt pagination".into(),
        ))
    }

    /// Active invocation aliases and reset boundaries for one source location.
    async fn export_effect_attempts(
        &self,
        owner: &ContinuityExecution,
    ) -> Result<
        (
            Vec<orch8_types::continuity::CapsuleEffectBinding>,
            Vec<BlockId>,
        ),
        StorageError,
    > {
        let _ = owner;
        Err(StorageError::Unsupported("portable effect attempts".into()))
    }

    /// Effective current plus execution-frozen commit guards. A kind filter is
    /// applied before the bound; None is used for complete capsule export.
    async fn load_effect_guards(
        &self,
        tenant: &TenantId,
        continuity: ContinuityId,
        sequence: SequenceId,
        version: i32,
        kind: Option<orch8_types::continuity::EffectKind>,
    ) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        let _ = (tenant, continuity, sequence, version, kind);
        Err(StorageError::Unsupported("portable effect guards".into()))
    }

    /// Read a bounded local migration recovery point without changing native
    /// or continuity authority. Registers expiry cleanup before artifact I/O.
    async fn prepare_local_migration_snapshot(
        &self,
        request: &crate::local_migration::LocalMigrationSnapshotRequest,
    ) -> Result<crate::local_migration::LocalMigrationSnapshotCapture, StorageError> {
        let _ = request;
        Err(StorageError::Unsupported(
            "local migration recovery snapshots".into(),
        ))
    }

    /// Capture one consistent source state and revoke source admission before
    /// any artifact publication. Retries return the durable original cut.
    async fn capture_capsule_cut(
        &self,
        request: &crate::capsule_export::CapsuleCutRequest,
    ) -> Result<crate::capsule_export::CapsuleCutCapture, StorageError> {
        let _ = request;
        Err(StorageError::Unsupported(
            "durable capsule source cut".into(),
        ))
    }
    /// Persist the immutable transport header and ciphertext before upload.
    async fn seal_capsule_cut(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
        manifest: &CapsuleManifest,
        sealed: &[u8],
    ) -> Result<crate::capsule_export::CapsuleSourceCut, StorageError> {
        let _ = (tenant, id, manifest, sealed);
        Err(StorageError::Unsupported(
            "durable capsule source cut".into(),
        ))
    }
    /// A pre-seal validation failure may safely restore local ownership. Once
    /// sealed, only explicit coordinator reconciliation can retire the cut.
    async fn abort_preparing_capsule_cut(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
    ) -> Result<bool, StorageError> {
        let _ = (tenant, id);
        Err(StorageError::Unsupported(
            "durable capsule source cut".into(),
        ))
    }

    /// Record explicit trusted-host acknowledgement of destination acceptance.
    /// The caller must obtain backend/app ownership confirmation first. Only a
    /// sealed cut and its exact next epoch/destination are accepted. This drops
    /// the database retry ciphertext, retaining an immutable compact receipt;
    /// it does not itself delete the external artifact or resume the source.
    async fn acknowledge_capsule_cut(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
        accepted: &ContinuityExecution,
    ) -> Result<crate::capsule_export::CapsuleCutReceipt, StorageError> {
        let _ = (tenant, id, accepted);
        Err(StorageError::Unsupported(
            "capsule source acknowledgement".into(),
        ))
    }

    /// Whether a frozen source cut still permits publication. Exporters check
    /// before and after external I/O; missing/retired cuts return false.
    async fn capsule_cut_publishable(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
    ) -> Result<bool, StorageError> {
        let _ = (tenant, id);
        Err(StorageError::Unsupported(
            "capsule publication fence".into(),
        ))
    }

    /// Claim a bounded fair batch of durable artifact-deletion tombstones.
    /// Move their next sweep to `retry_at` before external I/O. Tombstones remain
    /// eligible for future sweeps even after deletion, catching late uploads and
    /// surviving source-history purge. `retry_at` must be later than `now`.
    async fn claim_retired_capsule_artifacts(
        &self,
        now: DateTime<Utc>,
        retry_at: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<String>, StorageError> {
        let _ = (now, retry_at, limit);
        Ok(Vec::new())
    }

    /// Atomically accept a proof-bound imported capsule and schedule its paused
    /// instance. Exact accepted retries perform no writes. The trusted host
    /// must obtain app/backend ownership acknowledgement before calling this.
    async fn activate_capsule_import(
        &self,
        tenant: &TenantId,
        capsule: CapsuleId,
        runtime: RuntimeId,
        instance: InstanceId,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let _ = (tenant, capsule, runtime, instance, now);
        Err(StorageError::Unsupported(
            "atomic capsule activation".into(),
        ))
    }

    /// Atomic snapshot, immutable receipt evidence, current-location aliases,
    /// pending ownership and import digest. Replays never downgrade outcomes.
    async fn import_capsule_recovery(
        &self,
        capsule_id: CapsuleId,
        runtime: RuntimeId,
        snapshot: &crate::restore::InstanceSnapshot,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
        effects: Option<&crate::portable_effects::CapsuleEffectImport>,
    ) -> Result<InstanceId, StorageError> {
        let _ = (capsule_id, runtime, snapshot, checkpoint, effects);
        Err(StorageError::Unsupported(
            "atomic portable effect recovery".into(),
        ))
    }

    /// List the universal effect ledger for one runtime-local instance.
    async fn list_instance_effect_receipts(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<EffectReceipt>, StorageError> {
        let Some(execution) = self
            .get_continuity_execution_by_instance(tenant_id, instance_id)
            .await?
        else {
            return Ok(Vec::new());
        };
        self.list_effect_receipts(tenant_id, execution.continuity_id, limit)
            .await
    }

    async fn append_provenance(&self, entry: &ProvenanceEntry) -> Result<(), StorageError>;

    /// Append the report and its provenance atomically while the observed owner and epoch match.
    /// Returns false on a changed owner or a concurrent append.
    async fn commit_residency_evaluation(
        &self,
        record: &orch8_types::continuity_advanced::RecordedResidencyEvaluation,
    ) -> Result<bool, StorageError> {
        let _ = record;
        Err(StorageError::Unsupported(
            "stored residency evaluations".into(),
        ))
    }

    async fn get_residency_evaluation(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        evaluation_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::continuity_advanced::RecordedResidencyEvaluation>, StorageError>
    {
        let _ = (tenant_id, continuity_id, evaluation_id);
        Err(StorageError::Unsupported(
            "stored residency evaluations".into(),
        ))
    }

    /// Page typed residency reports newest first using a scoped evaluation ID as the cursor.
    async fn list_residency_evaluations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        before: Option<uuid::Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::ResidencyEvaluationSummary>, StorageError>
    {
        let _ = (tenant_id, continuity_id, before, limit);
        Err(StorageError::Unsupported(
            "stored residency evaluation inventory".into(),
        ))
    }

    /// Return the current chain head without loading the retained history.
    async fn get_provenance_head(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<Option<ProvenanceEntry>, StorageError>;

    /// Read a stored entry by scope and ID without traversing the rooted chain.
    async fn get_provenance_entry(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        entry_id: uuid::Uuid,
    ) -> Result<Option<ProvenanceEntry>, StorageError> {
        let _ = (tenant_id, continuity_id, entry_id);
        Err(StorageError::Unsupported(
            "exact provenance entry lookup".into(),
        ))
    }

    async fn list_provenance(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<ProvenanceEntry>, StorageError>;

    /// Persist a verified federation message exactly once.
    ///
    /// Returns `false` when the peer/message tuple was already retained. The
    /// uniqueness constraint is the replay boundary; callers must verify the
    /// signature and epoch before invoking this method.
    async fn accept_federation_message(
        &self,
        envelope: &FederationEnvelope,
        envelope_sha256: &str,
        accepted_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Reserve the shared replay key and append typed provenance in one transaction.
    /// Returns false if the epoch changed, replay was recorded, or another append won.
    async fn commit_federation_acceptance(
        &self,
        record: &orch8_types::continuity_advanced::RecordedFederationAcceptance,
        replay_until: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let _ = (record, replay_until);
        Err(StorageError::Unsupported(
            "atomic federation acceptance".into(),
        ))
    }

    async fn get_federation_acceptance(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        receipt_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationAcceptance>, StorageError>
    {
        let _ = (tenant_id, continuity_id, receipt_id);
        Err(StorageError::Unsupported(
            "stored federation acceptance".into(),
        ))
    }

    /// Store a signed envelope with its provenance while the reviewed epoch is current.
    async fn commit_federation_signature(
        &self,
        record: &orch8_types::continuity_advanced::RecordedFederationSignature,
    ) -> Result<bool, StorageError> {
        let _ = record;
        Err(StorageError::Unsupported(
            "stored federation signature".into(),
        ))
    }

    async fn get_federation_signature(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        receipt_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationSignature>, StorageError>
    {
        let _ = (tenant_id, continuity_id, receipt_id);
        Err(StorageError::Unsupported(
            "stored federation signature".into(),
        ))
    }

    // --- Federation transport (trust registry, outbound calls, region fence) ---

    /// Insert or replace a tenant's trust-registry entry for one peer.
    async fn upsert_federation_peer(
        &self,
        peer: &orch8_types::federation::FederationPeerRecord,
    ) -> Result<(), StorageError>;

    async fn get_federation_peer(
        &self,
        tenant_id: &TenantId,
        peer_id: orch8_types::continuity_advanced::FederationPeerId,
    ) -> Result<Option<orch8_types::federation::FederationPeerRecord>, StorageError>;

    async fn list_federation_peers(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::federation::FederationPeerRecord>, StorageError>;

    /// Returns `false` when no such entry existed.
    async fn delete_federation_peer(
        &self,
        tenant_id: &TenantId,
        peer_id: orch8_types::continuity_advanced::FederationPeerId,
    ) -> Result<bool, StorageError>;

    /// Insert an outbound call unless `(tenant_id, call_id)` already exists.
    /// Returns `true` when this call inserted the row.
    async fn create_federation_call(
        &self,
        call: &orch8_types::federation::FederationCall,
    ) -> Result<bool, StorageError>;

    /// Atomically retain the parent claim while inserting the call. `None`
    /// means claim lost; `Some(false)` means the call already existed.
    async fn create_federation_call_claimed(
        &self,
        call: &orch8_types::federation::FederationCall,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<bool>, StorageError>;

    async fn get_federation_call(
        &self,
        tenant_id: &TenantId,
        call_id: Uuid,
    ) -> Result<Option<orch8_types::federation::FederationCall>, StorageError>;

    /// List locators in call UUID order within the exact tenant and execution.
    async fn list_federation_call_locators(
        &self,
        _tenant_id: &TenantId,
        _instance_id: InstanceId,
        _block_id: Option<&BlockId>,
        _after: Option<Uuid>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::federation::FederationCallLocator>, StorageError> {
        Err(StorageError::Unsupported(
            "federation call lookup by execution".into(),
        ))
    }

    /// Compare-and-swap on `version`: persists `next` (whose `version` must
    /// be `expected_version + 1`) only if the stored row is still at
    /// `expected_version`.
    async fn cas_federation_call(
        &self,
        expected_version: u64,
        next: &orch8_types::federation::FederationCall,
    ) -> Result<bool, StorageError>;

    /// Calls that are not yet terminal-and-notified and whose `next_poll_at`
    /// is due, oldest first, across all tenants (poller input).
    async fn list_due_federation_calls(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::federation::FederationCall>, StorageError>;

    async fn get_region_fence(
        &self,
    ) -> Result<Option<orch8_types::federation::RegionFence>, StorageError>;

    /// Install or advance the singleton region fence. `expected_epoch = None`
    /// only succeeds when no fence exists; otherwise the stored epoch must
    /// equal `expected_epoch` and `next.epoch` must be exactly one greater.
    async fn advance_region_fence(
        &self,
        expected_epoch: Option<u64>,
        next: &orch8_types::federation::RegionFence,
    ) -> Result<bool, StorageError>;

    async fn save_incident_reproduction(
        &self,
        reproduction: &DlqIncidentReproduction,
    ) -> Result<(), StorageError>;

    async fn list_incident_reproductions(
        &self,
        tenant_id: &TenantId,
        fingerprint: &str,
        limit: u32,
    ) -> Result<Vec<DlqIncidentReproduction>, StorageError>;

    async fn list_incident_reproductions_after(
        &self,
        tenant_id: &TenantId,
        fingerprint: &str,
        after: orch8_types::continuity_advanced::IncidentCaseId,
        limit: u32,
    ) -> Result<Vec<DlqIncidentReproduction>, StorageError>;

    async fn get_incident_reproduction(
        &self,
        tenant_id: &TenantId,
        fingerprint: &str,
        id: orch8_types::continuity_advanced::IncidentCaseId,
    ) -> Result<Option<DlqIncidentReproduction>, StorageError>;

    async fn create_continuation_grant(
        &self,
        grant: &ContinuationGrant,
    ) -> Result<(), StorageError>;

    async fn get_continuation_grant(
        &self,
        tenant_id: &TenantId,
        id: ContinuationGrantId,
    ) -> Result<Option<ContinuationGrant>, StorageError>;

    /// Atomically consume an active, unexpired grant. A nonce can win once.
    async fn consume_continuation_grant(
        &self,
        tenant_id: &TenantId,
        id: ContinuationGrantId,
        nonce_sha256: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn cas_continuation_grant_state(
        &self,
        tenant_id: &TenantId,
        id: ContinuationGrantId,
        expected: ContinuationGrantState,
        next: &ContinuationGrant,
    ) -> Result<bool, StorageError>;

    async fn save_placement_decision(
        &self,
        decision: &PlacementDecision,
    ) -> Result<(), StorageError>;

    async fn get_placement_decision(
        &self,
        tenant_id: &TenantId,
        id: PlacementDecisionId,
    ) -> Result<Option<PlacementDecision>, StorageError>;

    async fn create_continuity_stream(&self, stream: &ContinuityStream)
    -> Result<(), StorageError>;

    async fn get_continuity_stream(
        &self,
        tenant_id: &TenantId,
        stream_id: StreamId,
    ) -> Result<Option<ContinuityStream>, StorageError>;

    /// Append exactly the next frame in a single transaction. Returns false
    /// for a stale epoch, expired stream, or non-contiguous sequence number.
    async fn append_stream_frame(&self, frame: &StreamFrame) -> Result<bool, StorageError>;

    async fn list_stream_frames(
        &self,
        tenant_id: &TenantId,
        stream_id: StreamId,
        after_sequence: Option<u64>,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<StreamFrame>, StorageError>;

    async fn retract_stream_frames(
        &self,
        tenant_id: &TenantId,
        stream_id: StreamId,
        epoch: ExecutionEpoch,
        after_sequence: u64,
    ) -> Result<u64, StorageError>;

    /// Stage immutable, bounded migration bytes until the target verifies the batch.
    async fn stage_migration_chunk(
        &self,
        tenant: &TenantId,
        digest: &str,
        index: u32,
        payload: &[u8],
    ) -> Result<bool, StorageError> {
        let _ = (tenant, digest, index, payload);
        Err(StorageError::Unsupported(
            "chunked migration imports".into(),
        ))
    }
    async fn read_migration_chunk(
        &self,
        tenant: &TenantId,
        digest: &str,
        index: u32,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let _ = (tenant, digest, index);
        Err(StorageError::Unsupported(
            "chunked migration imports".into(),
        ))
    }

    async fn clear_migration_chunks(
        &self,
        tenant: &TenantId,
        digest: &str,
    ) -> Result<(), StorageError> {
        let _ = (tenant, digest);
        Err(StorageError::Unsupported(
            "chunked migration imports".into(),
        ))
    }

    /// Store the first successful receipt and remove staged bytes in one transaction.
    async fn complete_migration_upload(
        &self,
        receipt: &orch8_types::migration::StagedMigrationImportReceipt,
    ) -> Result<(), StorageError> {
        let _ = receipt;
        Err(StorageError::Unsupported(
            "staged migration import receipts".into(),
        ))
    }

    async fn get_migration_upload_receipt(
        &self,
        tenant: &TenantId,
        digest: &str,
    ) -> Result<Option<orch8_types::migration::StagedMigrationImportReceipt>, StorageError> {
        let _ = (tenant, digest);
        Err(StorageError::Unsupported(
            "staged migration import receipts".into(),
        ))
    }

    async fn save_live_migration(
        &self,
        record: &orch8_types::continuity_advanced::LiveMigrationRecord,
    ) -> Result<(), StorageError>;

    async fn get_live_migration(
        &self,
        tenant_id: &TenantId,
        id: orch8_types::continuity_advanced::MigrationPlanId,
    ) -> Result<Option<orch8_types::continuity_advanced::LiveMigrationRecord>, StorageError>;

    /// Newest saved plans first. The cursor is a plan ID in the same tenant and execution.
    async fn list_live_migrations(
        &self,
        tenant_id: &TenantId,
        continuity_id: orch8_types::continuity::ContinuityId,
        before: Option<orch8_types::continuity_advanced::MigrationPlanId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::LiveMigrationSummary>, StorageError> {
        let _ = (tenant_id, continuity_id, before, limit);
        Err(StorageError::Unsupported("live migration history".into()))
    }

    async fn cas_live_migration(
        &self,
        tenant_id: &TenantId,
        expected: &orch8_types::continuity_advanced::LiveMigrationRecord,
        next: &orch8_types::continuity_advanced::LiveMigrationRecord,
    ) -> Result<bool, StorageError>;

    /// Atomically advance a migration record, continuity epoch, instance
    /// sequence/context/state, execution tree, and checkpoint. When
    /// `forbid_effects_epoch` is set, the transaction fails closed if that
    /// epoch has any dispatched/committed/unknown/verified effect receipt.
    async fn commit_live_migration_transition(
        &self,
        transition: LiveMigrationTransition<'_>,
    ) -> Result<bool, StorageError>;

    /// Atomically bind a plan to its unchanged source/effect snapshot, persist
    /// the run, stop forward admission and park the source. Existing worker
    /// outcomes remain settleable at the same ownership epoch. A stale source
    /// returns false; an existing run returns `StorageError::Conflict`. Custom backends
    /// must implement the transaction; the default refuses this operation.
    async fn begin_compensation_run(
        &self,
        start: CompensationStart<'_>,
    ) -> Result<bool, StorageError> {
        let _ = start;
        Err(StorageError::Unsupported(
            "atomic compensation startup".into(),
        ))
    }

    async fn create_compensation_run(
        &self,
        run: &orch8_types::continuity_advanced::CompensationRunRecord,
    ) -> Result<bool, StorageError>;

    /// The sole active run for a continuity, using the active-run unique
    /// index. This permits recovery when a legacy creation response was lost.
    async fn get_active_compensation_run(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<Option<orch8_types::continuity_advanced::CompensationRunRecord>, StorageError> {
        let _ = (tenant_id, continuity_id);
        Err(StorageError::Unsupported(
            "active compensation lookup".into(),
        ))
    }

    async fn get_compensation_run(
        &self,
        tenant_id: &TenantId,
        id: orch8_types::continuity_advanced::CompensationRunId,
    ) -> Result<Option<orch8_types::continuity_advanced::CompensationRunRecord>, StorageError>;

    /// Advance progress by exactly one version while preserving tenant,
    /// continuity, source instance and creation identity. Stale versions or
    /// changed persisted identity return false; invalid tenant/version inputs
    /// return `StorageError::Constraint` without writing.
    async fn cas_compensation_run(
        &self,
        tenant_id: &TenantId,
        expected_version: u64,
        next: &orch8_types::continuity_advanced::CompensationRunRecord,
    ) -> Result<bool, StorageError>;
}

/// Inputs to one atomic live-migration state transition. Grouping the fields
/// prevents apply and rollback call sites from accidentally swapping adjacent
/// state, sequence, or epoch arguments.
pub struct LiveMigrationTransition<'a> {
    pub tenant_id: &'a TenantId,
    pub expected_record: &'a orch8_types::continuity_advanced::LiveMigrationRecord,
    pub next_record: &'a orch8_types::continuity_advanced::LiveMigrationRecord,
    pub expected_execution: &'a ContinuityExecution,
    pub next_execution: &'a ContinuityExecution,
    pub expected_instance_state: orch8_types::instance::InstanceState,
    /// Native version captured with the local recovery point (apply), or the
    /// original applied timestamp (rollback). State alone cannot fence edits.
    pub expected_instance_updated_at: DateTime<Utc>,
    pub expected_checkpoint_id: Uuid,
    pub expected_source_fingerprint: &'a str,
    pub expected_target_sequence: &'a SequenceDefinition,
    pub next_instance_state: orch8_types::instance::InstanceState,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub next_sequence_id: SequenceId,
    pub next_context: &'a orch8_types::context::ExecutionContext,
    pub checkpoint: &'a orch8_types::checkpoint::Checkpoint,
    pub forbid_effects_epoch: Option<ExecutionEpoch>,
}

// ============================================================================
// Sub-traits 13-15: Continuity evidence and policy stores
// ============================================================================

#[async_trait]
pub trait InvariantStore: Send + Sync + 'static {
    async fn create_workflow_invariant(
        &self,
        invariant: &WorkflowInvariant,
    ) -> Result<(), StorageError>;

    /// List enabled synchronous at-most-once guards of this effect kind.
    /// Apply tenant/sequence/version, commit-guard and rule/kind predicates
    /// before the bounded result limit. Unrelated invariants cannot hide policy.
    async fn list_effect_commit_guards(
        &self,
        tenant_id: &TenantId,
        sequence_id: SequenceId,
        sequence_version: i32,
        kind: orch8_types::continuity::EffectKind,
        limit: u32,
    ) -> Result<Vec<WorkflowInvariant>, StorageError>;

    async fn list_workflow_invariants(
        &self,
        tenant_id: &TenantId,
        sequence_id: SequenceId,
        sequence_version: i32,
        limit: u32,
    ) -> Result<Vec<WorkflowInvariant>, StorageError>;

    /// Read one enabled rule applicable to the specified tenant, sequence and version.
    async fn get_enabled_workflow_invariant(
        &self,
        _tenant_id: &TenantId,
        _sequence_id: SequenceId,
        _sequence_version: i32,
        _id: InvariantId,
    ) -> Result<Option<WorkflowInvariant>, StorageError> {
        Err(StorageError::Unsupported(
            "exact workflow invariant lookup".into(),
        ))
    }

    /// Append a deduplicated result. Returns false when the same evidence was
    /// already evaluated for this tenant.
    async fn append_invariant_result(
        &self,
        tenant_id: &TenantId,
        result: &InvariantResult,
    ) -> Result<bool, StorageError>;

    async fn list_invariant_results(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<InvariantResult>, StorageError>;

    async fn get_invariant_result(
        &self,
        _tenant_id: &TenantId,
        _continuity_id: ContinuityId,
        _id: InvariantResultId,
    ) -> Result<Option<InvariantResult>, StorageError> {
        Err(StorageError::Unsupported(
            "exact invariant result lookup".into(),
        ))
    }

    async fn save_what_if_run(
        &self,
        run: &orch8_types::continuity_advanced::WhatIfRunRecord,
    ) -> Result<(), StorageError>;

    async fn list_what_if_runs(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WhatIfRunRecord>, StorageError>;
}

#[async_trait]
pub trait EvaluationStore: Send + Sync + 'static {
    /// Append a direct or deferred score exactly once by tenant/dedupe key.
    async fn append_evaluation_score(&self, score: &EvaluationScore) -> Result<bool, StorageError>;

    async fn list_evaluation_scores(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<EvaluationScore>, StorageError>;
}

#[async_trait]
pub trait AttentionStore: Send + Sync + 'static {
    async fn create_attention_task(&self, task: &AttentionTask) -> Result<(), StorageError>;

    async fn get_attention_task(
        &self,
        tenant_id: &TenantId,
        id: AttentionTaskId,
    ) -> Result<Option<AttentionTask>, StorageError>;

    /// List a bounded tenant/state page ordered by (deadline, task UUID).
    async fn list_attention_tasks(
        &self,
        _tenant_id: &TenantId,
        _state: orch8_types::continuity_advanced::AttentionState,
        _after: Option<(DateTime<Utc>, AttentionTaskId)>,
        _limit: u32,
    ) -> Result<Vec<AttentionTask>, StorageError> {
        Err(StorageError::Unsupported("attention task inventory".into()))
    }

    async fn claim_attention_task(
        &self,
        tenant_id: &TenantId,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn reassign_expired_attention_task(
        &self,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn decide_attention_task(
        &self,
        expected: &AttentionTask,
        decided: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Atomically reserve all dimensions against the execution's currently
    /// active reservations. Returns false for stale epochs or hard-limit
    /// exhaustion.
    async fn reserve_budget(
        &self,
        reservation: &BudgetReservation,
        budget: &orch8_types::instance::Budget,
    ) -> Result<bool, StorageError>;

    async fn get_budget_reservation(
        &self,
        tenant_id: &TenantId,
        id: orch8_types::continuity_advanced::BudgetReservationId,
    ) -> Result<Option<BudgetReservation>, StorageError>;

    async fn list_budget_reservations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<BudgetReservation>, StorageError>;

    /// Atomically transitions an active reservation to reconciled or released.
    /// Returns false when another caller already settled it or its epoch changed.
    async fn settle_budget_reservation(
        &self,
        reservation: &BudgetReservation,
    ) -> Result<bool, StorageError>;
}

// ============================================================================
// Sub-trait: AiStore — prompt registry, LLM response cache, tenant budgets
// ============================================================================

/// Storage for AI governance: immutable prompt versions + labels, the
/// `llm_call` response cache, and tenant spend budgets/alerts. Every method
/// is tenant-scoped; no query ever crosses tenants.
#[async_trait]
pub trait AiStore: Send + Sync + 'static {
    // === Prompt registry ===

    /// Insert a new immutable prompt version. Fails with
    /// [`StorageError::Conflict`] if `(tenant_id, name, version)` exists —
    /// callers allocate `version = latest + 1` and retry on conflict.
    async fn insert_prompt_version(
        &self,
        prompt: &orch8_types::ai::PromptTemplate,
    ) -> Result<(), StorageError>;

    async fn get_prompt_version(
        &self,
        tenant_id: &str,
        name: &str,
        version: i32,
    ) -> Result<Option<orch8_types::ai::PromptTemplate>, StorageError>;

    async fn get_latest_prompt_version(
        &self,
        tenant_id: &str,
        name: &str,
    ) -> Result<Option<orch8_types::ai::PromptTemplate>, StorageError>;

    /// Versions for a tenant (optionally one prompt), newest first.
    async fn list_prompt_versions(
        &self,
        tenant_id: &str,
        name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::ai::PromptTemplate>, StorageError>;

    /// Create or move a label (upsert on `(tenant_id, name, label)`).
    async fn upsert_prompt_label(
        &self,
        label: &orch8_types::ai::PromptLabel,
    ) -> Result<(), StorageError>;

    async fn get_prompt_label(
        &self,
        tenant_id: &str,
        name: &str,
        label: &str,
    ) -> Result<Option<orch8_types::ai::PromptLabel>, StorageError>;

    async fn list_prompt_labels(
        &self,
        tenant_id: &str,
        name: Option<&str>,
    ) -> Result<Vec<orch8_types::ai::PromptLabel>, StorageError>;

    async fn delete_prompt_label(
        &self,
        tenant_id: &str,
        name: &str,
        label: &str,
    ) -> Result<bool, StorageError>;

    // === LLM response cache ===

    /// Unexpired entry for `(tenant_id, cache_key)`.
    async fn get_llm_cache_entry(
        &self,
        tenant_id: &str,
        cache_key: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::ai::LlmCacheEntry>, StorageError>;

    /// Insert or replace the entry for `(tenant_id, cache_key)`.
    async fn put_llm_cache_entry(
        &self,
        entry: &orch8_types::ai::LlmCacheEntry,
    ) -> Result<(), StorageError>;

    /// Unexpired entries in one semantic partition, newest first.
    async fn list_llm_cache_partition(
        &self,
        tenant_id: &str,
        partition_key: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::ai::LlmCacheEntry>, StorageError>;

    /// Delete every cache entry of a tenant. Returns rows removed.
    async fn purge_llm_cache(&self, tenant_id: &str) -> Result<u64, StorageError>;

    /// GC: delete up to `limit` expired entries across tenants.
    async fn delete_expired_llm_cache(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError>;

    // === Tenant budgets ===

    /// Create or replace a budget (keyed by `id`, tenant-checked).
    async fn upsert_tenant_budget(
        &self,
        budget: &orch8_types::ai::TenantBudget,
    ) -> Result<(), StorageError>;

    async fn list_tenant_budgets(
        &self,
        tenant_id: &str,
    ) -> Result<Vec<orch8_types::ai::TenantBudget>, StorageError>;

    async fn delete_tenant_budget(
        &self,
        tenant_id: &str,
        id: uuid::Uuid,
    ) -> Result<bool, StorageError>;

    /// Insert an alert unless one already exists for `(budget_id,
    /// period_start, threshold_percent)`. Returns true when inserted, i.e.
    /// exactly one caller wins each threshold crossing.
    async fn record_budget_alert(
        &self,
        alert: &orch8_types::ai::BudgetAlert,
    ) -> Result<bool, StorageError>;

    /// Alerts for a tenant, newest first.
    async fn list_budget_alerts(
        &self,
        tenant_id: &str,
        limit: u32,
    ) -> Result<Vec<orch8_types::ai::BudgetAlert>, StorageError>;
}

// ============================================================================
// StorageBackend supertrait
// ============================================================================

// ============================================================================
// Sub-trait: TenancyStore (sub-tenants, embed theme, release targets)
// ============================================================================

/// Sub-tenant admission/metering, the embed theme, and release rollout
/// targets. See `docs/EMBEDDED.md`.
#[async_trait]
pub trait TenancyStore: Send + Sync + 'static {
    /// Atomically admit and insert `instances`, which must all share one
    /// `(tenant_id, sub_tenant)` with `sub_tenant` set. Under the same tenant
    /// lock as [`InstanceStore::create_instance_admitted`] it enforces the
    /// tenant pool (`max_active_instances` non-terminal instances), then the
    /// sub-tenant's stored caps (concurrent, and executions since
    /// [`orch8_types::sub_tenant::month_start`] of `now`), and appends one
    /// execution-ledger row per instance in the same transaction.
    ///
    /// Cap violations return `StorageError::QuotaExceeded` whose message
    /// starts with [`orch8_types::sub_tenant::SUB_TENANT_QUOTA_PREFIX`].
    async fn create_sub_tenant_instances_admitted(
        &self,
        instances: &[TaskInstance],
        max_active_instances: u64,
        now: DateTime<Utc>,
    ) -> Result<u64, StorageError>;

    async fn get_sub_tenant_limits(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
    ) -> Result<Option<orch8_types::sub_tenant::SubTenantLimits>, StorageError>;

    async fn put_sub_tenant_limits(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        limits: &orch8_types::sub_tenant::SubTenantLimits,
    ) -> Result<(), StorageError>;

    /// Per-sub-tenant activity in `[from, to)`, ordered by sub-tenant id.
    async fn sub_tenant_usage(
        &self,
        tenant_id: &TenantId,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<orch8_types::sub_tenant::SubTenantUsage>, StorageError>;

    /// Distinct `(tenant, sub_tenant)` pairs that started an execution since
    /// `since`, across all tenants (license soft-enforcement).
    async fn count_active_sub_tenants(&self, since: DateTime<Utc>) -> Result<u64, StorageError>;

    /// Insert `limits` for the sub-tenant only when it has no limits row yet
    /// (default caps for embed-started runs). `true` when inserted.
    async fn ensure_sub_tenant_limits(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        limits: &orch8_types::sub_tenant::SubTenantLimits,
    ) -> Result<bool, StorageError>;

    /// Suspend or resume a sub-tenant: while suspended, every embed token of
    /// the sub-tenant is refused (EM-04).
    async fn set_sub_tenant_suspended(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        suspended: bool,
    ) -> Result<(), StorageError>;

    /// Revoke one embed token by its `jti`; `expires_at` lets the row be
    /// purged once the token would have expired anyway.
    async fn revoke_embed_token(
        &self,
        tenant_id: &TenantId,
        jti: Uuid,
        expires_at: DateTime<Utc>,
    ) -> Result<(), StorageError>;

    /// Whether embed access is revoked: the sub-tenant is suspended, or the
    /// token `jti` was revoked.
    async fn embed_access_revoked(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        jti: Uuid,
    ) -> Result<bool, StorageError>;

    async fn get_embed_theme(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Option<orch8_types::sub_tenant::EmbedTheme>, StorageError>;

    async fn put_embed_theme(
        &self,
        tenant_id: &TenantId,
        theme: &orch8_types::sub_tenant::EmbedTheme,
    ) -> Result<(), StorageError>;

    /// Replace a release's sub-tenant rollout target unless promoted or rolled
    /// back. Returns `false` if the release is missing or its state disallows it.
    async fn set_release_target(
        &self,
        release_id: Uuid,
        target: Option<&orch8_types::release::ReleaseTarget>,
    ) -> Result<bool, StorageError>;
}

/// The core storage abstraction.
///
/// Object-safe for `dyn StorageBackend` dispatch.
/// Every method returns `Result<T, StorageError>`.
/// Batch methods exist for hot paths.
///
/// `StorageBackend` is a supertrait of all domain-scoped sub-traits.
/// Any type implementing all sub-traits automatically implements
/// `StorageBackend` via the blanket impl below.
pub trait StorageBackend:
    SequenceStore
    + InstanceStore
    + ExecutionTreeStore
    + OutputStore
    + SignalStore
    + WorkerStore
    + SchedulingStore
    + AdminStore
    + TelemetryStore
    + ResourceStore
    + MobileSyncStore
    + ContinuityStore
    + InvariantStore
    + EvaluationStore
    + AttentionStore
    + AiStore
    + TenancyStore
    + orch8_push::PushOutboxStore
    + Send
    + Sync
    + 'static
{
}

/// Blanket impl: any type implementing all sub-traits automatically
/// implements `StorageBackend`.
impl<T> StorageBackend for T where
    T: SequenceStore
        + InstanceStore
        + ExecutionTreeStore
        + OutputStore
        + SignalStore
        + WorkerStore
        + SchedulingStore
        + AdminStore
        + TelemetryStore
        + ResourceStore
        + MobileSyncStore
        + ContinuityStore
        + InvariantStore
        + EvaluationStore
        + AttentionStore
        + AiStore
        + TenancyStore
        + orch8_push::PushOutboxStore
        + Send
        + Sync
        + 'static
{
}
