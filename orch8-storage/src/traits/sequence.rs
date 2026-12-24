#![allow(clippy::wildcard_imports)]
use super::*;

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
