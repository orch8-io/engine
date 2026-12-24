#![allow(clippy::wildcard_imports)]
use super::*;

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
pub(crate) struct TriggerInventoryRow {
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
