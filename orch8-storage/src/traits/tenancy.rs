#![allow(clippy::wildcard_imports)]
use super::*;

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
