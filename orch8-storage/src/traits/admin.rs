#![allow(clippy::wildcard_imports)]
use super::*;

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

    #[allow(clippy::too_many_arguments)]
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
