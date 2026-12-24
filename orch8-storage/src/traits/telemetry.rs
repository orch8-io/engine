#![allow(clippy::wildcard_imports)]
use super::*;

#[async_trait]
pub trait TelemetryStore: Send + Sync + 'static {
    /// Coverage the backend can qualify after a successful dashboard read.
    async fn telemetry_dashboard_coverage(
        &self,
    ) -> Result<Option<TelemetryDashboardCoverage>, StorageError> {
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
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

    #[allow(clippy::too_many_arguments)]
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

// ============================================================================
// Sub-trait 12: ContinuityStore
// ============================================================================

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
