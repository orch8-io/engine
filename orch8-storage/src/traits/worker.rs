#![allow(clippy::wildcard_imports)]
use super::*;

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

    /// Atomic report-aware acceptance. Custom backends must explicitly implement
    /// the report transaction; a legacy acceptance cannot silently drop logs.
    async fn accept_reported_worker_completion(
        &self,
        _task_id: Uuid,
        _claim: &WorkerClaim,
        _completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "atomic worker report acceptance".into(),
        ))
    }
    async fn resolve_reported_worker_task(
        &self,
        _resolution: &orch8_types::worker::WorkerTaskResolution,
        _evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "atomic worker report resolution".into(),
        ))
    }
    async fn claim_worker_reports(
        &self,
        _now: DateTime<Utc>,
        _lease_until: DateTime<Utc>,
        _task: Option<Uuid>,
        _limit: u32,
    ) -> Result<Vec<crate::worker_report::WorkerReportClaim>, StorageError> {
        Err(StorageError::Unsupported("worker report recovery".into()))
    }
    async fn apply_worker_report(
        &self,
        _application: &crate::worker_report::WorkerReportApplication,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "atomic worker report application".into(),
        ))
    }
    async fn worker_report_current(
        &self,
        _claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "worker report durable ordering".into(),
        ))
    }
    async fn worker_report_accounted(
        &self,
        _claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "worker report accounting receipt".into(),
        ))
    }
    async fn commit_worker_report_accounting(
        &self,
        _claim: &crate::worker_report::WorkerReportClaim,
        _change: Option<&crate::worker_report::WorkerBreakerChange>,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "atomic worker report accounting".into(),
        ))
    }
    async fn ack_worker_report(
        &self,
        _claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "worker report acknowledgement".into(),
        ))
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
    /// Allow one lookahead row beyond the public 1000-task page size.
    /// Break timestamp ties by ID so offsets are stable for a fixed dataset.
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
