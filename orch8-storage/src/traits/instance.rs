#![allow(clippy::wildcard_imports)]
use super::*;

#[async_trait]
pub trait InstanceStore: Send + Sync + 'static {
    /// Optional fused execution for trusted storage-free local handlers. The
    /// returned connection lease must never wrap arbitrary user code or nested
    /// storage operations. Other backends retain the ordinary fenced path.
    async fn begin_flat_run(
        &self,
    ) -> Result<Option<Box<dyn crate::flat_step::FlatRun>>, StorageError> {
        Ok(None)
    }

    /// Persisted compatibility gate; no sequential implementation can emulate it.
    async fn require_release_activation(&self) -> Result<(), StorageError> {
        Err(StorageError::Unsupported("release activation".into()))
    }
    /// Maintenance-only, permanent cutover after old writers are drained/fenced.
    async fn activate_release(&self) -> Result<(), StorageError> {
        Err(StorageError::Unsupported("release activation".into()))
    }

    /// Read the latest generation of one typed human-input gate, tenant scoped.
    async fn get_current_await(
        &self,
        _tenant: &TenantId,
        _instance: InstanceId,
        _block: &BlockId,
    ) -> Result<Option<orch8_types::await_record::AwaitRecord>, StorageError> {
        Err(StorageError::Unsupported("durable awaits".into()))
    }

    /// Nearest future indexed waiting deadline. Optional wake optimization;
    /// overdue work stays under the normal bounded claim/sweep path.
    async fn next_scheduler_deadline(
        &self,
        _now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        Ok(None)
    }

    /// Subscribe to optional backend commit hints. Unsupported backends use polling.
    async fn subscribe_scheduler_wakes(
        &self,
    ) -> Result<Option<Box<dyn crate::scheduler_wake::SchedulerWakeSubscription>>, StorageError>
    {
        Ok(None)
    }

    /// Atomically apply a tenant-scoped command, with stable replay identity.
    async fn apply_instance_tx(
        &self,
        command: &orch8_types::instance_tx::InstanceTx,
    ) -> Result<orch8_types::instance_tx::InstanceTxResult, StorageError> {
        let fingerprint = crate::instance_tx::fingerprint(command)?;
        self.apply_encoded_instance_tx(command, &fingerprint).await
    }

    /// Decorator boundary: fingerprint is measured before randomized encryption.
    #[doc(hidden)]
    async fn apply_encoded_instance_tx(
        &self,
        _command: &orch8_types::instance_tx::InstanceTx,
        _fingerprint: &str,
    ) -> Result<orch8_types::instance_tx::InstanceTxResult, StorageError> {
        Err(StorageError::Unsupported(
            "atomic instance transactions".into(),
        ))
    }

    /// Earliest retry/lease boundary for unfinished terminal policies or worker
    /// reports. Completed/ambiguous policies are excluded; blocked cleanup
    /// inherits the unfinished compensation policy's boundary.
    async fn next_recoverable_work_at(
        &self,
        _now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        Err(StorageError::Unsupported(
            "durable recovery activity".into(),
        ))
    }

    async fn claim_terminal_intents(
        &self,
        _now: DateTime<Utc>,
        _lease_until: DateTime<Utc>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::terminal::TerminalClaim>, StorageError> {
        Err(StorageError::Unsupported(
            "durable terminal policies".into(),
        ))
    }
    /// Read only the requested immutable generation evidence. Values remain
    /// encoded/sealed; encryption decorators open them after decrypting refs.
    async fn load_encoded_terminal_payloads(
        &self,
        _claim: &orch8_types::terminal::TerminalClaim,
        _ref_keys: &[String],
    ) -> Result<Vec<orch8_types::terminal::TerminalExternalizedPayload>, StorageError> {
        Err(StorageError::Unsupported(
            "frozen terminal payload evidence".into(),
        ))
    }
    /// Reconcile an unusable exact lease: obsolete physical generations become
    /// ambiguous; temporary local authority loss receives a bounded retry.
    async fn reconcile_terminal_claim(
        &self,
        _claim: &orch8_types::terminal::TerminalClaim,
        _retry_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "terminal claim reconciliation".into(),
        ))
    }
    async fn terminal_claim_is_current(
        &self,
        _claim: &orch8_types::terminal::TerminalClaim,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "terminal policy lease validation".into(),
        ))
    }
    async fn begin_terminal_dispatch(
        &self,
        _claim: &orch8_types::terminal::TerminalClaim,
        _step: &str,
    ) -> Result<orch8_types::terminal::TerminalDispatch, StorageError> {
        Err(StorageError::Unsupported(
            "terminal dispatch receipts".into(),
        ))
    }
    async fn complete_terminal_dispatch(
        &self,
        _claim: &orch8_types::terminal::TerminalClaim,
        _step: &str,
        _output: Option<&orch8_types::output::BlockOutput>,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "terminal dispatch receipts".into(),
        ))
    }
    async fn enqueue_terminal_webhooks(
        &self,
        _claim: &orch8_types::terminal::TerminalClaim,
        _entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported("terminal webhook policy".into()))
    }
    async fn settle_terminal_intent(
        &self,
        _claim: &orch8_types::terminal::TerminalClaim,
        _ambiguous: bool,
        _retry_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "terminal policy acknowledgement".into(),
        ))
    }

    /// Bounded indexed due-time selection. Cursor order is (deadline, instance ID).
    async fn list_due_waiting_deadlines(
        &self,
        _now: DateTime<Utc>,
        _after: Option<&orch8_types::deadline::DeadlineCursor>,
        _limit: u32,
    ) -> Result<Vec<orch8_types::deadline::DueDeadline>, StorageError> {
        Err(StorageError::Unsupported(
            "indexed instance deadlines".into(),
        ))
    }

    /// Guarded mixed-writer reconciliation. Normal writers register in `InstanceTx`.
    async fn replace_waiting_deadlines(
        &self,
        _id: InstanceId,
        _tenant: &TenantId,
        _expected_updated_at: DateTime<Utc>,
        _registrations: &[orch8_types::deadline::DeadlineRegistration],
    ) -> Result<bool, StorageError> {
        Err(StorageError::Unsupported(
            "instance deadline projection".into(),
        ))
    }

    async fn list_instance_events(
        &self,
        _tenant: &TenantId,
        _id: InstanceId,
        _after: u64,
        _limit: u32,
    ) -> Result<Vec<orch8_types::instance_tx::InstanceEvent>, StorageError> {
        Err(StorageError::Unsupported("instance events".into()))
    }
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
    /// Backends must override this operation atomically when payloads are
    /// externalized. The default rejects payload writes before mutation.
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
            return Err(StorageError::Unsupported(
                "atomic externalized instance creation".into(),
            ));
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
                return Err(StorageError::Unsupported(
                    "atomic externalized instance batch creation".into(),
                ));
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

    /// Atomically increment only the step counter under this tenant's original
    /// running claim and native continuity authority. `None` means authority
    /// was lost; implementations must not emulate this with a read/write pair.
    async fn increment_total_steps_claimed(
        &self,
        tenant_id: &TenantId,
        id: InstanceId,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u32>, StorageError> {
        let _ = (tenant_id, id, claim_token);
        Err(StorageError::Unsupported(
            "atomic claimed step counter".into(),
        ))
    }

    /// Atomically increment `context.runtime.total_steps_executed` and return
    /// the new value.
    ///
    /// Avoids the read + full-context rewrite the scheduler otherwise performs
    /// per completed step, and — critically — touches only the counter path, so
    /// concurrent `context.data` mutations made *during* step execution (e.g.
    /// `merge_context_data`) are not clobbered. Returns `0` when the instance no
    /// longer exists. Backends must supply an atomic implementation; the
    /// default rejects the operation before any mutation.
    async fn increment_total_steps(&self, id: InstanceId) -> Result<u32, StorageError> {
        let _ = id;
        Err(StorageError::Unsupported("atomic step counter".into()))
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
    /// Backends must override this operation atomically when payloads are
    /// externalized. The default rejects payload writes before mutation.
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
            return Err(StorageError::Unsupported(
                "atomic externalized context update".into(),
            ));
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

    /// Atomically save multiple externalized state entries through the core
    /// persistence contract, independently of optional resource access.
    /// Implementors that also implement `ResourceStore` should delegate to
    /// the same underlying atomic implementation.
    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError>;
}
