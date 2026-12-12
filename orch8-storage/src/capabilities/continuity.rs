//! [`ContinuityStore`] domain capability. Root-level reexports preserve the compatibility API.

use crate::{
    BlockId, CapsuleId, CapsuleManifest, ClaimedRead, CompensationEffect, CompensationStart,
    ContinuationGrant, ContinuationGrantId, ContinuationGrantState, ContinuityExecution,
    ContinuityId, ContinuityStream, DateTime, DlqIncidentReproduction, EffectAtMostOnceAudit,
    EffectDispatchFence, EffectId, EffectLedgerStatus, EffectReceipt, EffectReceiptCursor,
    EffectReceiptPage, EffectState, ExecutionEpoch, ExecutionHandoff, FederationEnvelope,
    HandoffId, HandoffState, InstanceId, LiveMigrationTransition, PlacementDecision,
    PlacementDecisionId, ProvenanceEntry, RuntimeCapabilities, RuntimeId, SequenceId, StorageError,
    StreamFrame, StreamId, TaskInstance, TenantId, Utc, Uuid, delegation_definition,
    delegation_input, delegation_publication, effect_resolution,
};
use async_trait::async_trait;

#[async_trait]
pub trait ContinuityStore: Send + Sync + 'static {
    /// Deactivate only this original claimed run behind the exact observed
    /// nonlocal owner. Native storage derives the stop/deferral state; no
    /// context, outputs or waits can accompany this narrow command.
    async fn park_instance_for_ownership(
        &self,
        command: &crate::ownership_parking::OwnershipPark,
    ) -> Result<bool, StorageError> {
        let _ = command;
        Err(StorageError::Unsupported("atomic ownership parking".into()))
    }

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
