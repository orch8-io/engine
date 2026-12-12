//! Limited full-service backend deliberately has no optional domain impls.
#![allow(clippy::wildcard_imports)]
use crate::*;
use async_trait::async_trait;
use std::sync::Arc;
struct Limited {
    inner: Arc<dyn StorageBackend>,
}
impl OptionalCapabilities for Limited {}
#[async_trait]
impl SequenceStore for Limited {
    async fn create_sequence(&self, seq: &SequenceDefinition) -> Result<(), StorageError> {
        SequenceStore::create_sequence(&*self.inner, seq).await
    }
    async fn get_sequence(
        &self,
        id: SequenceId,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        SequenceStore::get_sequence(&*self.inner, id).await
    }
    async fn get_sequences(
        &self,
        ids: &[SequenceId],
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        SequenceStore::get_sequences(&*self.inner, ids).await
    }
    async fn get_sequence_by_name(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
        version: Option<i32>,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        SequenceStore::get_sequence_by_name(&*self.inner, tenant_id, namespace, name, version).await
    }
    async fn list_sequence_versions(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        SequenceStore::list_sequence_versions(&*self.inner, tenant_id, namespace, name).await
    }
    async fn list_sequences(
        &self,
        tenant_id: Option<&TenantId>,
        namespace: Option<&Namespace>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        SequenceStore::list_sequences(&*self.inner, tenant_id, namespace, limit, offset).await
    }
    async fn list_embed_visible_sequences(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        tenant_level: &crate::EmbedTenantLevel,
        limit: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        SequenceStore::list_embed_visible_sequences(
            &*self.inner,
            tenant_id,
            sub_tenant,
            tenant_level,
            limit,
        )
        .await
    }
    async fn count_sub_tenant_sequence_names(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
    ) -> Result<u64, StorageError> {
        SequenceStore::count_sub_tenant_sequence_names(&*self.inner, tenant_id, sub_tenant).await
    }
    async fn deprecate_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        SequenceStore::deprecate_sequence(&*self.inner, id).await
    }
    async fn update_sequence_status(
        &self,
        id: SequenceId,
        status: &str,
    ) -> Result<(), StorageError> {
        SequenceStore::update_sequence_status(&*self.inner, id, status).await
    }
    async fn delete_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        SequenceStore::delete_sequence(&*self.inner, id).await
    }
    async fn replace_sequence(
        &self,
        old_id: SequenceId,
        new: &SequenceDefinition,
    ) -> Result<(), StorageError> {
        SequenceStore::replace_sequence(&*self.inner, old_id, new).await
    }
    async fn create_release(
        &self,
        release: &orch8_types::release::WorkflowRelease,
    ) -> Result<(), StorageError> {
        SequenceStore::create_release(&*self.inner, release).await
    }
    async fn get_release(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError> {
        SequenceStore::get_release(&*self.inner, id).await
    }
    async fn list_releases(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError> {
        SequenceStore::list_releases(&*self.inner, tenant_id, limit).await
    }
    async fn list_release_page(
        &self,
        tenant: &TenantId,
        query: &crate::release_inventory::ReleasePageFilter,
        limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError> {
        SequenceStore::list_release_page(&*self.inner, tenant, query, limit).await
    }
    async fn list_release_terminal_states(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        variant: orch8_types::release::ReleaseVariant,
        limit: u32,
    ) -> Result<Vec<orch8_types::instance::InstanceState>, StorageError> {
        SequenceStore::list_release_terminal_states(&*self.inner, release, variant, limit).await
    }
    async fn list_release_terminal_runs(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        variant: orch8_types::release::ReleaseVariant,
        limit: u32,
    ) -> Result<Option<Vec<(Uuid, orch8_types::instance::InstanceState)>>, StorageError> {
        SequenceStore::list_release_terminal_runs(&*self.inner, release, variant, limit).await
    }
    async fn cas_release_state(
        &self,
        id: Uuid,
        expected: orch8_types::release::ReleaseState,
        next: orch8_types::release::ReleaseState,
        canary_percent: Option<u8>,
        canary_started_at: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<bool, StorageError> {
        SequenceStore::cas_release_state(
            &*self.inner,
            id,
            expected,
            next,
            canary_percent,
            canary_started_at,
        )
        .await
    }
    async fn cas_release_state_with_executors(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        next: orch8_types::release::ReleaseState,
        canary_percent: Option<u8>,
        executors: &[Uuid],
    ) -> Result<bool, StorageError> {
        SequenceStore::cas_release_state_with_executors(
            &*self.inner,
            release,
            next,
            canary_percent,
            executors,
        )
        .await
    }
    async fn cas_release_target(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        target: Option<&orch8_types::release::ReleaseTarget>,
    ) -> Result<bool, StorageError> {
        SequenceStore::cas_release_target(&*self.inner, release, target).await
    }
    async fn set_release_validation_summary(
        &self,
        id: Uuid,
        summary: &serde_json::Value,
    ) -> Result<(), StorageError> {
        SequenceStore::set_release_validation_summary(&*self.inner, id, summary).await
    }
    async fn record_release_decision(
        &self,
        decision: &orch8_types::release::ReleaseDecision,
    ) -> Result<(), StorageError> {
        SequenceStore::record_release_decision(&*self.inner, decision).await
    }
    async fn list_release_decisions(
        &self,
        release_id: Uuid,
    ) -> Result<Vec<orch8_types::release::ReleaseDecision>, StorageError> {
        SequenceStore::list_release_decisions(&*self.inner, release_id).await
    }
    async fn find_routing_release_for_sequence(
        &self,
        baseline_sequence_id: SequenceId,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError> {
        SequenceStore::find_routing_release_for_sequence(&*self.inner, baseline_sequence_id).await
    }
    async fn acquire_manifest_lock(
        &self,
        tenant_id: &str,
    ) -> Result<ManifestLockGuard, StorageError> {
        SequenceStore::acquire_manifest_lock(&*self.inner, tenant_id).await
    }
}
#[async_trait]
impl InstanceStore for Limited {
    async fn next_scheduler_deadline(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        InstanceStore::next_scheduler_deadline(&*self.inner, now).await
    }
    async fn require_release_activation(&self) -> Result<(), StorageError> {
        InstanceStore::require_release_activation(&*self.inner).await
    }
    async fn activate_release(&self) -> Result<(), StorageError> {
        InstanceStore::activate_release(&*self.inner).await
    }
    async fn get_current_await(
        &self,
        tenant: &TenantId,
        instance: InstanceId,
        block: &BlockId,
    ) -> Result<Option<orch8_types::await_record::AwaitRecord>, StorageError> {
        InstanceStore::get_current_await(&*self.inner, tenant, instance, block).await
    }
    async fn apply_instance_tx(
        &self,
        command: &orch8_types::instance_tx::InstanceTx,
    ) -> Result<orch8_types::instance_tx::InstanceTxResult, StorageError> {
        InstanceStore::apply_instance_tx(&*self.inner, command).await
    }
    async fn apply_encoded_instance_tx(
        &self,
        command: &orch8_types::instance_tx::InstanceTx,
        fingerprint: &str,
    ) -> Result<orch8_types::instance_tx::InstanceTxResult, StorageError> {
        InstanceStore::apply_encoded_instance_tx(&*self.inner, command, fingerprint).await
    }
    async fn list_instance_events(
        &self,
        tenant: &TenantId,
        id: InstanceId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<orch8_types::instance_tx::InstanceEvent>, StorageError> {
        InstanceStore::list_instance_events(&*self.inner, tenant, id, after, limit).await
    }
    async fn subscribe_scheduler_wakes(
        &self,
    ) -> Result<Option<Box<dyn crate::scheduler_wake::SchedulerWakeSubscription>>, StorageError>
    {
        InstanceStore::subscribe_scheduler_wakes(&*self.inner).await
    }
    async fn create_instance(&self, instance: &TaskInstance) -> Result<(), StorageError> {
        InstanceStore::create_instance(&*self.inner, instance).await
    }
    async fn adopt_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child_id: InstanceId,
        expected_activation: &str,
        activation: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<crate::ChildAdoption>, StorageError> {
        InstanceStore::adopt_child_instance_claimed(
            &*self.inner,
            parent_id,
            child_id,
            expected_activation,
            activation,
            claim_token,
        )
        .await
    }
    async fn create_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child: &TaskInstance,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        InstanceStore::create_child_instance_claimed(&*self.inner, parent_id, child, claim_token)
            .await
    }
    async fn restore_instance_snapshot(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
    ) -> Result<bool, StorageError> {
        InstanceStore::restore_instance_snapshot(&*self.inner, snapshot).await
    }
    async fn restore_instance_snapshot_with_history(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
        history: &crate::restore::InstanceHistory,
    ) -> Result<bool, StorageError> {
        InstanceStore::restore_instance_snapshot_with_history(&*self.inner, snapshot, history).await
    }
    async fn read_only_history_migration(
        &self,
        instance: InstanceId,
    ) -> Result<Option<Uuid>, StorageError> {
        InstanceStore::read_only_history_migration(&*self.inner, instance).await
    }
    async fn create_instance_admitted(
        &self,
        instance: &TaskInstance,
        max_active_instances: u64,
    ) -> Result<(), StorageError> {
        InstanceStore::create_instance_admitted(&*self.inner, instance, max_active_instances).await
    }
    async fn create_instances_batch(
        &self,
        instances: &[TaskInstance],
    ) -> Result<u64, StorageError> {
        InstanceStore::create_instances_batch(&*self.inner, instances).await
    }
    async fn create_instances_batch_admitted(
        &self,
        instances: &[TaskInstance],
        limits: &std::collections::HashMap<TenantId, u64>,
    ) -> Result<u64, StorageError> {
        InstanceStore::create_instances_batch_admitted(&*self.inner, instances, limits).await
    }
    async fn create_prepared_instances(
        &self,
        instances: &[crate::externalizing::PreparedInstance],
    ) -> Result<u64, StorageError> {
        InstanceStore::create_prepared_instances(&*self.inner, instances).await
    }
    async fn update_prepared_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[crate::externalizing::ExternalizedRef],
    ) -> Result<(), StorageError> {
        InstanceStore::update_prepared_context(&*self.inner, id, context, payloads).await
    }
    async fn update_prepared_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[crate::externalizing::ExternalizedRef],
        expected_updated_at: DateTime<Utc>,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        InstanceStore::update_prepared_context_cas(
            &*self.inner,
            id,
            context,
            payloads,
            expected_updated_at,
            claim_token,
        )
        .await
    }
    async fn get_instance_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        target: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        InstanceStore::get_instance_for_caller(&*self.inner, caller, tenant, target).await
    }
    async fn get_mobile_instance(
        &self,
        access: &MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        InstanceStore::get_mobile_instance(&*self.inner, access, id).await
    }
    async fn cancel_mobile_instance(
        &self,
        access: &MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<InstanceState>, StorageError> {
        InstanceStore::cancel_mobile_instance(&*self.inner, access, id).await
    }
    async fn complete_mobile_step(
        &self,
        access: &MobileInstanceAccess,
        expected_updated_at: DateTime<Utc>,
        context: &orch8_types::context::ExecutionContext,
        signal: &orch8_types::signal::Signal,
    ) -> Result<bool, StorageError> {
        InstanceStore::complete_mobile_step(
            &*self.inner,
            access,
            expected_updated_at,
            context,
            signal,
        )
        .await
    }
    async fn get_instance(&self, id: InstanceId) -> Result<Option<TaskInstance>, StorageError> {
        InstanceStore::get_instance(&*self.inner, id).await
    }
    async fn claim_due_instances(
        &self,
        now: DateTime<Utc>,
        limit: u32,
        max_per_tenant: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        InstanceStore::claim_due_instances(&*self.inner, now, limit, max_per_tenant).await
    }
    async fn has_due_higher_priority(
        &self,
        now: DateTime<Utc>,
        priority: orch8_types::instance::Priority,
    ) -> Result<bool, StorageError> {
        InstanceStore::has_due_higher_priority(&*self.inner, now, priority).await
    }
    async fn update_instance_state(
        &self,
        id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        InstanceStore::update_instance_state(&*self.inner, id, new_state, next_fire_at).await
    }
    async fn batch_reschedule_instances(
        &self,
        ids: &[InstanceId],
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        InstanceStore::batch_reschedule_instances(&*self.inner, ids, fire_at).await
    }
    async fn conditional_update_instance_state(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        InstanceStore::conditional_update_instance_state(
            &*self.inner,
            id,
            expected_state,
            new_state,
            next_fire_at,
        )
        .await
    }
    async fn conditional_update_claimed_instance_state(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        InstanceStore::conditional_update_claimed_instance_state(
            &*self.inner,
            id,
            claimed_at,
            expected_state,
            new_state,
            next_fire_at,
        )
        .await
    }
    async fn commit_lifecycle_transition(
        &self,
        transition: crate::LifecycleTransition<'_>,
    ) -> Result<bool, StorageError> {
        InstanceStore::commit_lifecycle_transition(&*self.inner, transition).await
    }
    async fn conditional_update_instance_state_with_outbox(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        InstanceStore::conditional_update_instance_state_with_outbox(
            &*self.inner,
            id,
            expected_state,
            new_state,
            next_fire_at,
            entries,
        )
        .await
    }
    async fn conditional_update_claimed_instance_state_with_outbox(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        InstanceStore::conditional_update_claimed_instance_state_with_outbox(
            &*self.inner,
            id,
            claimed_at,
            expected_state,
            new_state,
            next_fire_at,
            entries,
        )
        .await
    }
    async fn reset_instance_run(&self, id: InstanceId, run_id: &str) -> Result<(), StorageError> {
        InstanceStore::reset_instance_run(&*self.inner, id, run_id).await
    }
    async fn update_instance_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
    ) -> Result<(), StorageError> {
        InstanceStore::update_instance_context(&*self.inner, id, context).await
    }
    async fn update_instance_context_cas_claimed(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<bool>, StorageError> {
        InstanceStore::update_instance_context_cas_claimed(
            &*self.inner,
            id,
            context,
            expected_updated_at,
            claim_token,
        )
        .await
    }
    async fn merge_context_data_claimed(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        InstanceStore::merge_context_data_claimed(&*self.inner, id, key, value, claim_token).await
    }
    async fn update_instance_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        InstanceStore::update_instance_context_cas(&*self.inner, id, context, expected_updated_at)
            .await
    }
    async fn ensure_instance_run_started(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        InstanceStore::ensure_instance_run_started(&*self.inner, id, run_id, started_at).await
    }
    async fn ensure_instance_run_started_claimed(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        InstanceStore::ensure_instance_run_started_claimed(
            &*self.inner,
            id,
            run_id,
            started_at,
            claim_token,
        )
        .await
    }
    async fn update_instance_current_step_started_at(
        &self,
        id: InstanceId,
        ts: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        InstanceStore::update_instance_current_step_started_at(&*self.inner, id, ts).await
    }
    async fn update_instance_sequence(
        &self,
        id: InstanceId,
        new_sequence_id: SequenceId,
    ) -> Result<(), StorageError> {
        InstanceStore::update_instance_sequence(&*self.inner, id, new_sequence_id).await
    }
    async fn merge_context_data(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        InstanceStore::merge_context_data(&*self.inner, id, key, value).await
    }
    async fn merge_instance_metadata_claimed(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        InstanceStore::merge_instance_metadata_claimed(&*self.inner, id, patch, claim_token).await
    }
    async fn merge_instance_metadata(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
    ) -> Result<(), StorageError> {
        InstanceStore::merge_instance_metadata(&*self.inner, id, patch).await
    }
    async fn list_instances(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        InstanceStore::list_instances(&*self.inner, filter, pagination).await
    }
    async fn next_recoverable_work_at(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        InstanceStore::next_recoverable_work_at(&*self.inner, now).await
    }
    async fn claim_terminal_intents(
        &self,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::terminal::TerminalClaim>, StorageError> {
        InstanceStore::claim_terminal_intents(&*self.inner, now, lease_until, limit).await
    }
    async fn load_encoded_terminal_payloads(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        ref_keys: &[String],
    ) -> Result<Vec<orch8_types::terminal::TerminalExternalizedPayload>, StorageError> {
        InstanceStore::load_encoded_terminal_payloads(&*self.inner, claim, ref_keys).await
    }
    async fn reconcile_terminal_claim(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        retry_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        InstanceStore::reconcile_terminal_claim(&*self.inner, claim, retry_at).await
    }
    async fn terminal_claim_is_current(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
    ) -> Result<bool, StorageError> {
        InstanceStore::terminal_claim_is_current(&*self.inner, claim).await
    }
    async fn begin_terminal_dispatch(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        step: &str,
    ) -> Result<orch8_types::terminal::TerminalDispatch, StorageError> {
        InstanceStore::begin_terminal_dispatch(&*self.inner, claim, step).await
    }
    async fn complete_terminal_dispatch(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        step: &str,
        output: Option<&orch8_types::output::BlockOutput>,
    ) -> Result<bool, StorageError> {
        InstanceStore::complete_terminal_dispatch(&*self.inner, claim, step, output).await
    }
    async fn enqueue_terminal_webhooks(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        InstanceStore::enqueue_terminal_webhooks(&*self.inner, claim, entries).await
    }
    async fn settle_terminal_intent(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        ambiguous: bool,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        InstanceStore::settle_terminal_intent(&*self.inner, claim, ambiguous, retry_at).await
    }
    async fn list_due_waiting_deadlines(
        &self,
        now: DateTime<Utc>,
        after: Option<&orch8_types::deadline::DeadlineCursor>,
        limit: u32,
    ) -> Result<Vec<orch8_types::deadline::DueDeadline>, StorageError> {
        InstanceStore::list_due_waiting_deadlines(&*self.inner, now, after, limit).await
    }
    async fn replace_waiting_deadlines(
        &self,
        id: InstanceId,
        tenant: &TenantId,
        expected_updated_at: DateTime<Utc>,
        registrations: &[orch8_types::deadline::DeadlineRegistration],
    ) -> Result<bool, StorageError> {
        InstanceStore::replace_waiting_deadlines(
            &*self.inner,
            id,
            tenant,
            expected_updated_at,
            registrations,
        )
        .await
    }
    async fn list_instances_keyset(
        &self,
        filter: &InstanceFilter,
        before: Option<InstanceId>,
        limit: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        InstanceStore::list_instances_keyset(&*self.inner, filter, before, limit).await
    }
    async fn list_waiting_with_trees(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<(TaskInstance, Vec<ExecutionNode>)>, StorageError> {
        InstanceStore::list_waiting_with_trees(&*self.inner, filter, pagination).await
    }
    async fn count_instances(&self, filter: &InstanceFilter) -> Result<u64, StorageError> {
        InstanceStore::count_instances(&*self.inner, filter).await
    }
    async fn any_instance_in_state(&self, state: InstanceState) -> Result<bool, StorageError> {
        InstanceStore::any_instance_in_state(&*self.inner, state).await
    }
    async fn bulk_update_state(
        &self,
        filter: &InstanceFilter,
        new_state: InstanceState,
    ) -> Result<u64, StorageError> {
        InstanceStore::bulk_update_state(&*self.inner, filter, new_state).await
    }
    async fn bulk_reschedule(
        &self,
        filter: &InstanceFilter,
        offset_secs: i64,
    ) -> Result<u64, StorageError> {
        InstanceStore::bulk_reschedule(&*self.inner, filter, offset_secs).await
    }
    async fn find_by_idempotency_key(
        &self,
        tenant_id: &TenantId,
        idempotency_key: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        InstanceStore::find_by_idempotency_key(&*self.inner, tenant_id, idempotency_key).await
    }
    async fn count_running_by_concurrency_key(
        &self,
        tenant_id: &str,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        InstanceStore::count_running_by_concurrency_key(&*self.inner, tenant_id, concurrency_key)
            .await
    }
    async fn count_running_by_concurrency_keys(
        &self,
        keys: &[(&str, &str)],
    ) -> Result<HashMap<(String, String), i64>, StorageError> {
        InstanceStore::count_running_by_concurrency_keys(&*self.inner, keys).await
    }
    async fn concurrency_position(
        &self,
        instance_id: InstanceId,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        InstanceStore::concurrency_position(&*self.inner, instance_id, concurrency_key).await
    }
    async fn recover_stale_instances(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        InstanceStore::recover_stale_instances(&*self.inner, stale_threshold).await
    }
    async fn verify_instance_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        InstanceStore::verify_instance_claim(&*self.inner, instance_id, tenant_id, claimed_at).await
    }
    async fn heartbeat_instance(
        &self,
        instance_id: InstanceId,
        claimed_at: DateTime<Utc>,
    ) -> Result<InstanceLease, StorageError> {
        InstanceStore::heartbeat_instance(&*self.inner, instance_id, claimed_at).await
    }
    async fn get_child_instances(
        &self,
        parent_instance_id: InstanceId,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        InstanceStore::get_child_instances(&*self.inner, parent_instance_id).await
    }
    async fn get_child_for_activation(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        InstanceStore::get_child_for_activation(
            &*self.inner,
            parent_instance_id,
            block_id,
            activation,
        )
        .await
    }
    async fn get_child_for_adoption(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation_suffix: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        InstanceStore::get_child_for_adoption(
            &*self.inner,
            parent_instance_id,
            block_id,
            activation_suffix,
        )
        .await
    }
    async fn list_orphaned_children(&self, limit: u32) -> Result<Vec<InstanceId>, StorageError> {
        InstanceStore::list_orphaned_children(&*self.inner, limit).await
    }
    async fn inject_blocks(
        &self,
        instance_id: InstanceId,
        blocks_json: &serde_json::Value,
    ) -> Result<(), StorageError> {
        InstanceStore::inject_blocks(&*self.inner, instance_id, blocks_json).await
    }
    async fn inject_blocks_at_position(
        &self,
        instance_id: InstanceId,
        new_blocks_json: &serde_json::Value,
        position: Option<usize>,
    ) -> Result<serde_json::Value, StorageError> {
        InstanceStore::inject_blocks_at_position(
            &*self.inner,
            instance_id,
            new_blocks_json,
            position,
        )
        .await
    }
    async fn get_injected_blocks(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        InstanceStore::get_injected_blocks(&*self.inner, instance_id).await
    }
    async fn record_or_get_emit_dedupe(
        &self,
        scope: &DedupeScope,
        key: &str,
        candidate_child: orch8_types::ids::InstanceId,
    ) -> Result<EmitDedupeOutcome, StorageError> {
        InstanceStore::record_or_get_emit_dedupe(&*self.inner, scope, key, candidate_child).await
    }
    async fn create_instance_with_dedupe(
        &self,
        scope: &DedupeScope,
        key: &str,
        instance: &TaskInstance,
    ) -> Result<EmitDedupeOutcome, StorageError> {
        InstanceStore::create_instance_with_dedupe(&*self.inner, scope, key, instance).await
    }
    async fn delete_expired_emit_event_dedupe(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        InstanceStore::delete_expired_emit_event_dedupe(&*self.inner, older_than, limit).await
    }
    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        InstanceStore::batch_save_externalized_state(&*self.inner, instance_id, entries).await
    }
}
#[async_trait]
impl ExecutionTreeStore for Limited {
    async fn create_execution_node(&self, node: &ExecutionNode) -> Result<(), StorageError> {
        ExecutionTreeStore::create_execution_node(&*self.inner, node).await
    }
    async fn create_execution_nodes_batch(
        &self,
        nodes: &[ExecutionNode],
    ) -> Result<(), StorageError> {
        ExecutionTreeStore::create_execution_nodes_batch(&*self.inner, nodes).await
    }
    async fn create_execution_nodes_batch_claimed(
        &self,
        instance_id: InstanceId,
        nodes: &[orch8_types::execution::ExecutionNode],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        ExecutionTreeStore::create_execution_nodes_batch_claimed(
            &*self.inner,
            instance_id,
            nodes,
            claim_token,
        )
        .await
    }
    async fn update_nodes_state_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[orch8_types::ids::ExecutionNodeId],
        state: orch8_types::execution::NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        ExecutionTreeStore::update_nodes_state_claimed(
            &*self.inner,
            instance_id,
            node_ids,
            state,
            claim_token,
        )
        .await
    }
    async fn batch_activate_nodes_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[orch8_types::ids::ExecutionNodeId],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        ExecutionTreeStore::batch_activate_nodes_claimed(
            &*self.inner,
            instance_id,
            node_ids,
            claim_token,
        )
        .await
    }
    async fn get_execution_tree(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        ExecutionTreeStore::get_execution_tree(&*self.inner, instance_id).await
    }
    async fn get_execution_tree_page(
        &self,
        instance_id: InstanceId,
        after: Option<ExecutionNodeId>,
        limit: u32,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        ExecutionTreeStore::get_execution_tree_page(&*self.inner, instance_id, after, limit).await
    }
    async fn update_node_state(
        &self,
        node_id: ExecutionNodeId,
        state: NodeState,
    ) -> Result<(), StorageError> {
        ExecutionTreeStore::update_node_state(&*self.inner, node_id, state).await
    }
    async fn update_node_state_claimed(
        &self,
        instance_id: InstanceId,
        node_id: orch8_types::ids::ExecutionNodeId,
        state: orch8_types::execution::NodeState,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        ExecutionTreeStore::update_node_state_claimed(
            &*self.inner,
            instance_id,
            node_id,
            state,
            claim_token,
        )
        .await
    }
    async fn batch_activate_nodes(&self, node_ids: &[ExecutionNodeId]) -> Result<(), StorageError> {
        ExecutionTreeStore::batch_activate_nodes(&*self.inner, node_ids).await
    }
    async fn update_nodes_state(
        &self,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
    ) -> Result<(), StorageError> {
        ExecutionTreeStore::update_nodes_state(&*self.inner, node_ids, state).await
    }
    async fn get_children(
        &self,
        parent_id: ExecutionNodeId,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        ExecutionTreeStore::get_children(&*self.inner, parent_id).await
    }
    async fn delete_execution_tree(&self, instance_id: InstanceId) -> Result<(), StorageError> {
        ExecutionTreeStore::delete_execution_tree(&*self.inner, instance_id).await
    }
}
#[async_trait]
impl OutputStore for Limited {
    async fn save_block_output(&self, output: &BlockOutput) -> Result<(), StorageError> {
        OutputStore::save_block_output(&*self.inner, output).await
    }
    async fn save_block_output_claimed(
        &self,
        output: &BlockOutput,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        OutputStore::save_block_output_claimed(&*self.inner, output, claim_token).await
    }
    async fn get_block_output_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        block_id: &BlockId,
        claim_token: DateTime<Utc>,
    ) -> Result<crate::ClaimedRead<Option<BlockOutput>>, StorageError> {
        OutputStore::get_block_output_claimed(
            &*self.inner,
            instance_id,
            tenant,
            block_id,
            claim_token,
        )
        .await
    }
    async fn get_block_output(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<Option<BlockOutput>, StorageError> {
        OutputStore::get_block_output(&*self.inner, instance_id, block_id).await
    }
    async fn get_scoped_block_output_attempt(
        &self,
        tenant: &TenantId,
        instance_id: InstanceId,
        block_id: &BlockId,
        attempt: u16,
    ) -> Result<Option<BlockOutput>, StorageError> {
        OutputStore::get_scoped_block_output_attempt(
            &*self.inner,
            tenant,
            instance_id,
            block_id,
            attempt,
        )
        .await
    }
    async fn get_block_outputs_batch(
        &self,
        keys: &[(InstanceId, &BlockId)],
    ) -> Result<HashMap<(InstanceId, BlockId), BlockOutput>, StorageError> {
        OutputStore::get_block_outputs_batch(&*self.inner, keys).await
    }
    async fn get_latest_completed_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        OutputStore::get_latest_completed_outputs(&*self.inner, instance_id).await
    }
    async fn get_comparison_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        OutputStore::get_comparison_outputs(&*self.inner, instance_id).await
    }
    async fn get_latest_diagnostic_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        OutputStore::get_latest_diagnostic_outputs(&*self.inner, instance_id).await
    }
    async fn get_all_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        OutputStore::get_all_outputs(&*self.inner, instance_id).await
    }
    async fn get_outputs_after_created_at(
        &self,
        instance_id: InstanceId,
        after: Option<DateTime<Utc>>,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        OutputStore::get_outputs_after_created_at(&*self.inner, instance_id, after).await
    }
    async fn get_completed_block_ids(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockId>, StorageError> {
        OutputStore::get_completed_block_ids(&*self.inner, instance_id).await
    }
    async fn get_completed_block_ids_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<BlockId>>, StorageError> {
        OutputStore::get_completed_block_ids_batch(&*self.inner, instance_ids).await
    }
    async fn save_output_and_claimed_transition(
        &self,
        output: &BlockOutput,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        OutputStore::save_output_and_claimed_transition(
            &*self.inner,
            output,
            new_state,
            next_fire_at,
            claim_token,
        )
        .await
    }
    async fn save_output_and_conditional_transition(
        &self,
        output: &BlockOutput,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        OutputStore::save_output_and_conditional_transition(
            &*self.inner,
            output,
            expected_state,
            new_state,
            next_fire_at,
        )
        .await
    }
    async fn save_output_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        OutputStore::save_output_and_transition(
            &*self.inner,
            output,
            instance_id,
            new_state,
            next_fire_at,
        )
        .await
    }
    async fn save_output_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        OutputStore::save_output_merge_context_and_transition(
            &*self.inner,
            output,
            instance_id,
            context,
            new_state,
            next_fire_at,
        )
        .await
    }
    async fn save_output_complete_node_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        OutputStore::save_output_complete_node_and_transition(
            &*self.inner,
            output,
            node_id,
            instance_id,
            new_state,
            next_fire_at,
        )
        .await
    }
    async fn save_output_complete_node_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        OutputStore::save_output_complete_node_merge_context_and_transition(
            &*self.inner,
            output,
            node_id,
            instance_id,
            context,
            new_state,
            next_fire_at,
        )
        .await
    }
    async fn delete_block_outputs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<u64, StorageError> {
        OutputStore::delete_block_outputs(&*self.inner, instance_id, block_id).await
    }
    async fn delete_block_outputs_batch_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[orch8_types::ids::BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        OutputStore::delete_block_outputs_batch_claimed(
            &*self.inner,
            instance_id,
            block_ids,
            claim_token,
        )
        .await
    }
    async fn delete_block_output_by_id_claimed(
        &self,
        instance_id: InstanceId,
        id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        OutputStore::delete_block_output_by_id_claimed(&*self.inner, instance_id, id, claim_token)
            .await
    }
    async fn compact_block_outputs(
        &self,
        instance_id: InstanceId,
        block_ids: &[&BlockId],
        retain: u32,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<Option<u64>, StorageError> {
        OutputStore::compact_block_outputs(
            &*self.inner,
            instance_id,
            block_ids,
            retain,
            claim_token,
        )
        .await
    }
    async fn delete_block_outputs_batch(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        OutputStore::delete_block_outputs_batch(&*self.inner, instance_id, block_ids).await
    }
    async fn delete_all_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError> {
        OutputStore::delete_all_block_outputs(&*self.inner, instance_id).await
    }
    async fn delete_sentinel_block_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        OutputStore::delete_sentinel_block_outputs(&*self.inner, instance_id).await
    }
    async fn delete_block_output_by_id(&self, id: Uuid) -> Result<(), StorageError> {
        OutputStore::delete_block_output_by_id(&*self.inner, id).await
    }
    async fn get_replay_output_keys(
        &self,
        instance_id: InstanceId,
        max_history_rows: u32,
    ) -> Result<Option<Vec<crate::ReplayOutputKey>>, StorageError> {
        OutputStore::get_replay_output_keys(&*self.inner, instance_id, max_history_rows).await
    }
    async fn get_inline_output_by_id(
        &self,
        instance_id: InstanceId,
        id: Uuid,
    ) -> Result<Option<BlockOutput>, StorageError> {
        OutputStore::get_inline_output_by_id(&*self.inner, instance_id, id).await
    }
    async fn get_outputs_page(
        &self,
        instance_id: InstanceId,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        OutputStore::get_outputs_page(&*self.inner, instance_id, limit, offset).await
    }
    async fn copy_block_outputs(
        &self,
        src: InstanceId,
        dst: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        OutputStore::copy_block_outputs(&*self.inner, src, dst, block_ids).await
    }
}
#[async_trait]
impl SignalStore for Limited {
    async fn list_signal_history_page(
        &self,
        instance: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Signal>, StorageError> {
        SignalStore::list_signal_history_page(&*self.inner, instance, after, limit).await
    }
    async fn enqueue_signal(&self, signal: &Signal) -> Result<(), StorageError> {
        SignalStore::enqueue_signal(&*self.inner, signal).await
    }
    async fn enqueue_signal_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        signal: &Signal,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        SignalStore::enqueue_signal_for_caller(&*self.inner, caller, tenant, signal, claim_token)
            .await
    }
    async fn enqueue_signal_if_active(&self, signal: &Signal) -> Result<(), StorageError> {
        SignalStore::enqueue_signal_if_active(&*self.inner, signal).await
    }
    async fn get_pending_signals(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<Signal>, StorageError> {
        SignalStore::get_pending_signals(&*self.inner, instance_id).await
    }
    async fn ingest_event(
        &self,
        envelope: &orch8_types::event_correlation::EventEnvelope,
    ) -> Result<bool, StorageError> {
        SignalStore::ingest_event(&*self.inner, envelope).await
    }
    async fn get_event(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        SignalStore::get_event(&*self.inner, id).await
    }
    async fn get_event_by_identity(
        &self,
        tenant_id: &str,
        event_name: &str,
        producer_event_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        SignalStore::get_event_by_identity(&*self.inner, tenant_id, event_name, producer_event_id)
            .await
    }
    async fn list_events(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        SignalStore::list_events(&*self.inner, tenant_id, status, limit).await
    }
    async fn list_events_page(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        SignalStore::list_events_page(&*self.inner, tenant_id, status, limit, offset).await
    }
    async fn find_pending_events(
        &self,
        tenant_id: &str,
        event_names: &[String],
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        SignalStore::find_pending_events(&*self.inner, tenant_id, event_names, correlation_key)
            .await
    }
    async fn consume_events(
        &self,
        event_ids: &[Uuid],
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        SignalStore::consume_events(&*self.inner, event_ids, instance_id).await
    }
    async fn upsert_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<(), StorageError> {
        SignalStore::upsert_event_wait(&*self.inner, wait).await
    }
    async fn register_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<orch8_types::event_correlation::EventWait, StorageError> {
        SignalStore::register_event_wait(&*self.inner, wait).await
    }
    async fn match_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        event_id: Option<Uuid>,
        notification: &orch8_types::signal::Signal,
    ) -> Result<Option<crate::EventMatch>, StorageError> {
        SignalStore::match_event_wait(&*self.inner, wait, event_id, notification).await
    }
    async fn upsert_event_wait_claimed(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError> {
        SignalStore::upsert_event_wait_claimed(&*self.inner, wait, claim_token).await
    }
    async fn delete_event_waits_for_blocks(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
    ) -> Result<u64, StorageError> {
        SignalStore::delete_event_waits_for_blocks(&*self.inner, instance_id, blocks).await
    }
    async fn delete_event_waits_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        SignalStore::delete_event_waits_for_blocks_claimed(
            &*self.inner,
            instance_id,
            blocks,
            claim_token,
        )
        .await
    }
    async fn get_event_wait(
        &self,
        instance_id: InstanceId,
        block_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError> {
        SignalStore::get_event_wait(&*self.inner, instance_id, block_id).await
    }
    async fn find_waiting_event_waits(
        &self,
        tenant_id: &str,
        event_name: &str,
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventWait>, StorageError> {
        SignalStore::find_waiting_event_waits(&*self.inner, tenant_id, event_name, correlation_key)
            .await
    }
    async fn update_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        expected_status: orch8_types::event_correlation::WaitStatus,
        expected_matched_event_ids: &[Uuid],
    ) -> Result<bool, StorageError> {
        SignalStore::update_event_wait(
            &*self.inner,
            wait,
            expected_status,
            expected_matched_event_ids,
        )
        .await
    }
    async fn expire_events_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        SignalStore::expire_events_before(&*self.inner, cutoff).await
    }
    async fn get_pending_signals_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<Signal>>, StorageError> {
        SignalStore::get_pending_signals_batch(&*self.inner, instance_ids).await
    }
    async fn defer_cancel_signal(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
    ) -> Result<(), StorageError> {
        SignalStore::defer_cancel_signal(&*self.inner, instance_id, signal_id).await
    }
    async fn has_deferred_cancel(&self, instance_id: InstanceId) -> Result<bool, StorageError> {
        SignalStore::has_deferred_cancel(&*self.inner, instance_id).await
    }
    async fn mark_signal_delivered(&self, signal_id: Uuid) -> Result<(), StorageError> {
        SignalStore::mark_signal_delivered(&*self.inner, signal_id).await
    }
    async fn mark_signal_delivered_claimed(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        SignalStore::mark_signal_delivered_claimed(
            &*self.inner,
            instance_id,
            signal_id,
            claim_token,
        )
        .await
    }
    async fn mark_signals_delivered(&self, signal_ids: &[Uuid]) -> Result<(), StorageError> {
        SignalStore::mark_signals_delivered(&*self.inner, signal_ids).await
    }
    async fn get_signalled_instance_ids(
        &self,
        limit: u32,
    ) -> Result<Vec<(InstanceId, InstanceState)>, StorageError> {
        SignalStore::get_signalled_instance_ids(&*self.inner, limit).await
    }
}
#[async_trait]
impl WorkerStore for Limited {
    async fn accept_reported_worker_completion(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError> {
        WorkerStore::accept_reported_worker_completion(&*self.inner, task_id, claim, completion)
            .await
    }
    async fn resolve_reported_worker_task(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
        evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError> {
        WorkerStore::resolve_reported_worker_task(&*self.inner, resolution, evidence).await
    }
    async fn claim_worker_reports(
        &self,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
        task: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<crate::worker_report::WorkerReportClaim>, StorageError> {
        WorkerStore::claim_worker_reports(&*self.inner, now, lease_until, task, limit).await
    }
    async fn apply_worker_report(
        &self,
        application: &crate::worker_report::WorkerReportApplication,
    ) -> Result<bool, StorageError> {
        WorkerStore::apply_worker_report(&*self.inner, application).await
    }
    async fn worker_report_current(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        WorkerStore::worker_report_current(&*self.inner, claim).await
    }
    async fn worker_report_accounted(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        WorkerStore::worker_report_accounted(&*self.inner, claim).await
    }
    async fn commit_worker_report_accounting(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
        change: Option<&crate::worker_report::WorkerBreakerChange>,
    ) -> Result<bool, StorageError> {
        WorkerStore::commit_worker_report_accounting(&*self.inner, claim, change).await
    }
    async fn ack_worker_report(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        WorkerStore::ack_worker_report(&*self.inner, claim).await
    }
    async fn claim_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerClaimRequest,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
        WorkerStore::claim_worker_tasks_with_transport(&*self.inner, request).await
    }
    async fn claim_worker_tasks_with_authority(
        &self,
        request: &crate::worker_claim::WorkerClaimRequest,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::claim_worker_tasks_with_authority(&*self.inner, request).await
    }
    async fn get_worker_delegation_context(
        &self,
        tenant: &TenantId,
        task_id: Uuid,
        claim: &orch8_types::worker::WorkerClaim,
    ) -> Result<
        Option<orch8_types::delegation_definition::claim::DelegationClaimContext>,
        StorageError,
    > {
        WorkerStore::get_worker_delegation_context(&*self.inner, tenant, task_id, claim).await
    }
    async fn get_worker_callback(
        &self,
        tenant: Option<&TenantId>,
        token: &str,
    ) -> Result<Option<crate::worker_callback::WorkerCallbackBinding>, StorageError> {
        WorkerStore::get_worker_callback(&*self.inner, tenant, token).await
    }
    async fn get_worker_issued_claim(
        &self,
        tenant: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<crate::worker_claim::WorkerIssuedClaim>, StorageError> {
        WorkerStore::get_worker_issued_claim(&*self.inner, tenant, task_id, claim).await
    }
    async fn create_worker_task(&self, task: &WorkerTask) -> Result<(), StorageError> {
        WorkerStore::create_worker_task(&*self.inner, task).await
    }
    async fn verify_worker_admission(&self) -> Result<(), StorageError> {
        WorkerStore::verify_worker_admission(&*self.inner).await
    }
    async fn prepare_worker_dispatch(
        &self,
        instance: &orch8_types::instance::TaskInstance,
        block_id: &orch8_types::ids::BlockId,
        selection: &crate::worker_invocation::WorkerDispatchSelection,
    ) -> Result<Option<crate::worker_invocation::WorkerDispatchFence>, StorageError> {
        WorkerStore::prepare_worker_dispatch(&*self.inner, instance, block_id, selection).await
    }
    async fn admit_worker_dispatch(
        &self,
        intent: &crate::worker_admission::WorkerDispatchIntent,
    ) -> Result<crate::worker_admission::WorkerDispatchPublication, StorageError> {
        WorkerStore::admit_worker_dispatch(&*self.inner, intent).await
    }
    async fn list_worker_task_archive_page(
        &self,
        instance: &TaskInstance,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<crate::restore::WorkerTaskArchive>, StorageError> {
        WorkerStore::list_worker_task_archive_page(&*self.inner, instance, after, limit).await
    }
    async fn get_worker_dispatch_admission(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<crate::worker_admission::WorkerDispatchAdmission>, StorageError> {
        WorkerStore::get_worker_dispatch_admission(&*self.inner, tenant_id, task_id).await
    }
    async fn create_worker_task_bound(
        &self,
        task: &WorkerTask,
        fence: &crate::worker_invocation::WorkerDispatchFence,
    ) -> Result<Option<Uuid>, StorageError> {
        WorkerStore::create_worker_task_bound(&*self.inner, task, fence).await
    }
    async fn get_worker_invocation(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<crate::worker_invocation::WorkerInvocation>, StorageError> {
        WorkerStore::get_worker_invocation(&*self.inner, tenant_id, task_id).await
    }
    async fn get_worker_task(&self, task_id: Uuid) -> Result<Option<WorkerTask>, StorageError> {
        WorkerStore::get_worker_task(&*self.inner, task_id).await
    }
    async fn claim_worker_tasks(
        &self,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::claim_worker_tasks(&*self.inner, handler_name, worker_id, limit).await
    }
    async fn claim_worker_tasks_for_tenant(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::claim_worker_tasks_for_tenant(
            &*self.inner,
            handler_name,
            worker_id,
            tenant_id,
            limit,
        )
        .await
    }
    async fn claim_worker_tasks_matching(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: Option<&TenantId>,
        queue_name: Option<&str>,
        capabilities: &RuntimeCapabilities,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::claim_worker_tasks_matching(
            &*self.inner,
            handler_name,
            worker_id,
            tenant_id,
            queue_name,
            capabilities,
            limit,
        )
        .await
    }
    async fn get_worker_accepted_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<crate::worker_outcome::WorkerAcceptedOutcome>, StorageError> {
        WorkerStore::get_worker_accepted_outcome(&*self.inner, tenant_id, task_id, claim).await
    }
    async fn claim_worker_outcome_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_outcome::WorkerOutcomeRecovery>, StorageError> {
        WorkerStore::claim_worker_outcome_recovery_page(&*self.inner, limit).await
    }
    async fn apply_worker_outcome_integration(
        &self,
        integration: &crate::worker_outcome::WorkerOutcomeIntegration,
    ) -> Result<crate::worker_outcome::WorkerOutcomeApplication, StorageError> {
        WorkerStore::apply_worker_outcome_integration(&*self.inner, integration).await
    }
    async fn accept_worker_completion(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError> {
        WorkerStore::accept_worker_completion(&*self.inner, task_id, claim, completion).await
    }
    async fn complete_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        output: &serde_json::Value,
    ) -> Result<bool, StorageError> {
        WorkerStore::complete_worker_task(&*self.inner, task_id, claim, output).await
    }
    async fn fail_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        message: &str,
        retryable: bool,
    ) -> Result<bool, StorageError> {
        WorkerStore::fail_worker_task(&*self.inner, task_id, claim, message, retryable).await
    }
    async fn heartbeat_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<bool, StorageError> {
        WorkerStore::heartbeat_worker_task(&*self.inner, task_id, claim).await
    }
    async fn checkpoint_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        expected_seq: u64,
        checkpoint: &serde_json::Value,
    ) -> Result<Option<u64>, StorageError> {
        WorkerStore::checkpoint_worker_task(&*self.inner, task_id, claim, expected_seq, checkpoint)
            .await
    }
    async fn record_worker_task_attempt_event(
        &self,
        event: &WorkerTaskAttemptEvent,
    ) -> Result<(), StorageError> {
        WorkerStore::record_worker_task_attempt_event(&*self.inner, event).await
    }
    async fn list_worker_task_attempt_events(
        &self,
        task_id: Uuid,
        limit: u32,
    ) -> Result<Vec<WorkerTaskAttemptEvent>, StorageError> {
        WorkerStore::list_worker_task_attempt_events(&*self.inner, task_id, limit).await
    }
    async fn delete_worker_task(&self, task_id: Uuid) -> Result<(), StorageError> {
        WorkerStore::delete_worker_task(&*self.inner, task_id).await
    }
    async fn retry_worker_task(
        &self,
        old_task_id: Uuid,
        new_task: &WorkerTask,
        node_id: Option<orch8_types::ids::ExecutionNodeId>,
        instance_id: InstanceId,
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        WorkerStore::retry_worker_task(
            &*self.inner,
            old_task_id,
            new_task,
            node_id,
            instance_id,
            fire_at,
        )
        .await
    }
    async fn reap_stale_worker_tasks(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        WorkerStore::reap_stale_worker_tasks(&*self.inner, stale_threshold).await
    }
    async fn expire_timed_out_worker_tasks(&self) -> Result<u64, StorageError> {
        WorkerStore::expire_timed_out_worker_tasks(&*self.inner).await
    }
    async fn list_expired_worker_leases(
        &self,
        default_lease: Duration,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::list_expired_worker_leases(&*self.inner, default_lease, limit).await
    }
    async fn list_timed_out_worker_tasks(
        &self,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::list_timed_out_worker_tasks(&*self.inner, limit).await
    }
    async fn list_stranded_worker_dispatches(
        &self,
        created_before: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::list_stranded_worker_dispatches(&*self.inner, created_before, limit).await
    }
    async fn finalize_stranded_worker_dispatch(
        &self,
        task_id: Uuid,
        attempt: u16,
        effect: Option<&crate::worker_invocation::WorkerDispatchEffect>,
        continuity_epoch: Option<u64>,
    ) -> Result<bool, StorageError> {
        WorkerStore::finalize_stranded_worker_dispatch(
            &*self.inner,
            task_id,
            attempt,
            effect,
            continuity_epoch,
        )
        .await
    }
    async fn resolve_worker_task(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
    ) -> Result<bool, StorageError> {
        WorkerStore::resolve_worker_task(&*self.inner, resolution).await
    }
    async fn resolve_worker_task_with_evidence(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
        evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError> {
        WorkerStore::resolve_worker_task_with_evidence(&*self.inner, resolution, evidence).await
    }
    async fn get_worker_resolution_outcome_by_id(
        &self,
        tenant: &TenantId,
        id: Uuid,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError> {
        WorkerStore::get_worker_resolution_outcome_by_id(&*self.inner, tenant, id).await
    }
    async fn claim_worker_resolution_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_resolution_application::WorkerResolutionRecovery>, StorageError>
    {
        WorkerStore::claim_worker_resolution_recovery_page(&*self.inner, limit).await
    }
    async fn apply_worker_resolution_integration(
        &self,
        plan: &crate::worker_resolution_application::WorkerResolutionIntegration,
    ) -> Result<crate::worker_resolution_application::WorkerResolutionApplication, StorageError>
    {
        WorkerStore::apply_worker_resolution_integration(&*self.inner, plan).await
    }
    async fn get_worker_resolution_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: Option<&WorkerClaim>,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError> {
        WorkerStore::get_worker_resolution_outcome(&*self.inner, tenant_id, task_id, claim).await
    }
    async fn cancel_worker_tasks_for_block(
        &self,
        instance_id: Uuid,
        block_id: &str,
    ) -> Result<u64, StorageError> {
        WorkerStore::cancel_worker_tasks_for_block(&*self.inner, instance_id, block_id).await
    }
    async fn cancel_worker_tasks_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        WorkerStore::cancel_worker_tasks_for_blocks_claimed(
            &*self.inner,
            instance_id,
            block_ids,
            claim_token,
        )
        .await
    }
    async fn cancel_worker_tasks_for_blocks(
        &self,
        instance_id: Uuid,
        block_ids: &[String],
    ) -> Result<u64, StorageError> {
        WorkerStore::cancel_worker_tasks_for_blocks(&*self.inner, instance_id, block_ids).await
    }
    async fn held_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
        protocol: Option<
            &orch8_types::delegation_definition::protocol::DelegationProtocolCapabilities,
        >,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
        WorkerStore::held_worker_tasks_with_transport(&*self.inner, request, protocol).await
    }
    async fn held_worker_tasks_for_reporter(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::held_worker_tasks_for_reporter(&*self.inner, request).await
    }
    async fn list_worker_tasks(
        &self,
        filter: &orch8_types::worker_filter::WorkerTaskFilter,
        pagination: &orch8_types::filter::Pagination,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::list_worker_tasks(&*self.inner, filter, pagination).await
    }
    async fn worker_task_stats(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        window_secs: Option<u32>,
    ) -> Result<orch8_types::worker_filter::WorkerTaskStats, StorageError> {
        WorkerStore::worker_task_stats(&*self.inner, tenant_id, window_secs).await
    }
    async fn pending_worker_task_depth(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::placement::QueueDepthRow>, StorageError> {
        WorkerStore::pending_worker_task_depth(&*self.inner, limit).await
    }
    async fn claim_worker_tasks_from_queue(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::claim_worker_tasks_from_queue(
            &*self.inner,
            queue_name,
            handler_name,
            worker_id,
            limit,
        )
        .await
    }
    async fn claim_worker_tasks_from_queue_for_tenant(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        WorkerStore::claim_worker_tasks_from_queue_for_tenant(
            &*self.inner,
            queue_name,
            handler_name,
            worker_id,
            tenant_id,
            limit,
        )
        .await
    }
    async fn record_worker_observation(
        &self,
        observation: &crate::worker_inventory::WorkerObservation<'_>,
    ) -> Result<(), StorageError> {
        WorkerStore::record_worker_observation(&*self.inner, observation).await
    }
    async fn close_worker_observation(&self, session_id: Uuid) -> Result<(), StorageError> {
        WorkerStore::close_worker_observation(&*self.inner, session_id).await
    }
    async fn worker_route_observations(
        &self,
        route: &crate::worker_inventory::WorkerRoute<'_>,
    ) -> Result<Vec<crate::worker_inventory::RouteObservation>, StorageError> {
        WorkerStore::worker_route_observations(&*self.inner, route).await
    }
    async fn upsert_worker_registration(
        &self,
        registration: &orch8_types::worker::WorkerRegistration,
    ) -> Result<(), StorageError> {
        WorkerStore::upsert_worker_registration(&*self.inner, registration).await
    }
    async fn list_worker_registrations(
        &self,
        seen_within_secs: Option<i64>,
    ) -> Result<Vec<orch8_types::worker::WorkerRegistration>, StorageError> {
        WorkerStore::list_worker_registrations(&*self.inner, seen_within_secs).await
    }
    async fn claimed_task_counts_by_worker(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<(String, i64)>, StorageError> {
        WorkerStore::claimed_task_counts_by_worker(&*self.inner, tenant_id).await
    }
    async fn park_webhook(
        &self,
        entry: &orch8_types::webhook_outbox::WebhookOutboxEntry,
    ) -> Result<(), StorageError> {
        WorkerStore::park_webhook(&*self.inner, entry).await
    }
    async fn list_webhook_outbox(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        WorkerStore::list_webhook_outbox(&*self.inner, limit).await
    }
    async fn get_webhook_outbox(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        WorkerStore::get_webhook_outbox(&*self.inner, id).await
    }
    async fn parked_webhook_inventory_page(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::ParkedWebhookSummary>, StorageError> {
        WorkerStore::parked_webhook_inventory_page(&*self.inner, after, limit).await
    }
    async fn list_parked_webhooks_for_delivery(
        &self,
        delivery_id: Uuid,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        WorkerStore::list_parked_webhooks_for_delivery(&*self.inner, delivery_id, limit).await
    }
    async fn discard_parked_webhook_outbox(&self, id: Uuid) -> Result<bool, StorageError> {
        WorkerStore::discard_parked_webhook_outbox(&*self.inner, id).await
    }
    async fn delete_webhook_outbox(&self, id: Uuid) -> Result<(), StorageError> {
        WorkerStore::delete_webhook_outbox(&*self.inner, id).await
    }
    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        WorkerStore::claim_due_webhook_outbox(&*self.inner, now, limit).await
    }
    async fn claim_webhook_outbox_row(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        WorkerStore::claim_webhook_outbox_row(&*self.inner, id, claimed_at).await
    }
    async fn fail_webhook_outbox_attempt(
        &self,
        id: Uuid,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        WorkerStore::fail_webhook_outbox_attempt(&*self.inner, id, last_error, next_attempt_at)
            .await
    }
    async fn fail_webhook_outbox_attempt_fenced(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        WorkerStore::fail_webhook_outbox_attempt_fenced(
            &*self.inner,
            id,
            claimed_at,
            last_error,
            next_attempt_at,
        )
        .await
    }
    async fn complete_webhook_outbox_claim(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        WorkerStore::complete_webhook_outbox_claim(&*self.inner, id, claimed_at).await
    }
    async fn recover_stale_webhook_claims(
        &self,
        stale_before: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        WorkerStore::recover_stale_webhook_claims(&*self.inner, stale_before).await
    }
    async fn delete_parked_webhook_outbox_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        WorkerStore::delete_parked_webhook_outbox_before(&*self.inner, cutoff).await
    }
    async fn record_webhook_attempt(
        &self,
        attempt: &orch8_types::webhook_delivery::WebhookDeliveryAttempt,
    ) -> Result<(), StorageError> {
        WorkerStore::record_webhook_attempt(&*self.inner, attempt).await
    }
    async fn list_webhook_deliveries(
        &self,
        filter: &orch8_types::webhook_delivery::DeliveryFilter,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliverySummary>, StorageError> {
        WorkerStore::list_webhook_deliveries(&*self.inner, filter, limit).await
    }
    async fn get_webhook_delivery_attempts(
        &self,
        delivery_id: Uuid,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliveryAttempt>, StorageError> {
        WorkerStore::get_webhook_delivery_attempts(&*self.inner, delivery_id).await
    }
    async fn delete_webhook_attempts_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        WorkerStore::delete_webhook_attempts_before(&*self.inner, cutoff).await
    }
    async fn create_queue_routing_rule(
        &self,
        rule: &orch8_types::queue_routing::QueueRoutingRule,
    ) -> Result<(), StorageError> {
        WorkerStore::create_queue_routing_rule(&*self.inner, rule).await
    }
    async fn list_queue_routing_rules(
        &self,
        tenant_id: Option<&TenantId>,
        handler_name: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        WorkerStore::list_queue_routing_rules(&*self.inner, tenant_id, handler_name).await
    }
    async fn get_queue_routing_rule(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        WorkerStore::get_queue_routing_rule(&*self.inner, id).await
    }
    async fn delete_queue_routing_rule(&self, id: Uuid) -> Result<(), StorageError> {
        WorkerStore::delete_queue_routing_rule(&*self.inner, id).await
    }
    async fn enqueue_worker_command(
        &self,
        command: &orch8_types::worker::WorkerCommand,
    ) -> Result<(), StorageError> {
        WorkerStore::enqueue_worker_command(&*self.inner, command).await
    }
    async fn list_worker_commands(
        &self,
        worker_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError> {
        WorkerStore::list_worker_commands(&*self.inner, worker_id).await
    }
    async fn list_scoped_worker_commands(
        &self,
        worker_id: &str,
        tenant_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError> {
        WorkerStore::list_scoped_worker_commands(&*self.inner, worker_id, tenant_id).await
    }
    async fn delete_worker_command(&self, id: Uuid) -> Result<(), StorageError> {
        WorkerStore::delete_worker_command(&*self.inner, id).await
    }
    async fn list_worker_version_rollouts(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionRollout>, StorageError> {
        WorkerStore::list_worker_version_rollouts(&*self.inner, tenant_id).await
    }
    async fn stage_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
        min_version: &str,
    ) -> Result<orch8_types::worker::WorkerVersionRollout, StorageError> {
        WorkerStore::stage_worker_version_pin(&*self.inner, tenant_id, handler_name, min_version)
            .await
    }
    async fn change_worker_version_rollout(
        &self,
        tenant_id: &str,
        handler_name: &str,
        revision: uuid::Uuid,
        action: orch8_types::worker::WorkerVersionRolloutAction,
    ) -> Result<Option<orch8_types::worker::WorkerVersionRollout>, StorageError> {
        WorkerStore::change_worker_version_rollout(
            &*self.inner,
            tenant_id,
            handler_name,
            revision,
            action,
        )
        .await
    }
    async fn placement_queue_evidence(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
    ) -> Result<Vec<orch8_types::placement::PlacementQueueEvidence>, StorageError> {
        WorkerStore::placement_queue_evidence(&*self.inner, tenant_id).await
    }
    async fn upsert_worker_version_pin(
        &self,
        pin: &orch8_types::worker::WorkerVersionPin,
    ) -> Result<(), StorageError> {
        WorkerStore::upsert_worker_version_pin(&*self.inner, pin).await
    }
    async fn get_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<Option<orch8_types::worker::WorkerVersionPin>, StorageError> {
        WorkerStore::get_worker_version_pin(&*self.inner, tenant_id, handler_name).await
    }
    async fn list_worker_version_pins(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionPin>, StorageError> {
        WorkerStore::list_worker_version_pins(&*self.inner, tenant_id).await
    }
    async fn delete_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<(), StorageError> {
        WorkerStore::delete_worker_version_pin(&*self.inner, tenant_id, handler_name).await
    }
    async fn upsert_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
    ) -> Result<(), StorageError> {
        WorkerStore::upsert_queue_dispatch(&*self.inner, config).await
    }
    async fn set_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        preserve_secret: bool,
    ) -> Result<orch8_types::queue_dispatch::QueueDispatchConfig, StorageError> {
        WorkerStore::set_queue_dispatch(&*self.inner, config, preserve_secret).await
    }
    async fn get_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        WorkerStore::get_queue_dispatch(&*self.inner, tenant_id, queue_name).await
    }
    async fn get_queue_dispatch_metadata(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        WorkerStore::get_queue_dispatch_metadata(&*self.inner, tenant_id, queue_name).await
    }
    async fn review_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<(orch8_types::queue_dispatch::QueueDispatchConfig, String)>, StorageError>
    {
        WorkerStore::review_queue_dispatch(&*self.inner, tenant_id, queue_name).await
    }
    async fn delete_reviewed_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
        expected_revision: &str,
    ) -> Result<bool, StorageError> {
        WorkerStore::delete_reviewed_queue_dispatch(
            &*self.inner,
            tenant_id,
            queue_name,
            expected_revision,
        )
        .await
    }
    async fn set_reviewed_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        preserve_secret: bool,
        expected_revision: Option<&str>,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        WorkerStore::set_reviewed_queue_dispatch(
            &*self.inner,
            config,
            preserve_secret,
            expected_revision,
        )
        .await
    }
    async fn list_queue_dispatch(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        WorkerStore::list_queue_dispatch(&*self.inner, tenant_id).await
    }
    async fn delete_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<(), StorageError> {
        WorkerStore::delete_queue_dispatch(&*self.inner, tenant_id, queue_name).await
    }
    async fn append_step_logs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
        entries: &[orch8_types::step_log::StepLogEntry],
    ) -> Result<(), StorageError> {
        WorkerStore::append_step_logs(&*self.inner, instance_id, block_id, entries).await
    }
    async fn list_step_logs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::step_log::StepLog>, StorageError> {
        WorkerStore::list_step_logs(&*self.inner, instance_id).await
    }
}
#[async_trait]
impl SchedulingStore for Limited {
    async fn create_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        SchedulingStore::create_cron_schedule(&*self.inner, schedule).await
    }
    async fn import_cron_migration(
        &self,
        snapshot: &orch8_types::cron::CronMigrationSnapshot,
        schedule: &orch8_types::cron::CronSchedule,
        epoch: i64,
        digest: &str,
    ) -> Result<(), StorageError> {
        SchedulingStore::import_cron_migration(&*self.inner, snapshot, schedule, epoch, digest)
            .await
    }
    async fn get_cron_schedule(&self, id: Uuid) -> Result<Option<CronSchedule>, StorageError> {
        SchedulingStore::get_cron_schedule(&*self.inner, id).await
    }
    async fn list_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        SchedulingStore::list_cron_schedules(&*self.inner, tenant_id, limit).await
    }
    async fn list_cron_schedules_page(
        &self,
        tenant_id: Option<&TenantId>,
        before: Option<Uuid>,
        filter: &orch8_types::cron::CronInventoryFilter,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        SchedulingStore::list_cron_schedules_page(&*self.inner, tenant_id, before, filter, limit)
            .await
    }
    async fn list_all_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        SchedulingStore::list_all_cron_schedules(&*self.inner, tenant_id).await
    }
    async fn update_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        SchedulingStore::update_cron_schedule(&*self.inner, schedule).await
    }
    async fn delete_cron_schedule(&self, id: Uuid) -> Result<(), StorageError> {
        SchedulingStore::delete_cron_schedule(&*self.inner, id).await
    }
    async fn review_cron_schedule(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::cron::CronSchedule>, StorageError> {
        SchedulingStore::review_cron_schedule(&*self.inner, id).await
    }
    async fn update_reviewed_cron_schedule(
        &self,
        schedule: &orch8_types::cron::CronSchedule,
        revision: &str,
    ) -> Result<Option<orch8_types::cron::CronSchedule>, StorageError> {
        SchedulingStore::update_reviewed_cron_schedule(&*self.inner, schedule, revision).await
    }
    async fn delete_reviewed_cron_schedule(
        &self,
        id: Uuid,
        tenant_id: &TenantId,
        revision: &str,
    ) -> Result<bool, StorageError> {
        SchedulingStore::delete_reviewed_cron_schedule(&*self.inner, id, tenant_id, revision).await
    }
    async fn claim_due_cron_schedules(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        SchedulingStore::claim_due_cron_schedules(&*self.inner, now).await
    }
    async fn advance_claimed_cron_schedule(
        &self,
        claimed: &CronSchedule,
        finished_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
        skipped: bool,
    ) -> Result<bool, StorageError> {
        SchedulingStore::advance_claimed_cron_schedule(
            &*self.inner,
            claimed,
            finished_at,
            next_fire_at,
            skipped,
        )
        .await
    }
    async fn update_cron_fire_times(
        &self,
        id: Uuid,
        last_triggered_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        SchedulingStore::update_cron_fire_times(&*self.inner, id, last_triggered_at, next_fire_at)
            .await
    }
    async fn record_cron_skip(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        SchedulingStore::record_cron_skip(&*self.inner, id, now, next_fire_at).await
    }
    async fn active_instance_ids_for_cron(
        &self,
        cron_id: Uuid,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        SchedulingStore::active_instance_ids_for_cron(&*self.inner, cron_id, limit).await
    }
    async fn check_rate_limit(
        &self,
        tenant_id: &TenantId,
        resource_key: &ResourceKey,
        now: DateTime<Utc>,
    ) -> Result<RateLimitCheck, StorageError> {
        SchedulingStore::check_rate_limit(&*self.inner, tenant_id, resource_key, now).await
    }
    async fn upsert_rate_limit(&self, limit: &RateLimit) -> Result<(), StorageError> {
        SchedulingStore::upsert_rate_limit(&*self.inner, limit).await
    }
    async fn get_placement_policies(
        &self,
        tenant_id: &TenantId,
    ) -> Result<orch8_types::placement::PlacementPolicies, StorageError> {
        SchedulingStore::get_placement_policies(&*self.inner, tenant_id).await
    }
    async fn put_placement_policies(
        &self,
        tenant_id: &TenantId,
        policies: &orch8_types::placement::PlacementPolicies,
    ) -> Result<(), StorageError> {
        SchedulingStore::put_placement_policies(&*self.inner, tenant_id, policies).await
    }
    async fn upsert_rate_budget(
        &self,
        budget: &orch8_types::placement::RateBudget,
    ) -> Result<orch8_types::placement::RateBudget, StorageError> {
        SchedulingStore::upsert_rate_budget(&*self.inner, budget).await
    }
    async fn list_rate_budgets(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::placement::RateBudget>, StorageError> {
        SchedulingStore::list_rate_budgets(&*self.inner, tenant_id).await
    }
    async fn get_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        SchedulingStore::get_rate_budget(&*self.inner, tenant_id, key).await
    }
    async fn change_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
        change: orch8_types::placement::RateBudgetChange,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        SchedulingStore::change_rate_budget(&*self.inner, tenant_id, key, change, now).await
    }
    async fn delete_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<bool, StorageError> {
        SchedulingStore::delete_rate_budget(&*self.inner, tenant_id, key).await
    }
    async fn take_rate_budget_token(
        &self,
        tenant_id: &TenantId,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<orch8_types::placement::RateBudgetCheck, StorageError> {
        SchedulingStore::take_rate_budget_token(&*self.inner, tenant_id, key, now).await
    }
}
#[async_trait]
impl AdminStore for Limited {
    async fn create_session(&self, session: &Session) -> Result<(), StorageError> {
        AdminStore::create_session(&*self.inner, session).await
    }
    async fn get_session(&self, id: Uuid) -> Result<Option<Session>, StorageError> {
        AdminStore::get_session(&*self.inner, id).await
    }
    async fn get_session_by_key(
        &self,
        tenant_id: &TenantId,
        session_key: &str,
    ) -> Result<Option<Session>, StorageError> {
        AdminStore::get_session_by_key(&*self.inner, tenant_id, session_key).await
    }
    async fn list_session_summaries(
        &self,
        tenant_id: &TenantId,
        before: Option<Uuid>,
        search: Option<&str>,
        state: Option<orch8_types::session::SessionState>,
        limit: u32,
    ) -> Result<Vec<orch8_types::session::SessionSummary>, StorageError> {
        AdminStore::list_session_summaries(&*self.inner, tenant_id, before, search, state, limit)
            .await
    }
    async fn update_session_data(
        &self,
        id: Uuid,
        data: &serde_json::Value,
    ) -> Result<(), StorageError> {
        AdminStore::update_session_data(&*self.inner, id, data).await
    }
    async fn update_session_state(
        &self,
        id: Uuid,
        state: orch8_types::session::SessionState,
    ) -> Result<(), StorageError> {
        AdminStore::update_session_state(&*self.inner, id, state).await
    }
    async fn list_session_instances(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        AdminStore::list_session_instances(&*self.inner, session_id).await
    }
    async fn list_session_execution_summaries(
        &self,
        filter: &orch8_types::session::SessionExecutionFilter<'_>,
    ) -> Result<Vec<orch8_types::session::SessionExecutionSummary>, StorageError> {
        AdminStore::list_session_execution_summaries(&*self.inner, filter).await
    }
    async fn create_plugin(&self, plugin: &PluginDef) -> Result<(), StorageError> {
        AdminStore::create_plugin(&*self.inner, plugin).await
    }
    async fn get_plugin(
        &self,
        tenant_id: Option<&TenantId>,
        name: &str,
    ) -> Result<Option<PluginDef>, StorageError> {
        AdminStore::get_plugin(&*self.inner, tenant_id, name).await
    }
    async fn list_plugins(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<PluginDef>, StorageError> {
        AdminStore::list_plugins(&*self.inner, tenant_id).await
    }
    async fn update_plugin(&self, plugin: &PluginDef) -> Result<(), StorageError> {
        AdminStore::update_plugin(&*self.inner, plugin).await
    }
    async fn delete_plugin(&self, name: &str) -> Result<(), StorageError> {
        AdminStore::delete_plugin(&*self.inner, name).await
    }
    async fn delete_plugin_exact(&self, tenant_id: &str, name: &str) -> Result<(), StorageError> {
        AdminStore::delete_plugin_exact(&*self.inner, tenant_id, name).await
    }
    async fn create_trigger(&self, trigger: &TriggerDef) -> Result<(), StorageError> {
        AdminStore::create_trigger(&*self.inner, trigger).await
    }
    async fn get_trigger(
        &self,
        tenant_id: Option<&TenantId>,
        slug: &str,
    ) -> Result<Option<TriggerDef>, StorageError> {
        AdminStore::get_trigger(&*self.inner, tenant_id, slug).await
    }
    async fn list_triggers(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<TriggerDef>, StorageError> {
        AdminStore::list_triggers(&*self.inner, tenant_id, limit).await
    }
    async fn list_trigger_inventory(
        &self,
        tenant: &TenantId,
        after: Option<&str>,
        search: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerInventoryEntry>, StorageError> {
        AdminStore::list_trigger_inventory(&*self.inner, tenant, after, search, limit).await
    }
    async fn list_all_triggers(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<TriggerDef>, StorageError> {
        AdminStore::list_all_triggers(&*self.inner, tenant_id).await
    }
    async fn update_trigger(&self, trigger: &TriggerDef) -> Result<(), StorageError> {
        AdminStore::update_trigger(&*self.inner, trigger).await
    }
    async fn update_trigger_cas(
        &self,
        trigger: &TriggerDef,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        AdminStore::update_trigger_cas(&*self.inner, trigger, expected_updated_at).await
    }
    async fn delete_trigger_cas(&self, trigger: &TriggerDef) -> Result<bool, StorageError> {
        AdminStore::delete_trigger_cas(&*self.inner, trigger).await
    }
    async fn delete_trigger(&self, slug: &str) -> Result<(), StorageError> {
        AdminStore::delete_trigger(&*self.inner, slug).await
    }
    async fn claim_webhook_nonce(
        &self,
        slug: &str,
        nonce: &str,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        AdminStore::claim_webhook_nonce(&*self.inner, slug, nonce, expires_at).await
    }
    async fn create_approval_tokens(
        &self,
        tokens: &[orch8_types::approval_link::ApprovalActionToken],
    ) -> Result<(), StorageError> {
        AdminStore::create_approval_tokens(&*self.inner, tokens).await
    }
    async fn get_approval_token(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError> {
        AdminStore::get_approval_token(&*self.inner, token_hash).await
    }
    async fn consume_approval_token(
        &self,
        token_hash: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError> {
        AdminStore::consume_approval_token(&*self.inner, token_hash, now).await
    }
    async fn has_live_approval_tokens(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
        channel: orch8_types::approval_link::ApprovalChannel,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        AdminStore::has_live_approval_tokens(&*self.inner, instance_id, block_id, channel, now)
            .await
    }
    async fn create_progress_share(
        &self,
        share: &orch8_types::progress_share::ProgressShare,
    ) -> Result<(), StorageError> {
        AdminStore::create_progress_share(&*self.inner, share).await
    }
    async fn get_progress_share_by_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::progress_share::ProgressShare>, StorageError> {
        AdminStore::get_progress_share_by_hash(&*self.inner, token_hash).await
    }
    async fn list_progress_shares(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::progress_share::ProgressShare>, StorageError> {
        AdminStore::list_progress_shares(&*self.inner, tenant_id, instance_id).await
    }
    async fn revoke_progress_share(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        share_id: Uuid,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        AdminStore::revoke_progress_share(&*self.inner, tenant_id, instance_id, share_id, now).await
    }
    async fn create_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<(), StorageError> {
        AdminStore::create_alert_rule(&*self.inner, rule).await
    }
    async fn get_alert_rule(
        &self,
        tenant_id: Option<&TenantId>,
        id: Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRule>, StorageError> {
        AdminStore::get_alert_rule(&*self.inner, tenant_id, id).await
    }
    async fn list_alert_rules(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError> {
        AdminStore::list_alert_rules(&*self.inner, tenant_id, limit).await
    }
    async fn list_all_alert_rules(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError> {
        AdminStore::list_all_alert_rules(&*self.inner, tenant_id).await
    }
    async fn update_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<bool, StorageError> {
        AdminStore::update_alert_rule(&*self.inner, rule).await
    }
    async fn delete_alert_rule(
        &self,
        tenant_id: &TenantId,
        id: Uuid,
    ) -> Result<bool, StorageError> {
        AdminStore::delete_alert_rule(&*self.inner, tenant_id, id).await
    }
    async fn get_alert_rule_state(
        &self,
        rule_id: Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRuleState>, StorageError> {
        AdminStore::get_alert_rule_state(&*self.inner, rule_id).await
    }
    async fn cas_alert_rule_state(
        &self,
        state: &orch8_types::alert::AlertRuleState,
        expected_version: i64,
    ) -> Result<bool, StorageError> {
        AdminStore::cas_alert_rule_state(&*self.inner, state, expected_version).await
    }
    async fn get_trigger_poll_state(
        &self,
        slug: &str,
    ) -> Result<Option<TriggerPollState>, StorageError> {
        AdminStore::get_trigger_poll_state(&*self.inner, slug).await
    }
    async fn upsert_trigger_poll_state(
        &self,
        state: &TriggerPollState,
    ) -> Result<(), StorageError> {
        AdminStore::upsert_trigger_poll_state(&*self.inner, state).await
    }
    async fn try_acquire_trigger_poll_lease(
        &self,
        slug: &str,
        owner: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        AdminStore::try_acquire_trigger_poll_lease(&*self.inner, slug, owner, now, lease_until)
            .await
    }
    async fn create_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        AdminStore::create_credential(&*self.inner, credential).await
    }
    async fn get_credential(
        &self,
        tenant_id: Option<&TenantId>,
        id: &str,
    ) -> Result<Option<orch8_types::credential::CredentialDef>, StorageError> {
        AdminStore::get_credential(&*self.inner, tenant_id, id).await
    }
    async fn get_credential_for_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        token: DateTime<Utc>,
        id: &str,
    ) -> Result<crate::ClaimedRead<Option<orch8_types::credential::CredentialDef>>, StorageError>
    {
        AdminStore::get_credential_for_claim(&*self.inner, instance_id, tenant_id, token, id).await
    }
    async fn list_credentials(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        AdminStore::list_credentials(&*self.inner, tenant_id, limit).await
    }
    async fn credential_inventory_page(
        &self,
        tenant_id: Option<&TenantId>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialInventoryEntry>, StorageError> {
        AdminStore::credential_inventory_page(&*self.inner, tenant_id, after, limit).await
    }
    async fn list_all_credentials(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        AdminStore::list_all_credentials(&*self.inner, tenant_id).await
    }
    async fn update_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        AdminStore::update_credential(&*self.inner, credential).await
    }
    async fn update_credential_cas(
        &self,
        credential: &orch8_types::credential::CredentialDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        AdminStore::update_credential_cas(&*self.inner, credential, expected_updated_at).await
    }
    async fn claim_credential_refresh(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        AdminStore::claim_credential_refresh(&*self.inner, id, now, lease_until).await
    }
    async fn record_credential_refresh_failure(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        backoff: fn(u32) -> chrono::TimeDelta,
    ) -> Result<u32, StorageError> {
        AdminStore::record_credential_refresh_failure(&*self.inner, id, now, backoff).await
    }
    async fn reset_credential_refresh_failures(&self, id: &str) -> Result<(), StorageError> {
        AdminStore::reset_credential_refresh_failures(&*self.inner, id).await
    }
    async fn delete_credential(&self, id: &str) -> Result<(), StorageError> {
        AdminStore::delete_credential(&*self.inner, id).await
    }
    async fn list_credentials_due_for_refresh(
        &self,
        threshold: std::time::Duration,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        AdminStore::list_credentials_due_for_refresh(&*self.inner, threshold).await
    }
    async fn create_api_key(
        &self,
        key: &orch8_types::api_key::ApiKeyRecord,
    ) -> Result<(), StorageError> {
        AdminStore::create_api_key(&*self.inner, key).await
    }
    async fn lookup_api_key_by_hash(
        &self,
        key_hash: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyRecord>, StorageError> {
        AdminStore::lookup_api_key_by_hash(&*self.inner, key_hash).await
    }
    async fn list_api_keys(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyRecord>, StorageError> {
        AdminStore::list_api_keys(&*self.inner, tenant_id).await
    }
    async fn get_api_key_metadata(
        &self,
        tenant_id: &TenantId,
        id: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        AdminStore::get_api_key_metadata(&*self.inner, tenant_id, id).await
    }
    async fn api_key_inventory_page(
        &self,
        tenant_id: &TenantId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        AdminStore::api_key_inventory_page(&*self.inner, tenant_id, after, limit).await
    }
    async fn revoke_tenant_api_key(
        &self,
        tenant_id: &TenantId,
        id: &str,
    ) -> Result<bool, StorageError> {
        AdminStore::revoke_tenant_api_key(&*self.inner, tenant_id, id).await
    }
    async fn revoke_api_key(&self, id: &str) -> Result<bool, StorageError> {
        AdminStore::revoke_api_key(&*self.inner, id).await
    }
    async fn touch_api_key(
        &self,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        AdminStore::touch_api_key(&*self.inner, id, at).await
    }
    async fn register_node(
        &self,
        node: &orch8_types::cluster::ClusterNode,
    ) -> Result<(), StorageError> {
        AdminStore::register_node(&*self.inner, node).await
    }
    async fn heartbeat_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        AdminStore::heartbeat_node(&*self.inner, node_id).await
    }
    async fn record_wasm_revision_ready(
        &self,
        node: Uuid,
        revision: orch8_types::ids::SequenceId,
        ready_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        AdminStore::record_wasm_revision_ready(&*self.inner, node, revision, ready_until).await
    }
    async fn list_wasm_ready_nodes(
        &self,
        revision: orch8_types::ids::SequenceId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Uuid>, StorageError> {
        AdminStore::list_wasm_ready_nodes(&*self.inner, revision, now).await
    }
    async fn list_wasm_executor_readiness(
        &self,
        revision: orch8_types::ids::SequenceId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<crate::WasmExecutorReadiness>, StorageError> {
        AdminStore::list_wasm_executor_readiness(&*self.inner, revision, now).await
    }
    async fn drain_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        AdminStore::drain_node(&*self.inner, node_id).await
    }
    async fn deregister_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        AdminStore::deregister_node(&*self.inner, node_id).await
    }
    async fn list_nodes(&self) -> Result<Vec<orch8_types::cluster::ClusterNode>, StorageError> {
        AdminStore::list_nodes(&*self.inner).await
    }
    async fn should_drain(&self, node_id: Uuid) -> Result<bool, StorageError> {
        AdminStore::should_drain(&*self.inner, node_id).await
    }
    async fn reap_stale_nodes(
        &self,
        stale_threshold: std::time::Duration,
    ) -> Result<u64, StorageError> {
        AdminStore::reap_stale_nodes(&*self.inner, stale_threshold).await
    }
    async fn upsert_circuit_breaker(
        &self,
        state: &CircuitBreakerState,
    ) -> Result<(), StorageError> {
        AdminStore::upsert_circuit_breaker(&*self.inner, state).await
    }
    async fn list_open_circuit_breakers(&self) -> Result<Vec<CircuitBreakerState>, StorageError> {
        AdminStore::list_open_circuit_breakers(&*self.inner).await
    }
    async fn delete_circuit_breaker(
        &self,
        tenant_id: &TenantId,
        handler: &str,
    ) -> Result<(), StorageError> {
        AdminStore::delete_circuit_breaker(&*self.inner, tenant_id, handler).await
    }
    async fn append_audit_log(&self, entry: &AuditLogEntry) -> Result<(), StorageError> {
        AdminStore::append_audit_log(&*self.inner, entry).await
    }
    async fn list_audit_log(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<AuditLogEntry>, StorageError> {
        AdminStore::list_audit_log(&*self.inner, instance_id, limit).await
    }
    async fn get_bounded_workbench_events(
        &self,
        instance: InstanceId,
        tenant: &TenantId,
        after: Option<workbench::EventKey>,
        limit: u32,
    ) -> Result<Option<Vec<workbench::EventRow>>, StorageError> {
        AdminStore::get_bounded_workbench_events(&*self.inner, instance, tenant, after, limit).await
    }
    async fn list_audit_log_by_tenant(
        &self,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<AuditLogEntry>, StorageError> {
        AdminStore::list_audit_log_by_tenant(&*self.inner, tenant_id, limit).await
    }
    async fn list_tenant_changes(
        &self,
        tenant_id: &TenantId,
        after: Option<ChangeCursor>,
        limit: u32,
    ) -> Result<Vec<AuditLogEntry>, StorageError> {
        AdminStore::list_tenant_changes(&*self.inner, tenant_id, after, limit).await
    }
    async fn create_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate_threshold: f64,
        time_window_secs: i32,
        cooldown_secs: Option<i32>,
        confirmation_window_secs: Option<i32>,
        webhook_url: Option<&str>,
    ) -> Result<(), StorageError> {
        AdminStore::create_rollback_policy(
            &*self.inner,
            tenant_id,
            sequence_name,
            error_rate_threshold,
            time_window_secs,
            cooldown_secs,
            confirmation_window_secs,
            webhook_url,
        )
        .await
    }
    async fn save_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        update: crate::RollbackPolicyUpdate<'_>,
    ) -> Result<orch8_types::rollback::RollbackPolicy, StorageError> {
        AdminStore::save_rollback_policy(&*self.inner, tenant_id, sequence_name, update).await
    }
    async fn get_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<Option<orch8_types::rollback::RollbackPolicy>, StorageError> {
        AdminStore::get_rollback_policy(&*self.inner, tenant_id, sequence_name).await
    }
    async fn list_rollback_policies(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackPolicy>, StorageError> {
        AdminStore::list_rollback_policies(&*self.inner, tenant_id, limit).await
    }
    async fn delete_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<(), StorageError> {
        AdminStore::delete_rollback_policy(&*self.inner, tenant_id, sequence_name).await
    }
    async fn record_rollback(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate: f64,
        threshold: f64,
        reason: &str,
    ) -> Result<(), StorageError> {
        AdminStore::record_rollback(
            &*self.inner,
            tenant_id,
            sequence_name,
            error_rate,
            threshold,
            reason,
        )
        .await
    }
    async fn query_error_rate(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<Option<f64>, StorageError> {
        AdminStore::query_error_rate(&*self.inner, tenant_id, sequence_name, window_secs).await
    }
    async fn query_error_stats(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<(i64, i64), StorageError> {
        AdminStore::query_error_stats(&*self.inner, tenant_id, sequence_name, window_secs).await
    }
    async fn set_rollback_min_samples(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        min_samples: i32,
    ) -> Result<(), StorageError> {
        AdminStore::set_rollback_min_samples(&*self.inner, tenant_id, sequence_name, min_samples)
            .await
    }
    async fn list_rollback_history(
        &self,
        tenant_id: Option<&str>,
        sequence_name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackHistory>, StorageError> {
        AdminStore::list_rollback_history(&*self.inner, tenant_id, sequence_name, limit).await
    }
    async fn ping(&self) -> Result<(), StorageError> {
        AdminStore::ping(&*self.inner).await
    }
}
#[async_trait]
impl TelemetryStore for Limited {
    async fn telemetry_dashboard_coverage(
        &self,
    ) -> Result<Option<crate::TelemetryDashboardCoverage>, StorageError> {
        TelemetryStore::telemetry_dashboard_coverage(&*self.inner).await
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
    ) -> Result<(), StorageError> {
        TelemetryStore::ingest_telemetry_event(
            &*self.inner,
            event_type,
            payload,
            device_id,
            os_name,
            os_version,
            app_version,
            sdk_version,
            tenant_id,
            created_at,
        )
        .await
    }
    async fn ingest_telemetry_events_batch(
        &self,
        events: &[TelemetryEvent],
    ) -> Result<u64, StorageError> {
        TelemetryStore::ingest_telemetry_events_batch(&*self.inner, events).await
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
    ) -> Result<(), StorageError> {
        TelemetryStore::ingest_telemetry_error(
            &*self.inner,
            error_type,
            message,
            stack_trace,
            device_id,
            os_name,
            os_version,
            app_version,
            sdk_version,
            tenant_id,
            instance_id,
            sequence_name,
        )
        .await
    }
    async fn query_telemetry_dashboard(
        &self,
        query_type: &str,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<(String, i64)>, StorageError> {
        TelemetryStore::query_telemetry_dashboard(&*self.inner, query_type, tenant_id, start, end)
            .await
    }
    async fn delete_old_telemetry_events(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        TelemetryStore::delete_old_telemetry_events(&*self.inner, older_than, limit).await
    }
    async fn record_usage_event(&self, event: &UsageEvent) -> Result<(), StorageError> {
        TelemetryStore::record_usage_event(&*self.inner, event).await
    }
    async fn query_usage(
        &self,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<UsageAggregate>, StorageError> {
        TelemetryStore::query_usage(&*self.inner, tenant_id, start, end).await
    }
    async fn query_instance_usage_totals(
        &self,
        instance_id: InstanceId,
    ) -> Result<(i64, i64), StorageError> {
        TelemetryStore::query_instance_usage_totals(&*self.inner, instance_id).await
    }
}
#[async_trait]
impl AttentionStore for Limited {
    async fn create_attention_task(&self, task: &AttentionTask) -> Result<(), StorageError> {
        AttentionStore::create_attention_task(&*self.inner, task).await
    }
    async fn get_attention_task(
        &self,
        tenant_id: &TenantId,
        id: AttentionTaskId,
    ) -> Result<Option<AttentionTask>, StorageError> {
        AttentionStore::get_attention_task(&*self.inner, tenant_id, id).await
    }
    async fn list_attention_tasks(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        state: orch8_types::continuity_advanced::AttentionState,
        after: Option<(
            DateTime<Utc>,
            orch8_types::continuity_advanced::AttentionTaskId,
        )>,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::AttentionTask>, StorageError> {
        AttentionStore::list_attention_tasks(&*self.inner, tenant_id, state, after, limit).await
    }
    async fn claim_attention_task(
        &self,
        tenant_id: &TenantId,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        AttentionStore::claim_attention_task(&*self.inner, tenant_id, expected, assigned, now).await
    }
    async fn reassign_expired_attention_task(
        &self,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        AttentionStore::reassign_expired_attention_task(&*self.inner, expected, assigned, now).await
    }
    async fn decide_attention_task(
        &self,
        expected: &AttentionTask,
        decided: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        AttentionStore::decide_attention_task(&*self.inner, expected, decided, now).await
    }
    async fn reserve_budget(
        &self,
        reservation: &BudgetReservation,
        budget: &orch8_types::instance::Budget,
    ) -> Result<bool, StorageError> {
        AttentionStore::reserve_budget(&*self.inner, reservation, budget).await
    }
    async fn get_budget_reservation(
        &self,
        tenant_id: &TenantId,
        id: orch8_types::continuity_advanced::BudgetReservationId,
    ) -> Result<Option<BudgetReservation>, StorageError> {
        AttentionStore::get_budget_reservation(&*self.inner, tenant_id, id).await
    }
    async fn list_budget_reservations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<BudgetReservation>, StorageError> {
        AttentionStore::list_budget_reservations(&*self.inner, tenant_id, continuity_id, limit)
            .await
    }
    async fn settle_budget_reservation(
        &self,
        reservation: &BudgetReservation,
    ) -> Result<bool, StorageError> {
        AttentionStore::settle_budget_reservation(&*self.inner, reservation).await
    }
}
#[async_trait]
impl AiStore for Limited {
    async fn insert_prompt_version(
        &self,
        prompt: &orch8_types::ai::PromptTemplate,
    ) -> Result<(), StorageError> {
        AiStore::insert_prompt_version(&*self.inner, prompt).await
    }
    async fn get_prompt_version(
        &self,
        tenant_id: &str,
        name: &str,
        version: i32,
    ) -> Result<Option<orch8_types::ai::PromptTemplate>, StorageError> {
        AiStore::get_prompt_version(&*self.inner, tenant_id, name, version).await
    }
    async fn get_latest_prompt_version(
        &self,
        tenant_id: &str,
        name: &str,
    ) -> Result<Option<orch8_types::ai::PromptTemplate>, StorageError> {
        AiStore::get_latest_prompt_version(&*self.inner, tenant_id, name).await
    }
    async fn list_prompt_versions(
        &self,
        tenant_id: &str,
        name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::ai::PromptTemplate>, StorageError> {
        AiStore::list_prompt_versions(&*self.inner, tenant_id, name, limit).await
    }
    async fn upsert_prompt_label(
        &self,
        label: &orch8_types::ai::PromptLabel,
    ) -> Result<(), StorageError> {
        AiStore::upsert_prompt_label(&*self.inner, label).await
    }
    async fn get_prompt_label(
        &self,
        tenant_id: &str,
        name: &str,
        label: &str,
    ) -> Result<Option<orch8_types::ai::PromptLabel>, StorageError> {
        AiStore::get_prompt_label(&*self.inner, tenant_id, name, label).await
    }
    async fn list_prompt_labels(
        &self,
        tenant_id: &str,
        name: Option<&str>,
    ) -> Result<Vec<orch8_types::ai::PromptLabel>, StorageError> {
        AiStore::list_prompt_labels(&*self.inner, tenant_id, name).await
    }
    async fn delete_prompt_label(
        &self,
        tenant_id: &str,
        name: &str,
        label: &str,
    ) -> Result<bool, StorageError> {
        AiStore::delete_prompt_label(&*self.inner, tenant_id, name, label).await
    }
    async fn get_llm_cache_entry(
        &self,
        tenant_id: &str,
        cache_key: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::ai::LlmCacheEntry>, StorageError> {
        AiStore::get_llm_cache_entry(&*self.inner, tenant_id, cache_key, now).await
    }
    async fn put_llm_cache_entry(
        &self,
        entry: &orch8_types::ai::LlmCacheEntry,
    ) -> Result<(), StorageError> {
        AiStore::put_llm_cache_entry(&*self.inner, entry).await
    }
    async fn list_llm_cache_partition(
        &self,
        tenant_id: &str,
        partition_key: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::ai::LlmCacheEntry>, StorageError> {
        AiStore::list_llm_cache_partition(&*self.inner, tenant_id, partition_key, now, limit).await
    }
    async fn purge_llm_cache(&self, tenant_id: &str) -> Result<u64, StorageError> {
        AiStore::purge_llm_cache(&*self.inner, tenant_id).await
    }
    async fn delete_expired_llm_cache(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        AiStore::delete_expired_llm_cache(&*self.inner, now, limit).await
    }
    async fn upsert_tenant_budget(
        &self,
        budget: &orch8_types::ai::TenantBudget,
    ) -> Result<(), StorageError> {
        AiStore::upsert_tenant_budget(&*self.inner, budget).await
    }
    async fn list_tenant_budgets(
        &self,
        tenant_id: &str,
    ) -> Result<Vec<orch8_types::ai::TenantBudget>, StorageError> {
        AiStore::list_tenant_budgets(&*self.inner, tenant_id).await
    }
    async fn delete_tenant_budget(
        &self,
        tenant_id: &str,
        id: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        AiStore::delete_tenant_budget(&*self.inner, tenant_id, id).await
    }
    async fn record_budget_alert(
        &self,
        alert: &orch8_types::ai::BudgetAlert,
    ) -> Result<bool, StorageError> {
        AiStore::record_budget_alert(&*self.inner, alert).await
    }
    async fn list_budget_alerts(
        &self,
        tenant_id: &str,
        limit: u32,
    ) -> Result<Vec<orch8_types::ai::BudgetAlert>, StorageError> {
        AiStore::list_budget_alerts(&*self.inner, tenant_id, limit).await
    }
}
#[async_trait]
impl TenancyStore for Limited {
    async fn create_sub_tenant_instances_admitted(
        &self,
        instances: &[TaskInstance],
        max_active_instances: u64,
        now: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        TenancyStore::create_sub_tenant_instances_admitted(
            &*self.inner,
            instances,
            max_active_instances,
            now,
        )
        .await
    }
    async fn get_sub_tenant_limits(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
    ) -> Result<Option<orch8_types::sub_tenant::SubTenantLimits>, StorageError> {
        TenancyStore::get_sub_tenant_limits(&*self.inner, tenant_id, sub_tenant).await
    }
    async fn put_sub_tenant_limits(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        limits: &orch8_types::sub_tenant::SubTenantLimits,
    ) -> Result<(), StorageError> {
        TenancyStore::put_sub_tenant_limits(&*self.inner, tenant_id, sub_tenant, limits).await
    }
    async fn sub_tenant_usage(
        &self,
        tenant_id: &TenantId,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<orch8_types::sub_tenant::SubTenantUsage>, StorageError> {
        TenancyStore::sub_tenant_usage(&*self.inner, tenant_id, from, to).await
    }
    async fn count_active_sub_tenants(&self, since: DateTime<Utc>) -> Result<u64, StorageError> {
        TenancyStore::count_active_sub_tenants(&*self.inner, since).await
    }
    async fn ensure_sub_tenant_limits(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        limits: &orch8_types::sub_tenant::SubTenantLimits,
    ) -> Result<bool, StorageError> {
        TenancyStore::ensure_sub_tenant_limits(&*self.inner, tenant_id, sub_tenant, limits).await
    }
    async fn set_sub_tenant_suspended(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        suspended: bool,
    ) -> Result<(), StorageError> {
        TenancyStore::set_sub_tenant_suspended(&*self.inner, tenant_id, sub_tenant, suspended).await
    }
    async fn revoke_embed_token(
        &self,
        tenant_id: &TenantId,
        jti: Uuid,
        expires_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        TenancyStore::revoke_embed_token(&*self.inner, tenant_id, jti, expires_at).await
    }
    async fn embed_access_revoked(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        jti: Uuid,
    ) -> Result<bool, StorageError> {
        TenancyStore::embed_access_revoked(&*self.inner, tenant_id, sub_tenant, jti).await
    }
    async fn get_embed_theme(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Option<orch8_types::sub_tenant::EmbedTheme>, StorageError> {
        TenancyStore::get_embed_theme(&*self.inner, tenant_id).await
    }
    async fn put_embed_theme(
        &self,
        tenant_id: &TenantId,
        theme: &orch8_types::sub_tenant::EmbedTheme,
    ) -> Result<(), StorageError> {
        TenancyStore::put_embed_theme(&*self.inner, tenant_id, theme).await
    }
    async fn set_release_target(
        &self,
        release_id: Uuid,
        target: Option<&orch8_types::release::ReleaseTarget>,
    ) -> Result<bool, StorageError> {
        TenancyStore::set_release_target(&*self.inner, release_id, target).await
    }
}
#[async_trait]
impl orch8_push::PushOutboxStore for Limited {
    async fn enqueue_wake(
        &self,
        tenant_id: &str,
        device_id: &str,
        command_id: &str,
        created_at: DateTime<Utc>,
    ) -> Result<Uuid, String> {
        orch8_push::PushOutboxStore::enqueue_wake(
            &*self.inner,
            tenant_id,
            device_id,
            command_id,
            created_at,
        )
        .await
    }
    async fn enqueue_collapsible_wake(
        &self,
        wake: &orch8_push::CollapsibleWake,
    ) -> Result<Uuid, String> {
        orch8_push::PushOutboxStore::enqueue_collapsible_wake(&*self.inner, wake).await
    }
    async fn claim_due_wakes(
        &self,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_push::ClaimedWake>, String> {
        orch8_push::PushOutboxStore::claim_due_wakes(&*self.inner, now, lease_until, limit).await
    }
    async fn record_wake_outcome(
        &self,
        wake: &orch8_push::ClaimedWake,
        outcome: &orch8_push::WakeAttemptOutcome,
        recorded_at: DateTime<Utc>,
    ) -> Result<(), String> {
        orch8_push::PushOutboxStore::record_wake_outcome(&*self.inner, wake, outcome, recorded_at)
            .await
    }
    async fn record_command_acks(
        &self,
        tenant_id: &str,
        device_id: &str,
        command_ids: &[String],
        acked_at: DateTime<Utc>,
    ) -> Result<u64, String> {
        orch8_push::PushOutboxStore::record_command_acks(
            &*self.inner,
            tenant_id,
            device_id,
            command_ids,
            acked_at,
        )
        .await
    }
    async fn prune_wakes(&self, created_before: DateTime<Utc>) -> Result<u64, String> {
        orch8_push::PushOutboxStore::prune_wakes(&*self.inner, created_before).await
    }
}
#[tokio::test]
async fn limited_full_service_backend_preserves_core_and_rejects_optional_domains() {
    let limited = Limited {
        inner: Arc::new(crate::sqlite::SqliteStorage::in_memory().await.unwrap()),
    };
    let backend: &dyn StorageBackend = &limited;
    let sequence = crate::testing::fixtures::SequenceBuilder::new("limited-backend")
        .step("work", "noop")
        .build();
    let instance = crate::testing::fixtures::InstanceBuilder::for_sequence(&sequence).build();
    backend.create_sequence(&sequence).await.unwrap();
    backend.create_instance(&instance).await.unwrap();
    assert!(backend.get_instance(instance.id).await.unwrap().is_some());
    assert!(matches!(
        backend.resources(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        backend.mobile_sync(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        backend.continuity(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        backend.invariants(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        backend.evaluation(),
        Err(StorageError::Unsupported(_))
    ));
}

#[tokio::test]
async fn limited_backend_externalization_defaults_reject_payloads_before_writes() {
    let limited = Limited {
        inner: Arc::new(crate::sqlite::SqliteStorage::in_memory().await.unwrap()),
    };
    let sequence = crate::testing::fixtures::SequenceBuilder::new("limited-externalization")
        .step("work", "noop")
        .build();
    limited.create_sequence(&sequence).await.unwrap();
    let mut instance = crate::testing::fixtures::InstanceBuilder::for_sequence(&sequence).build();
    instance.context.data = serde_json::json!({"large": "sensitive payload"});
    assert!(matches!(
        limited.create_instance_externalized(&instance, 1).await,
        Err(StorageError::Unsupported(_))
    ));
    assert!(limited.get_instance(instance.id).await.unwrap().is_none());
    assert!(matches!(
        limited
            .create_instances_batch_externalized(std::slice::from_ref(&instance), 1)
            .await,
        Err(StorageError::Unsupported(_))
    ));
    assert!(limited.get_instance(instance.id).await.unwrap().is_none());
    limited.create_instance(&instance).await.unwrap();
    assert!(matches!(
        limited
            .update_instance_context_externalized(instance.id, &instance.context, 1)
            .await,
        Err(StorageError::Unsupported(_))
    ));
    assert_eq!(
        limited
            .get_instance(instance.id)
            .await
            .unwrap()
            .unwrap()
            .context
            .data,
        instance.context.data
    );
}

#[tokio::test]
async fn decorators_preserve_missing_optional_capabilities() {
    let limited: Arc<dyn StorageBackend> = Arc::new(Limited {
        inner: Arc::new(crate::sqlite::SqliteStorage::in_memory().await.unwrap()),
    });
    let faulty = crate::testing::faulty::FaultStorage::new(limited.clone());
    let encrypted = crate::encrypting::EncryptingStorage::new(
        limited,
        orch8_types::encryption::FieldEncryptor::from_bytes(&[7; 32]),
    );
    for backend in [
        &faulty as &dyn StorageBackend,
        &encrypted as &dyn StorageBackend,
    ] {
        assert!(matches!(
            backend.resources(),
            Err(StorageError::Unsupported(_))
        ));
        assert!(matches!(
            backend.mobile_sync(),
            Err(StorageError::Unsupported(_))
        ));
        assert!(matches!(
            backend.continuity(),
            Err(StorageError::Unsupported(_))
        ));
        assert!(matches!(
            backend.invariants(),
            Err(StorageError::Unsupported(_))
        ));
        assert!(matches!(
            backend.evaluation(),
            Err(StorageError::Unsupported(_))
        ));
    }
}

struct ResourceDefaults {
    inner: Arc<dyn StorageBackend>,
}
#[async_trait]
impl ResourceStore for ResourceDefaults {
    fn artifacts_enabled(&self) -> bool {
        self.inner
            .resources()
            .is_ok_and(ResourceStore::artifacts_enabled)
    }
    async fn list_instance_kv_page(
        &self,
        instance: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::restore::InstanceKvEntry>, StorageError> {
        self.inner
            .resources()?
            .list_instance_kv_page(instance, after, limit)
            .await
    }
    async fn save_checkpoint_at_epoch(
        &self,
        tenant: &TenantId,
        expected_epoch: u64,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<bool, StorageError> {
        self.inner
            .resources()?
            .save_checkpoint_at_epoch(tenant, expected_epoch, checkpoint)
            .await
    }
    async fn prune_checkpoints_at_epoch(
        &self,
        tenant: &TenantId,
        instance_id: InstanceId,
        expected_epoch: u64,
        keep: u32,
    ) -> Result<Option<u64>, StorageError> {
        self.inner
            .resources()?
            .prune_checkpoints_at_epoch(tenant, instance_id, expected_epoch, keep)
            .await
    }
    async fn set_instance_kv_expiring(
        &self,
        instance: InstanceId,
        key: &str,
        value: &serde_json::Value,
        expires_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .set_instance_kv_expiring(instance, key, value, expires_at)
            .await
    }
    async fn set_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .set_instance_kv(instance_id, key, value)
            .await
    }
    async fn set_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        self.inner
            .resources()?
            .set_instance_kv_claimed(instance_id, key, value, claim_token)
            .await
    }
    async fn get_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        key: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<crate::ClaimedRead<Option<serde_json::Value>>, StorageError> {
        self.inner
            .resources()?
            .get_instance_kv_claimed(instance_id, tenant, key, claim_token)
            .await
    }
    async fn get_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        self.inner
            .resources()?
            .get_instance_kv(instance_id, key)
            .await
    }
    async fn get_all_instance_kv(
        &self,
        instance_id: InstanceId,
    ) -> Result<HashMap<String, serde_json::Value>, StorageError> {
        self.inner
            .resources()?
            .get_all_instance_kv(instance_id)
            .await
    }
    async fn delete_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        self.inner
            .resources()?
            .delete_instance_kv_claimed(instance_id, key, claim_token)
            .await
    }
    async fn delete_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .delete_instance_kv(instance_id, key)
            .await
    }
    async fn delete_instance_kv_batch(
        &self,
        instance_id: InstanceId,
        keys: &[String],
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .delete_instance_kv_batch(instance_id, keys)
            .await
    }
    async fn set_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .set_shared_knowledge(tenant_id, namespace, key, value)
            .await
    }
    async fn get_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        self.inner
            .resources()?
            .get_shared_knowledge(tenant_id, namespace, key)
            .await
    }
    async fn list_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        limit: u32,
    ) -> Result<HashMap<String, serde_json::Value>, StorageError> {
        self.inner
            .resources()?
            .list_shared_knowledge(tenant_id, namespace, limit)
            .await
    }
    async fn delete_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .delete_shared_knowledge(tenant_id, namespace, key)
            .await
    }
    async fn delete_shared_knowledge_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .delete_shared_knowledge_batch(tenant_id, namespace, keys)
            .await
    }
    async fn put_artifact(
        &self,
        instance_id: InstanceId,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        self.inner
            .resources()?
            .put_artifact(instance_id, content_type, bytes)
            .await
    }
    async fn put_artifact_with_id(
        &self,
        instance_id: InstanceId,
        artifact_id: Uuid,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        self.inner
            .resources()?
            .put_artifact_with_id(instance_id, artifact_id, content_type, bytes)
            .await
    }
    async fn get_artifact(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.resources()?.get_artifact(key).await
    }
    async fn put_shared_wasm_module(
        &self,
        tenant: &str,
        digest: &orch8_types::plugin::WasmArtifactDigest,
        bytes: bytes::Bytes,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .put_shared_wasm_module(tenant, digest, bytes)
            .await
    }
    async fn get_shared_wasm_module(
        &self,
        tenant: &str,
        digest: &orch8_types::plugin::WasmArtifactDigest,
        limit: u64,
    ) -> Result<Option<bytes::Bytes>, StorageError> {
        self.inner
            .resources()?
            .get_shared_wasm_module(tenant, digest, limit)
            .await
    }
    async fn collect_unused_wasm_modules(
        &self,
        tenant: &orch8_types::ids::TenantId,
        before: chrono::DateTime<chrono::Utc>,
        limit: u32,
        apply: bool,
    ) -> Result<Vec<String>, StorageError> {
        self.inner
            .resources()?
            .collect_unused_wasm_modules(tenant, before, limit, apply)
            .await
    }
    async fn delete_artifact(&self, key: &str) -> Result<(), StorageError> {
        self.inner.resources()?.delete_artifact(key).await
    }
    async fn list_artifacts(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::artifact::ArtifactMeta>, StorageError> {
        self.inner.resources()?.list_artifacts(instance_id).await
    }
    async fn delete_instance_artifacts(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        self.inner
            .resources()?
            .delete_instance_artifacts(instance_id)
            .await
    }
    async fn list_artifact_gc_candidates(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        self.inner
            .resources()?
            .list_artifact_gc_candidates(cutoff, limit)
            .await
    }
    async fn mark_artifacts_gced(&self, instance_id: InstanceId) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .mark_artifacts_gced(instance_id)
            .await
    }
    async fn delete_terminal_instances(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        self.inner
            .resources()?
            .delete_terminal_instances(cutoff, limit)
            .await
    }
    async fn list_instance_gc_candidates(
        &self,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        self.inner
            .resources()?
            .list_instance_gc_candidates(cutoff, limit)
            .await
    }
    async fn purge_terminal_instances(&self, ids: &[InstanceId]) -> Result<u64, StorageError> {
        self.inner.resources()?.purge_terminal_instances(ids).await
    }
    async fn delete_expired_auxiliary(
        &self,
        retention: &AuxiliaryRetention,
        limit: u32,
    ) -> Result<u64, StorageError> {
        self.inner
            .resources()?
            .delete_expired_auxiliary(retention, limit)
            .await
    }
    async fn compact_storage(&self) -> Result<(), StorageError> {
        self.inner.resources()?.compact_storage().await
    }
    async fn save_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .save_externalized_state(instance_id, ref_key, payload)
            .await
    }
    async fn save_externalized_state_claimed(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        self.inner
            .resources()?
            .save_externalized_state_claimed(instance_id, ref_key, payload, claim_token)
            .await
    }
    async fn list_externalized_entries(
        &self,
        instance_id: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::externalizing::ExternalizedEntry>, StorageError> {
        self.inner
            .resources()?
            .list_externalized_entries(instance_id, after, limit)
            .await
    }
    async fn restore_externalized_entry(
        &self,
        entry: &crate::externalizing::ExternalizedEntry,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .restore_externalized_entry(entry)
            .await
    }
    async fn get_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        self.inner
            .resources()?
            .get_externalized_state(instance_id, ref_key)
            .await
    }
    async fn batch_get_externalized_state(
        &self,
        refs: &[(InstanceId, String)],
    ) -> Result<HashMap<(InstanceId, String), serde_json::Value>, StorageError> {
        self.inner
            .resources()?
            .batch_get_externalized_state(refs)
            .await
    }
    async fn delete_externalized_state(&self, ref_key: &str) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .delete_externalized_state(ref_key)
            .await
    }
    async fn delete_expired_externalized_state(&self, limit: u32) -> Result<u64, StorageError> {
        self.inner
            .resources()?
            .delete_expired_externalized_state(limit)
            .await
    }
    async fn create_resource_pool(
        &self,
        pool: &orch8_types::pool::ResourcePool,
    ) -> Result<(), StorageError> {
        self.inner.resources()?.create_resource_pool(pool).await
    }
    async fn get_resource_pool(
        &self,
        id: uuid::Uuid,
    ) -> Result<Option<orch8_types::pool::ResourcePool>, StorageError> {
        self.inner.resources()?.get_resource_pool(id).await
    }
    async fn list_resource_pools(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::pool::ResourcePool>, StorageError> {
        self.inner.resources()?.list_resource_pools(tenant_id).await
    }
    async fn update_pool_round_robin_index(
        &self,
        pool_id: uuid::Uuid,
        index: u32,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .update_pool_round_robin_index(pool_id, index)
            .await
    }
    async fn delete_resource_pool(&self, id: uuid::Uuid) -> Result<(), StorageError> {
        self.inner.resources()?.delete_resource_pool(id).await
    }
    async fn add_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError> {
        self.inner.resources()?.add_pool_resource(resource).await
    }
    async fn list_pool_resources(
        &self,
        pool_id: uuid::Uuid,
    ) -> Result<Vec<orch8_types::pool::PoolResource>, StorageError> {
        self.inner.resources()?.list_pool_resources(pool_id).await
    }
    async fn update_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError> {
        self.inner.resources()?.update_pool_resource(resource).await
    }
    async fn delete_pool_resource(&self, id: uuid::Uuid) -> Result<(), StorageError> {
        self.inner.resources()?.delete_pool_resource(id).await
    }
    async fn increment_resource_usage(
        &self,
        resource_id: uuid::Uuid,
        today: chrono::NaiveDate,
    ) -> Result<(), StorageError> {
        self.inner
            .resources()?
            .increment_resource_usage(resource_id, today)
            .await
    }
    async fn save_checkpoint(
        &self,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<(), StorageError> {
        self.inner.resources()?.save_checkpoint(checkpoint).await
    }
    async fn get_latest_checkpoint(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        self.inner
            .resources()?
            .get_latest_checkpoint(instance_id)
            .await
    }
    async fn get_checkpoint(
        &self,
        instance_id: InstanceId,
        checkpoint_id: Uuid,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        self.inner
            .resources()?
            .get_checkpoint(instance_id, checkpoint_id)
            .await
    }
    async fn list_checkpoints(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        self.inner
            .resources()?
            .list_checkpoints(instance_id, limit)
            .await
    }
    async fn list_checkpoint_page(
        &self,
        instance_id: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        self.inner
            .resources()?
            .list_checkpoint_page(instance_id, after, limit)
            .await
    }
    async fn prune_checkpoints(
        &self,
        instance_id: InstanceId,
        keep: u32,
    ) -> Result<u64, StorageError> {
        self.inner
            .resources()?
            .prune_checkpoints(instance_id, keep)
            .await
    }
}
#[tokio::test]
async fn resource_batch_default_rejects_nonempty_payloads_without_writing() {
    let defaults = ResourceDefaults {
        inner: Arc::new(crate::sqlite::SqliteStorage::in_memory().await.unwrap()),
    };
    let sequence = crate::testing::fixtures::SequenceBuilder::new("resource-default")
        .step("work", "noop")
        .build();
    let instance = crate::testing::fixtures::InstanceBuilder::for_sequence(&sequence).build();
    defaults.inner.create_sequence(&sequence).await.unwrap();
    defaults.inner.create_instance(&instance).await.unwrap();
    let entries = vec![("payload".to_owned(), serde_json::json!({"secret": true}))];
    assert!(matches!(
        defaults
            .batch_save_externalized_state(instance.id, &entries)
            .await,
        Err(StorageError::Unsupported(_))
    ));
    assert!(
        defaults
            .get_externalized_state(instance.id, "payload")
            .await
            .unwrap()
            .is_none()
    );
    defaults
        .batch_save_externalized_state(instance.id, &[])
        .await
        .unwrap();
}

#[tokio::test]
async fn limited_backend_counter_default_rejects_before_context_mutation() {
    let limited = Limited {
        inner: Arc::new(crate::sqlite::SqliteStorage::in_memory().await.unwrap()),
    };
    let sequence = crate::testing::fixtures::SequenceBuilder::new("limited-counter")
        .step("work", "noop")
        .build();
    let mut instance = crate::testing::fixtures::InstanceBuilder::for_sequence(&sequence).build();
    instance.context.data = serde_json::json!({"owner": "unchanged"});
    limited.create_sequence(&sequence).await.unwrap();
    limited.create_instance(&instance).await.unwrap();
    let before = limited.get_instance(instance.id).await.unwrap().unwrap();
    assert!(matches!(
        limited.increment_total_steps(instance.id).await,
        Err(StorageError::Unsupported(_))
    ));
    let after = limited.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(after.context).unwrap(),
        serde_json::to_value(before.context).unwrap()
    );
    assert_eq!(after.updated_at, before.updated_at);
}
