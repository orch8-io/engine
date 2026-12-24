#![allow(clippy::wildcard_imports)]
use super::*;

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
