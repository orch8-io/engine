//! In-memory circuit breaker registry, scoped per (tenant, handler).
//!
//! **Per-tenant isolation.** The registry is keyed by `(TenantId, String)` so a
//! failing handler for one tenant cannot trip the breaker for any other tenant
//! that shares the same handler name — a regression that would otherwise let
//! one noisy customer degrade service for everyone else calling the same code.
//! Built-ins that call arbitrary endpoints are further narrowed to their
//! destination (see [`breaker_scope`]), and only transient failures count.
//!
//! **Persisted Open state.** The in-memory state is authoritative during a
//! process lifetime, but `Open` transitions are additionally mirrored to
//! storage (when a backend is injected via [`CircuitBreakerRegistry::with_storage`])
//! so that a crash mid-cooldown does not reset every tripped breaker to
//! `Closed`. On boot the server calls [`CircuitBreakerRegistry::load_from_storage`]
//! to rehydrate `Open` rows and preserve cooldown clocks.
//!
//! Only `Open` rows are persisted. `Closed` is the default state — no reason
//! to keep a row for every untripped breaker. `HalfOpen` is a transient probe
//! state owned by the live process; persisting it would be meaningless across
//! restarts.
//!
//! Persistence runs off the hot path: state transitions call
//! [`tokio::spawn`] to fire-and-forget the storage write so `check`,
//! `record_failure`, `record_success`, and `reset` remain synchronous. This
//! keeps the in-memory registry's semantics unchanged for callers on the
//! request path while still giving us a durable backstop.

use std::borrow::{Borrow, Cow};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;
use tokio_util::task::TaskTracker;

use chrono::Utc;

use orch8_storage::StorageBackend;
use orch8_types::circuit_breaker::{BreakerState, CircuitBreakerState};
use orch8_types::ids::TenantId;

#[derive(Clone, Debug)]
struct Key(TenantId, String);

trait CircuitKey {
    fn tenant_id(&self) -> &str;
    fn handler(&self) -> &str;
}

impl CircuitKey for Key {
    fn tenant_id(&self) -> &str {
        self.0.as_str()
    }
    fn handler(&self) -> &str {
        &self.1
    }
}

impl<'a> Borrow<dyn CircuitKey + 'a> for Key {
    fn borrow(&self) -> &(dyn CircuitKey + 'a) {
        self
    }
}

impl Hash for dyn CircuitKey + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.tenant_id().hash(state);
        self.handler().hash(state);
    }
}

impl PartialEq for dyn CircuitKey + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.tenant_id() == other.tenant_id() && self.handler() == other.handler()
    }
}

impl Eq for dyn CircuitKey + '_ {}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.tenant_id().hash(state);
        self.handler().hash(state);
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.tenant_id() == other.tenant_id() && self.handler() == other.handler()
    }
}

impl Eq for Key {}

struct KeyRef<'a>(&'a TenantId, &'a str);

impl CircuitKey for KeyRef<'_> {
    fn tenant_id(&self) -> &str {
        self.0.as_str()
    }
    fn handler(&self) -> &str {
        self.1
    }
}

/// Handlers that the circuit breaker should NOT track.
///
/// The breaker exists to protect against cascading failures in external
/// dependencies (HTTP APIs, LLM providers, plugin sidecars, gRPC services,
/// external worker queues). Pure control-flow / internal built-ins have no
/// external dependency and would only cause false positives — a `fail` step
/// in a test or a `send_signal` that loses a race shouldn't take down every
/// instance using that handler for a minute.
///
/// Policy lives alongside the breaker (and not e.g. on `StepHandler`) so the
/// set is a single visible list rather than scattered opt-outs. External
/// (unknown) handlers route through the worker queue and aren't dispatched
/// here either; they're tracked separately if/when the worker path is wired.
pub fn is_breaker_tracked(handler: &str) -> bool {
    !matches!(
        handler,
        "noop"
            | "log"
            | "sleep"
            | "fail"
            | "self_modify"
            | "emit_event"
            | "send_signal"
            | "query_instance"
            | "human_review"
    )
}

/// The breaker name for a step: the handler, narrowed to its destination
/// for built-ins that talk to arbitrary endpoints, so one failing vendor
/// does not black out every other `http_request` (or LLM provider) of the
/// tenant.
///
/// - `http_request` / `tool_call` / `mcp_call`: `handler@host` from a
///   literal `url` param.
/// - `llm_call` / `agent` / `embed`: `handler@provider` from a literal
///   `provider` param.
///
/// A templated or missing destination falls back to the bare handler name.
/// The same params must be passed at check and record time.
#[must_use]
pub fn breaker_scope<'a>(handler: &'a str, params: &serde_json::Value) -> Cow<'a, str> {
    let literal = |key: &str| {
        params
            .get(key)
            .and_then(serde_json::Value::as_str)
            .filter(|v| !v.contains("{{"))
    };
    let destination = match handler {
        "http_request" | "tool_call" | "mcp_call" => literal("url")
            .and_then(|u| url::Url::parse(u).ok())
            .and_then(|u| u.host_str().map(str::to_ascii_lowercase)),
        "llm_call" | "agent" | "embed" => literal("provider").map(str::to_ascii_lowercase),
        _ => None,
    };
    match destination {
        Some(dest) if !dest.is_empty() => Cow::Owned(format!("{handler}@{dest}")),
        _ => Cow::Borrowed(handler),
    }
}

/// While `HalfOpen`, callers other than the single probe are deferred this
/// long before re-checking.
const HALF_OPEN_RETRY_SECS: u64 = 5;

/// A `HalfOpen` probe that never reports back (lost worker, crashed node)
/// is considered abandoned after this long, and the next caller probes.
const PROBE_TIMEOUT: chrono::TimeDelta = chrono::TimeDelta::seconds(60);

/// A persistence write for one breaker, ordered by `seq`.
#[derive(Clone)]
enum PersistOp {
    Upsert(CircuitBreakerState),
    Delete(TenantId, String),
}

#[derive(Default)]
struct WorkerReportProjection {
    initialized: bool,
    pending: Option<(PersistOp, u64)>,
    projected: Option<CircuitBreakerState>,
}

/// In-memory circuit breaker registry. Each `(tenant, handler)` pair gets its
/// own breaker; tenants are isolated.
pub struct CircuitBreakerRegistry {
    breakers: DashMap<Key, CircuitBreakerState>,
    /// `HalfOpen` breakers whose single probe call is in flight, with the
    /// time the probe was handed out. Only one caller may probe a recovering
    /// dependency; everyone else keeps being deferred until the probe's
    /// success/failure closes or re-opens the breaker.
    probes: DashMap<Key, chrono::DateTime<Utc>>,
    /// Monotonic sequence stamped on every persistence write while the
    /// breaker's shard lock is held, so writes for one key apply in
    /// transition order even though they run as independent tasks.
    persist_seq: AtomicU64,
    /// Per-key "last applied sequence", guarded by an async mutex so the
    /// storage writes for one key are serialized and a stale write that
    /// lost the race to a newer one is dropped (an out-of-order
    /// upsert-after-delete would otherwise revive a closed breaker on the
    /// next boot).
    persist_applied: DashMap<Key, Arc<tokio::sync::Mutex<u64>>>,
    worker_reports: DashMap<uuid::Uuid, Arc<tokio::sync::Mutex<WorkerReportProjection>>>,
    default_threshold: u32,
    default_cooldown_secs: u64,
    /// Optional storage backend for persisting `Open` transitions. When `None`
    /// the registry behaves as pure in-memory (used by unit tests and in
    /// configurations where durability isn't required).
    storage: Option<Arc<dyn StorageBackend>>,
    /// Tracks outstanding fire-and-forget persistence tasks so the server
    /// can wait for them at shutdown via [`Self::flush`]. Without this the
    /// bare `tokio::spawn` used previously could be aborted mid-write when
    /// the Tokio runtime started shutting down — leaving persisted state
    /// inconsistent with the in-memory registry the next process saw.
    tracker: TaskTracker,
}

impl CircuitBreakerRegistry {
    #[must_use]
    pub fn new(default_threshold: u32, default_cooldown_secs: u64) -> Self {
        Self {
            breakers: DashMap::new(),
            probes: DashMap::new(),
            persist_seq: AtomicU64::new(0),
            persist_applied: DashMap::new(),
            worker_reports: DashMap::new(),
            default_threshold,
            default_cooldown_secs,
            storage: None,
            tracker: TaskTracker::new(),
        }
    }

    /// Close the tracker and await every in-flight persistence task.
    ///
    /// Callers should invoke this during graceful shutdown *after* all
    /// state-transition sources have stopped producing new writes. Once
    /// closed the tracker rejects new tasks, so this is a one-shot drain;
    /// subsequent `spawn_persist` calls become no-ops (the
    /// tracker returns early) and only in-memory state remains authoritative
    /// for the brief window before process exit.
    pub async fn flush(&self) {
        self.tracker.close();
        self.tracker.wait().await;
    }

    /// Builder-style constructor that wires a storage backend for persistence
    /// of `Open` transitions. Use this at server boot after the storage
    /// backend is constructed.
    #[must_use]
    pub fn with_storage(mut self, storage: Arc<dyn StorageBackend>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Hydrate the registry from previously persisted `Open` rows. Call this
    /// once at boot after [`Self::with_storage`]. Rows still within their
    /// cooldown window are restored as `Open`; rows whose cooldown has
    /// already expired are restored as `HalfOpen` so the first subsequent
    /// call probes the handler.
    ///
    /// Non-fatal on storage errors — the registry remains empty and callers
    /// see the default `Closed` behaviour, which is a safer default than
    /// failing boot outright.
    pub async fn load_from_storage(&self) {
        let Some(storage) = self.storage.as_ref() else {
            return;
        };
        match storage.list_open_circuit_breakers().await {
            Ok(rows) => {
                for state in rows {
                    let key = Key(state.tenant_id.clone(), state.handler.clone());
                    self.breakers.insert(key, state);
                }
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to load persisted circuit breakers; starting empty"
                );
            }
        }
    }

    /// Check if a handler is allowed to execute for a tenant. Returns `Ok(())`
    /// if allowed, or `Err(remaining_cooldown_secs)` if the circuit is open.
    pub fn check(&self, tenant_id: &TenantId, handler: &str) -> Result<(), u64> {
        let now = Utc::now();

        // Fast path: acquire a read lock. In the vast majority of cases (healthy
        // circuit), we can authorize execution without acquiring a write lock
        // on the DashMap shard, avoiding severe contention on the hot path.
        let search = KeyRef(tenant_id, handler);
        let q: &dyn CircuitKey = &search;
        if let Some(breaker) = self.breakers.get(q)
            && breaker.state == BreakerState::Closed
        {
            return Ok(());
        }

        // Mid path: if the breaker is Open/HalfOpen, we acquire a write lock
        // via get_mut to potentially mutate it, without allocating a new Key
        // string.
        if let Some(mut breaker) = self.breakers.get_mut(q) {
            return match breaker.state {
                BreakerState::Closed => Ok(()),
                // Single probe: only the caller that takes the probe slot
                // goes through; the rest are deferred briefly.
                BreakerState::HalfOpen => {
                    if self.try_take_probe(tenant_id, handler, now) {
                        Ok(())
                    } else {
                        Err(HALF_OPEN_RETRY_SECS)
                    }
                }
                BreakerState::Open => {
                    if let Some(opened_at) = breaker.opened_at {
                        #[allow(clippy::cast_sign_loss)]
                        let elapsed = (now - opened_at).num_seconds().max(0) as u64;
                        if elapsed >= breaker.cooldown_secs {
                            breaker.state = BreakerState::HalfOpen;
                            // Cooldown elapsed: transitioning to HalfOpen means the
                            // breaker is no longer protecting — remove from
                            // durable store so a crash now doesn't revive it.
                            let op = PersistOp::Delete(
                                breaker.tenant_id.clone(),
                                breaker.handler.clone(),
                            );
                            let seq = self.next_persist_seq();
                            // This caller is the probe.
                            self.probes
                                .insert(Key(tenant_id.clone(), handler.to_string()), now);
                            drop(breaker);
                            self.spawn_persist(op, seq);
                            Ok(())
                        } else {
                            Err(breaker.cooldown_secs - elapsed)
                        }
                    } else {
                        // No opened_at means it was just set — cooldown starts now
                        breaker.opened_at = Some(now);
                        let cooldown = breaker.cooldown_secs;
                        let op = PersistOp::Upsert(breaker.clone());
                        let seq = self.next_persist_seq();
                        drop(breaker);
                        self.spawn_persist(op, seq);
                        Err(cooldown)
                    }
                }
            };
        }

        // Slow path: if the breaker doesn't exist yet, we acquire
        // a write lock to initialize it.
        let key = Key(tenant_id.clone(), handler.to_string());
        self.breakers
            .entry(key)
            .or_insert_with(|| self.default_breaker(tenant_id, handler));

        Ok(())
    }

    /// Record a successful execution for a tenant+handler. Clears failures and
    /// closes the breaker. If the breaker was previously `Open` the persisted
    /// row is removed so a subsequent crash doesn't revive it.
    pub fn record_success(&self, tenant_id: &TenantId, handler: &str) {
        let search = KeyRef(tenant_id, handler);
        let q: &dyn CircuitKey = &search;

        // Fast path: if the breaker is already completely healthy (Closed with 0 failures),
        // we can skip acquiring a write lock entirely. This makes the standard success
        // path effectively free of lock contention.
        if let Some(breaker) = self.breakers.get(q)
            && breaker.state == BreakerState::Closed
            && breaker.failure_count == 0
        {
            return;
        }

        let mut delete = None;
        if let Some(mut breaker) = self.breakers.get_mut(q) {
            let was_open = matches!(breaker.state, BreakerState::Open | BreakerState::HalfOpen);
            breaker.failure_count = 0;
            breaker.state = BreakerState::Closed;
            breaker.opened_at = None;
            if was_open {
                delete = Some((
                    PersistOp::Delete(breaker.tenant_id.clone(), breaker.handler.clone()),
                    self.next_persist_seq(),
                ));
            }
        }
        self.probes.remove(q);
        if let Some((op, seq)) = delete {
            self.spawn_persist(op, seq);
        }
    }

    /// Record a failure for a tenant+handler. May trip the circuit to `Open`,
    /// which also persists the transition.
    pub fn record_failure(&self, tenant_id: &TenantId, handler: &str) {
        let now = Utc::now();
        let search = KeyRef(tenant_id, handler);
        let q: &dyn CircuitKey = &search;

        // ⚡ Bolt: Fast path read lock to avoid write-lock contention. If the circuit
        // is already fully Open, there is no need to increment the failure count
        // or acquire a write lock on the DashMap shard.
        if let Some(breaker) = self.breakers.get(q)
            && breaker.state == BreakerState::Open
        {
            return;
        }

        let mut tripped_snapshot = None;

        if let Some(mut breaker) = self.breakers.get_mut(q) {
            breaker.failure_count += 1;

            if breaker.failure_count >= breaker.failure_threshold
                && breaker.state != BreakerState::Open
            {
                breaker.state = BreakerState::Open;
                breaker.opened_at = Some(now);
                tripped_snapshot =
                    Some((PersistOp::Upsert(breaker.clone()), self.next_persist_seq()));
            }
        } else {
            let key = Key(tenant_id.clone(), handler.to_string());
            let mut breaker = self
                .breakers
                .entry(key)
                .or_insert_with(|| self.default_breaker(tenant_id, handler));

            breaker.failure_count += 1;

            if breaker.failure_count >= breaker.failure_threshold
                && breaker.state != BreakerState::Open
            {
                breaker.state = BreakerState::Open;
                breaker.opened_at = Some(now);
                tripped_snapshot =
                    Some((PersistOp::Upsert(breaker.clone()), self.next_persist_seq()));
            }
        }

        // A failed probe re-opened the breaker (or the breaker was never
        // probing): either way the probe slot is free again.
        self.probes.remove(q);
        if let Some((op, seq)) = tripped_snapshot {
            self.spawn_persist(op, seq);
        }
    }

    /// Project one durable worker accounting event into the live aggregate.
    /// An Open upsert/success delete and its receipt commit together under the
    /// same ordered persistence mutex as in-process transitions. Closed counts
    /// retain the registry's existing reset-on-restart contract.
    #[allow(clippy::too_many_lines)]
    pub async fn worker_report_event(
        &self,
        storage: &dyn StorageBackend,
        claim: &orch8_storage::worker_report::WorkerReportClaim,
    ) -> Result<bool, orch8_types::error::StorageError> {
        use orch8_storage::worker_report::{WorkerBreakerChange, WorkerReportKind};
        let scope = claim.report.scope();
        // Failed persistence can retain a pending projection. Stop admitting new
        // projections at the cap; durable intents remain available for retry.
        if self.worker_reports.len() >= 50_000 && !self.worker_reports.contains_key(&scope.id) {
            return Err(orch8_types::error::StorageError::PoolExhausted);
        }
        let slot = Arc::clone(
            self.worker_reports
                .entry(scope.id)
                .or_insert_with(|| {
                    Arc::new(tokio::sync::Mutex::new(WorkerReportProjection::default()))
                })
                .value(),
        );
        let mut projection = slot.lock().await;
        if storage.worker_report_accounted(claim).await? {
            if !storage.worker_report_current(claim).await? {
                self.refresh_superseded_report(storage, scope, projection.projected.as_ref())
                    .await?;
            }
            self.worker_reports.remove(&scope.id);
            return Ok(true);
        }
        if !storage.worker_report_current(claim).await? {
            let committed = storage.commit_worker_report_accounting(claim, None).await?;
            if committed {
                self.refresh_superseded_report(storage, scope, projection.projected.as_ref())
                    .await?;
                self.worker_reports.remove(&scope.id);
            }
            return Ok(committed);
        }
        if !projection.initialized {
            let key = Key(scope.tenant.clone(), scope.handler.clone());
            let mut breaker = self
                .breakers
                .entry(key)
                .or_insert_with(|| self.default_breaker(&scope.tenant, &scope.handler));
            if scope.kind == WorkerReportKind::Completed {
                breaker.failure_count = 0;
                breaker.state = BreakerState::Closed;
                breaker.opened_at = None;
                projection.pending = Some((
                    PersistOp::Delete(scope.tenant.clone(), scope.handler.clone()),
                    self.next_persist_seq(),
                ));
            } else {
                if breaker.state != BreakerState::Open {
                    breaker.failure_count = breaker.failure_count.saturating_add(1);
                    if breaker.failure_count >= breaker.failure_threshold {
                        breaker.state = BreakerState::Open;
                        breaker.opened_at = Some(Utc::now());
                    }
                }
                if breaker.state == BreakerState::Open {
                    projection.pending =
                        Some((PersistOp::Upsert(breaker.clone()), self.next_persist_seq()));
                }
            }
            projection.projected = Some(breaker.clone());
            drop(breaker);
            self.probes
                .remove(&KeyRef(&scope.tenant, &scope.handler) as &dyn CircuitKey);
            projection.initialized = true;
        }
        let key = Key(scope.tenant.clone(), scope.handler.clone());
        let persistence = Arc::clone(
            self.persist_applied
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(0)))
                .value(),
        );
        let mut applied = persistence.lock().await;
        let pending = projection.pending.clone();
        let change = pending
            .as_ref()
            .filter(|(_, seq)| *seq >= *applied)
            .map(|(op, _)| match op {
                PersistOp::Upsert(state) => WorkerBreakerChange::Upsert(state.clone()),
                PersistOp::Delete(tenant, handler) => WorkerBreakerChange::Delete {
                    tenant: tenant.clone(),
                    handler: handler.clone(),
                },
            });
        let committed = storage
            .commit_worker_report_accounting(claim, change.as_ref())
            .await?;
        if committed {
            if !storage.worker_report_current(claim).await? {
                self.refresh_superseded_report(storage, scope, projection.projected.as_ref())
                    .await?;
            }
            if let Some((_, seq)) = pending {
                *applied = (*applied).max(seq);
            }
            self.worker_reports.remove(&scope.id);
        }
        Ok(committed)
    }

    async fn refresh_superseded_report(
        &self,
        storage: &dyn StorageBackend,
        scope: &orch8_storage::worker_report::WorkerReportScope,
        projected: Option<&CircuitBreakerState>,
    ) -> Result<(), orch8_types::error::StorageError> {
        let Some(projected) = projected else {
            return Ok(());
        };
        let persisted = storage
            .list_open_circuit_breakers()
            .await?
            .into_iter()
            .find(|state| state.tenant_id == scope.tenant && state.handler == scope.handler);
        let query = KeyRef(&scope.tenant, &scope.handler);
        let query: &dyn CircuitKey = &query;
        if let Some(mut current) = self.breakers.get_mut(query)
            && &*current == projected
        {
            *current =
                persisted.unwrap_or_else(|| self.default_breaker(&scope.tenant, &scope.handler));
        }
        Ok(())
    }

    pub(crate) fn forget_worker_report(&self, id: uuid::Uuid) {
        self.worker_reports.remove(&id);
    }

    /// List all breakers for a given tenant.
    pub fn list_for_tenant(&self, tenant_id: &TenantId) -> Vec<CircuitBreakerState> {
        self.breakers
            .iter()
            .filter(|item| &item.key().0 == tenant_id)
            .map(|item| item.value().clone())
            .collect()
    }

    /// List all breakers across every tenant. Intended for admin tooling.
    pub fn list_all(&self) -> Vec<CircuitBreakerState> {
        self.breakers
            .iter()
            .map(|item| item.value().clone())
            .collect()
    }

    /// Get the current state of a specific tenant+handler's breaker.
    pub fn get(&self, tenant_id: &TenantId, handler: &str) -> Option<CircuitBreakerState> {
        let search = KeyRef(tenant_id, handler);
        let q: &dyn CircuitKey = &search;
        self.breakers.get(q).map(|item| item.value().clone())
    }

    /// Reset a tenant+handler's breaker to `Closed`, clearing failures and
    /// removing any persisted row.
    pub fn reset(&self, tenant_id: &TenantId, handler: &str) {
        self.reset_matching(tenant_id, handler, None);
    }

    /// Reset only when the current in-memory state still matches the review.
    /// Comparison and reset share the same breaker lock.
    pub fn reset_reviewed(&self, expected: &CircuitBreakerState) -> bool {
        self.reset_matching(&expected.tenant_id, &expected.handler, Some(expected))
    }

    fn reset_matching(
        &self,
        tenant_id: &TenantId,
        handler: &str,
        expected: Option<&CircuitBreakerState>,
    ) -> bool {
        let search = KeyRef(tenant_id, handler);
        let q: &dyn CircuitKey = &search;
        let Some(mut breaker) = self.breakers.get_mut(q) else {
            if expected.is_none() {
                self.probes.remove(q);
            }
            return false;
        };
        if expected.is_some_and(|expected| breaker.value() != expected) {
            return false;
        }

        breaker.state = BreakerState::Closed;
        breaker.failure_count = 0;
        breaker.opened_at = None;
        let op = PersistOp::Delete(breaker.tenant_id.clone(), breaker.handler.clone());
        let seq = self.next_persist_seq();
        self.probes.remove(q);
        drop(breaker);
        self.spawn_persist(op, seq);
        true
    }

    /// Hand out the single `HalfOpen` probe slot for this key, unless a
    /// live (non-abandoned) probe already holds it.
    fn try_take_probe(
        &self,
        tenant_id: &TenantId,
        handler: &str,
        now: chrono::DateTime<Utc>,
    ) -> bool {
        let key = Key(tenant_id.clone(), handler.to_string());
        match self.probes.entry(key) {
            dashmap::Entry::Occupied(mut held) => {
                if now - *held.get() >= PROBE_TIMEOUT {
                    held.insert(now);
                    true
                } else {
                    false
                }
            }
            dashmap::Entry::Vacant(slot) => {
                slot.insert(now);
                true
            }
        }
    }

    fn next_persist_seq(&self) -> u64 {
        self.persist_seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn default_breaker(&self, tenant_id: &TenantId, handler: &str) -> CircuitBreakerState {
        CircuitBreakerState {
            tenant_id: tenant_id.clone(),
            handler: handler.to_string(),
            state: BreakerState::Closed,
            failure_count: 0,
            failure_threshold: self.default_threshold,
            cooldown_secs: self.default_cooldown_secs,
            opened_at: None,
        }
    }

    /// Tracked fire-and-forget persistence write. Silent no-op when no
    /// storage is wired (tests, non-durable configs). Once the tracker has
    /// been closed (see [`Self::flush`]) new tasks are rejected, which is
    /// the intended shutdown semantics.
    ///
    /// Writes for one key are serialized through a per-key mutex holding
    /// the last applied `seq`; a write older than one already applied is
    /// dropped, so the durable row always reflects the latest transition.
    fn spawn_persist(&self, op: PersistOp, seq: u64) {
        let Some(storage) = self.storage.clone() else {
            return;
        };
        let key = match &op {
            PersistOp::Upsert(state) => Key(state.tenant_id.clone(), state.handler.clone()),
            PersistOp::Delete(tenant, handler) => Key(tenant.clone(), handler.clone()),
        };
        let slot = Arc::clone(
            self.persist_applied
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(0)))
                .value(),
        );
        self.tracker.spawn(async move {
            let mut applied = slot.lock().await;
            if *applied > seq {
                return; // a newer transition for this key already landed
            }
            let result = match op {
                PersistOp::Upsert(state) => storage.upsert_circuit_breaker(&state).await,
                PersistOp::Delete(tenant, handler) => {
                    storage.delete_circuit_breaker(&tenant, &handler).await
                }
            };
            match result {
                Ok(()) => *applied = seq,
                Err(error) => {
                    tracing::warn!(%error, "failed to persist ordered circuit breaker transition");
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tid(s: &str) -> TenantId {
        TenantId::unchecked(s)
    }

    /// L5-05: one failing vendor must not open the breaker for another.
    #[test]
    fn scope_separates_destinations() {
        use serde_json::json;
        let a = breaker_scope(
            "http_request",
            &json!({"url": "https://A.example/v1/x?k=1"}),
        );
        let b = breaker_scope("http_request", &json!({"url": "https://b.example/hook"}));
        assert_eq!(a, "http_request@a.example");
        assert_eq!(b, "http_request@b.example");
        assert_eq!(
            breaker_scope("llm_call", &json!({"provider": "anthropic"})),
            "llm_call@anthropic"
        );
        // Templated or missing destinations share the handler-wide breaker.
        assert_eq!(
            breaker_scope("http_request", &json!({"url": "{{ context.data.url }}"})),
            "http_request"
        );
        assert_eq!(
            breaker_scope("custom", &json!({"url": "https://a.example"})),
            "custom"
        );

        let cb = CircuitBreakerRegistry::new(2, 60);
        let t = tid("t");
        cb.record_failure(&t, &a);
        cb.record_failure(&t, &a);
        assert!(cb.check(&t, &a).is_err());
        assert!(cb.check(&t, &b).is_ok(), "host B unaffected by host A");
    }

    #[test]
    fn closed_allows_requests() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        assert!(cb.check(&tid("t"), "test_handler").is_ok());
    }

    #[test]
    fn opens_after_threshold() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        let t = tid("t");
        cb.record_failure(&t, "test_handler");
        cb.record_failure(&t, "test_handler");
        assert!(cb.check(&t, "test_handler").is_ok());
        cb.record_failure(&t, "test_handler");
        assert!(cb.check(&t, "test_handler").is_err());
    }

    #[test]
    fn success_resets_failures() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        let t = tid("t");
        cb.record_failure(&t, "test_handler");
        cb.record_failure(&t, "test_handler");
        cb.record_success(&t, "test_handler");
        cb.record_failure(&t, "test_handler");
        cb.record_failure(&t, "test_handler");
        assert!(cb.check(&t, "test_handler").is_ok());
    }

    #[test]
    fn reset_closes_circuit() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        let t = tid("t");
        for _ in 0..3 {
            cb.record_failure(&t, "test_handler");
        }
        assert!(cb.check(&t, "test_handler").is_err());
        cb.reset(&t, "test_handler");
        assert!(cb.check(&t, "test_handler").is_ok());
    }

    #[test]
    fn reviewed_reset_rejects_a_stale_snapshot_and_its_replay() {
        let cb = CircuitBreakerRegistry::new(2, 30);
        let tenant = tid("t");
        let handler = "test_handler";
        cb.record_failure(&tenant, handler);
        let stale = cb.get(&tenant, handler).unwrap();
        cb.record_failure(&tenant, handler);
        let opened = cb.get(&tenant, handler).unwrap();

        assert!(!cb.reset_reviewed(&stale));
        assert_eq!(cb.get(&tenant, handler).unwrap(), opened);
        assert!(cb.reset_reviewed(&opened));
        let closed = cb.get(&tenant, handler).unwrap();
        assert_eq!(closed.state, BreakerState::Closed);
        assert_eq!(closed.failure_count, 0);
        assert_eq!(closed.opened_at, None);
        assert!(!cb.reset_reviewed(&opened));
        assert_eq!(cb.get(&tenant, handler).unwrap(), closed);
    }

    #[test]
    fn half_open_after_cooldown() {
        let cb = CircuitBreakerRegistry::new(3, 0);
        let t = tid("t");
        for _ in 0..3 {
            cb.record_failure(&t, "test_handler");
        }
        assert!(cb.check(&t, "test_handler").is_ok());
        let state = cb.get(&t, "test_handler").unwrap();
        assert_eq!(state.state, BreakerState::HalfOpen);
    }

    /// ENG-R-N9: `HalfOpen` admits exactly one probe; everyone else is
    /// deferred until the probe reports back.
    #[test]
    fn half_open_admits_a_single_probe() {
        let cb = CircuitBreakerRegistry::new(1, 0);
        let t = tid("t");
        cb.record_failure(&t, "h");
        assert!(cb.check(&t, "h").is_ok(), "first caller is the probe");
        assert_eq!(cb.get(&t, "h").unwrap().state, BreakerState::HalfOpen);
        assert_eq!(cb.check(&t, "h"), Err(HALF_OPEN_RETRY_SECS));
        assert_eq!(cb.check(&t, "h"), Err(HALF_OPEN_RETRY_SECS));

        cb.record_success(&t, "h");
        assert!(cb.check(&t, "h").is_ok());
        assert!(cb.check(&t, "h").is_ok(), "closed again: everyone passes");
    }

    /// A failed probe re-opens the breaker and frees the probe slot for the
    /// next cooldown expiry.
    #[test]
    fn failed_probe_frees_the_probe_slot() {
        let cb = CircuitBreakerRegistry::new(1, 0);
        let t = tid("t");
        cb.record_failure(&t, "h");
        assert!(cb.check(&t, "h").is_ok());
        cb.record_failure(&t, "h");
        assert_eq!(cb.get(&t, "h").unwrap().state, BreakerState::Open);
        assert!(
            cb.check(&t, "h").is_ok(),
            "zero cooldown: next caller probes"
        );
        assert!(cb.check(&t, "h").is_err());
    }

    #[test]
    fn check_is_noop_on_first_call_per_handler() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        let t = tid("t");
        assert!(cb.check(&t, "h1").is_ok());
        assert!(cb.check(&t, "h2").is_ok());
        assert_eq!(cb.list_all().len(), 2);
    }

    #[test]
    fn get_returns_none_for_unknown_handler() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        assert!(cb.get(&tid("t"), "never_checked").is_none());
    }

    #[test]
    fn breakers_are_isolated_per_handler() {
        let cb = CircuitBreakerRegistry::new(2, 30);
        let t = tid("t");
        cb.record_failure(&t, "h1");
        cb.record_failure(&t, "h1");
        assert!(cb.check(&t, "h1").is_err());
        assert!(cb.check(&t, "h2").is_ok());
    }

    #[test]
    fn breakers_are_isolated_per_tenant() {
        // Same handler name, different tenants: one tenant tripping the
        // breaker must NOT affect the other tenant.
        let cb = CircuitBreakerRegistry::new(2, 30);
        let a = tid("tenant-a");
        let b = tid("tenant-b");
        cb.record_failure(&a, "shared_handler");
        cb.record_failure(&a, "shared_handler");
        assert!(cb.check(&a, "shared_handler").is_err());
        assert!(
            cb.check(&b, "shared_handler").is_ok(),
            "tenant-b must not be affected by tenant-a's failures on the same handler"
        );
    }

    #[test]
    fn list_for_tenant_filters_correctly() {
        let cb = CircuitBreakerRegistry::new(2, 30);
        let a = tid("a");
        let b = tid("b");
        cb.record_failure(&a, "h1");
        cb.record_failure(&b, "h2");
        cb.record_failure(&b, "h3");
        assert_eq!(cb.list_for_tenant(&a).len(), 1);
        assert_eq!(cb.list_for_tenant(&b).len(), 2);
        assert_eq!(cb.list_all().len(), 3);
    }

    #[test]
    fn record_success_on_untracked_handler_is_noop() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        cb.record_success(&tid("t"), "ghost_handler");
        assert!(cb.get(&tid("t"), "ghost_handler").is_none());
    }

    #[test]
    fn reset_on_untracked_handler_is_noop() {
        let cb = CircuitBreakerRegistry::new(3, 30);
        cb.reset(&tid("t"), "ghost");
        assert!(cb.get(&tid("t"), "ghost").is_none());
    }

    #[test]
    fn half_open_success_fully_closes() {
        let cb = CircuitBreakerRegistry::new(2, 0);
        let t = tid("t");
        cb.record_failure(&t, "h");
        cb.record_failure(&t, "h");
        cb.check(&t, "h").unwrap();
        assert_eq!(cb.get(&t, "h").unwrap().state, BreakerState::HalfOpen);
        cb.record_success(&t, "h");
        let s = cb.get(&t, "h").unwrap();
        assert_eq!(s.state, BreakerState::Closed);
        assert_eq!(s.failure_count, 0);
        assert!(s.opened_at.is_none());
    }

    #[test]
    fn failure_threshold_stored_from_defaults() {
        let cb = CircuitBreakerRegistry::new(7, 120);
        let t = tid("t");
        cb.record_failure(&t, "x");
        let s = cb.get(&t, "x").unwrap();
        assert_eq!(s.failure_threshold, 7);
        assert_eq!(s.cooldown_secs, 120);
        assert_eq!(s.failure_count, 1);
        assert_eq!(s.state, BreakerState::Closed);
    }

    #[test]
    fn list_all_reflects_cleared_state_after_reset() {
        let cb = CircuitBreakerRegistry::new(2, 30);
        let t = tid("t");
        cb.record_failure(&t, "a");
        cb.record_failure(&t, "a");
        assert!(cb.check(&t, "a").is_err());
        cb.reset(&t, "a");
        let all = cb.list_all();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].state, BreakerState::Closed);
        assert_eq!(all[0].failure_count, 0);
    }

    /// Stab#15: shutdown path must drain pending persistence writes.
    /// Pre-fix, `spawn_upsert` was a raw `tokio::spawn` with no handle —
    /// on runtime teardown those tasks could be aborted mid-write, leaving
    /// the DB lagging the in-memory state that the next process hydrated
    /// against at boot. `flush` closes the tracker and awaits all
    /// outstanding writes so the persisted row is guaranteed on disk.
    #[tokio::test]
    async fn flush_drains_pending_persistence_writes() {
        use orch8_storage::sqlite::SqliteStorage;
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let cb = CircuitBreakerRegistry::new(2, 30).with_storage(storage.clone());
        let t = tid("t");
        // Trip the breaker — this triggers `spawn_upsert` on the tracker.
        cb.record_failure(&t, "payment_api");
        cb.record_failure(&t, "payment_api");
        assert!(cb.check(&t, "payment_api").is_err());

        // Flush: must complete after the tracked upsert has finished.
        cb.flush().await;

        // The persisted row is now visible — a fresh registry rehydrating
        // from the same storage sees Open state and preserves isolation.
        let rehydrated = CircuitBreakerRegistry::new(2, 30).with_storage(storage);
        rehydrated.load_from_storage().await;
        let s = rehydrated.get(&t, "payment_api").expect("row persisted");
        assert!(matches!(
            s.state,
            BreakerState::Open | BreakerState::HalfOpen
        ));
    }

    #[test]
    fn noop_is_not_tracked() {
        assert!(!is_breaker_tracked("noop"));
    }

    #[test]
    fn log_is_not_tracked() {
        assert!(!is_breaker_tracked("log"));
    }

    #[test]
    fn sleep_is_not_tracked() {
        assert!(!is_breaker_tracked("sleep"));
    }

    #[test]
    fn fail_is_not_tracked() {
        assert!(!is_breaker_tracked("fail"));
    }

    #[test]
    fn http_handler_is_tracked() {
        assert!(is_breaker_tracked("http.get"));
    }

    #[test]
    fn llm_handler_is_tracked() {
        assert!(is_breaker_tracked("openai.chat"));
    }

    #[test]
    fn emit_event_is_not_tracked() {
        assert!(!is_breaker_tracked("emit_event"));
    }

    #[test]
    fn send_signal_is_not_tracked() {
        assert!(!is_breaker_tracked("send_signal"));
    }

    #[test]
    fn query_instance_is_not_tracked() {
        assert!(!is_breaker_tracked("query_instance"));
    }

    #[test]
    fn human_review_is_not_tracked() {
        assert!(!is_breaker_tracked("human_review"));
    }

    #[test]
    fn self_modify_is_not_tracked() {
        assert!(!is_breaker_tracked("self_modify"));
    }

    #[test]
    fn zero_threshold_trips_on_first_failure() {
        // Edge case: a threshold of 0 means "no tolerance" — the very first
        // failure must open the circuit immediately.
        let cb = CircuitBreakerRegistry::new(0, 30);
        let t = tid("t");
        cb.record_failure(&t, "h");
        assert!(cb.check(&t, "h").is_err());
        assert_eq!(cb.get(&t, "h").unwrap().state, BreakerState::Open);
    }

    #[test]
    fn zero_cooldown_transitions_straight_to_half_open_on_next_check() {
        let cb = CircuitBreakerRegistry::new(1, 0);
        let t = tid("t");
        cb.record_failure(&t, "h");
        // Cooldown is 0s, so the very next check should immediately probe.
        assert!(cb.check(&t, "h").is_ok());
        assert_eq!(cb.get(&t, "h").unwrap().state, BreakerState::HalfOpen);
    }

    #[test]
    fn half_open_failure_reopens_circuit() {
        // A failure while HalfOpen (probe fails) must re-open the breaker,
        // not leave it stuck HalfOpen or silently close it. (Cooldown is 0
        // here, so a *subsequent* check immediately re-probes to HalfOpen
        // again — that's a separate, already-covered semantic; this test
        // only asserts the failure-while-HalfOpen transition itself.)
        let cb = CircuitBreakerRegistry::new(1, 0);
        let t = tid("t");
        cb.record_failure(&t, "h");
        cb.check(&t, "h").unwrap();
        assert_eq!(cb.get(&t, "h").unwrap().state, BreakerState::HalfOpen);
        cb.record_failure(&t, "h");
        assert_eq!(cb.get(&t, "h").unwrap().state, BreakerState::Open);
        assert_eq!(cb.get(&t, "h").unwrap().failure_count, 2);
    }

    #[test]
    fn empty_handler_and_tenant_names_do_not_panic() {
        // Boundary: empty strings are valid (if unusual) keys — must not
        // panic or collide with a "real" empty default state.
        let cb = CircuitBreakerRegistry::new(1, 30);
        let t = tid("");
        cb.record_failure(&t, "");
        assert!(cb.check(&t, "").is_err());
        assert!(cb.check(&tid("other"), "").is_ok());
    }

    #[test]
    fn concurrent_record_failure_never_exceeds_or_undercounts_threshold() {
        // Concurrency edge case: many threads racing record_failure on the
        // same (tenant, handler) key must not lose updates (DashMap entry
        // API should serialize the read-modify-write) or panic.
        use std::sync::Arc;
        use std::thread;

        let cb = Arc::new(CircuitBreakerRegistry::new(1_000_000, 30));
        let t = tid("concurrent");
        let mut handles = Vec::new();
        for _ in 0..50 {
            let cb = Arc::clone(&cb);
            let t = t.clone();
            handles.push(thread::spawn(move || {
                for _ in 0..20 {
                    cb.record_failure(&t, "h");
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let state = cb.get(&t, "h").unwrap();
        assert_eq!(
            state.failure_count, 1000,
            "no failure increments lost under concurrent access"
        );
        assert_eq!(
            state.state,
            BreakerState::Closed,
            "threshold (1_000_000) never reached"
        );
    }

    #[test]
    fn is_breaker_tracked_empty_handler_name_is_tracked() {
        // Boundary: an empty handler name isn't in the exclusion list, so it
        // must default to tracked (fail-safe: unknown handlers get breaker
        // protection rather than silently bypassing it).
        assert!(is_breaker_tracked(""));
    }
}
