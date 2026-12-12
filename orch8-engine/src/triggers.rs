//! Trigger processor: watches for enabled trigger definitions and spawns
//! listeners (NATS subscriptions, file watchers, and the message sources in
//! [`crate::trigger_sources`]) that create instances on events.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::RwLock;
use tokio::task::JoinSet;
use tokio::time::{interval, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use orch8_storage::StorageBackend;
use orch8_types::context::ExecutionContext;
use orch8_types::ids::{InstanceId, Namespace, TenantId};
use orch8_types::instance::{InstanceState, Priority, TaskInstance};
use orch8_types::trigger::{TriggerDef, TriggerType};

/// The running listener and the definition fields it uses for delivery.
struct ActiveListener {
    /// Unique per spawned listener task, used to deregister its own entry.
    id: uuid::Uuid,
    cancel: CancellationToken,
    trigger_type: TriggerType,
    config: serde_json::Value,
    tenant_id: TenantId,
    namespace: String,
    sequence_name: String,
    version: Option<i32>,
    created_at: chrono::DateTime<chrono::Utc>,
    /// When this listener task was spawned (to tell a crash loop from a
    /// listener that ran healthily for a while before exiting).
    started: std::time::Instant,
}

impl ActiveListener {
    fn new(id: uuid::Uuid, cancel: CancellationToken, trigger: &TriggerDef) -> Self {
        Self {
            id,
            cancel,
            trigger_type: trigger.trigger_type.clone(),
            config: trigger.config.clone(),
            tenant_id: trigger.tenant_id.clone(),
            namespace: trigger.namespace.clone(),
            sequence_name: trigger.sequence_name.clone(),
            version: trigger.version,
            created_at: trigger.created_at,
            started: std::time::Instant::now(),
        }
    }

    fn matches(&self, trigger: &TriggerDef) -> bool {
        self.trigger_type == trigger.trigger_type
            && self.config == trigger.config
            && self.tenant_id == trigger.tenant_id
            && self.namespace == trigger.namespace
            && self.sequence_name == trigger.sequence_name
            && self.version == trigger.version
            && self.created_at == trigger.created_at
    }
}

/// Crash-loop bookkeeping for a slug whose listener keeps exiting on its own.
struct RestartState {
    /// Consecutive self-exits; reset after a healthy run.
    count: u32,
    /// `sync_triggers` will not respawn the listener before this instant.
    next_allowed: std::time::Instant,
}

/// A listener that stayed up this long before exiting counts as healthy.
const LISTENER_HEALTHY_RUN: std::time::Duration = std::time::Duration::from_secs(300);
const LISTENER_RESTART_BASE: std::time::Duration = std::time::Duration::from_secs(30);
const LISTENER_RESTART_MAX: std::time::Duration = std::time::Duration::from_secs(600);

/// Delay before respawning a listener that has self-exited `count`
/// consecutive times: none for the first exit (sync cadence applies), then
/// 30 s doubling to a 10 min cap, +-20% jitter.
fn listener_restart_delay(count: u32) -> std::time::Duration {
    if count <= 1 {
        return std::time::Duration::ZERO;
    }
    let exp = (count - 2).min(10);
    LISTENER_RESTART_BASE
        .saturating_mul(1u32 << exp)
        .min(LISTENER_RESTART_MAX)
        .mul_f64(rand::RngExt::random_range(&mut rand::rng(), 0.8..1.2))
}

/// Tracks active trigger listeners so we can start/stop them as definitions change.
#[derive(Default)]
struct ActiveTriggers {
    /// Map of slug -> the listener currently running for it.
    listeners: HashMap<String, ActiveListener>,
    /// Crash-loop backoff per slug (listeners that exit on their own).
    restarts: HashMap<String, RestartState>,
}

/// Run the trigger processor loop. Periodically syncs trigger definitions from DB
/// and starts/stops listeners as needed.
pub async fn run_trigger_loop(
    storage: Arc<dyn StorageBackend>,
    poll_interval: std::time::Duration,
    cancel: CancellationToken,
) {
    let active = Arc::new(RwLock::new(ActiveTriggers::default()));

    let mut ticker = interval(poll_interval);
    let mut listener_tasks = JoinSet::new();
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    info!(
        poll_secs = poll_interval.as_secs(),
        "starting trigger processor loop"
    );

    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                info!("trigger processor loop cancelled");
                stop_listener_tasks(&active, &mut listener_tasks).await;
                return;
            }
            result = listener_tasks.join_next(), if !listener_tasks.is_empty() => {
                if let Some(Err(error)) = result {
                    error!(%error, "trigger listener task failed");
                }
            }
            _ = ticker.tick() => {
                if let Err(e) = sync_triggers(
                    &storage,
                    &active,
                    &cancel,
                    &mut listener_tasks,
                ).await {
                    error!(error = %e, "trigger sync failed");
                }
            }
        }
    }
}

/// Spawn a trigger listener that deregisters its own entry when it exits.
fn spawn_deregistering_listener<F>(
    listener_tasks: &mut JoinSet<()>,
    active: Arc<RwLock<ActiveTriggers>>,
    slug: String,
    listener_id: uuid::Uuid,
    kind: &'static str,
    run: F,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    listener_tasks.spawn(async move {
        // Run the body on its own task so a panic surfaces as a JoinError
        // here instead of unwinding past the deregistration (T1-GAP-125):
        // a slug left in `active` is never respawned by `sync_triggers`.
        // The guard aborts the body if this task is itself aborted
        // (shutdown), so it never outlives its supervisor.
        struct AbortOnDrop(tokio::task::JoinHandle<()>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let mut body = AbortOnDrop(tokio::spawn(run));
        if let Err(error) = (&mut body.0).await
            && error.is_panic()
        {
            error!(slug, listener = kind, %error, "trigger listener panicked");
        }
        let mut active = active.write().await;
        if active
            .listeners
            .get(&slug)
            .is_some_and(|l| l.id == listener_id)
        {
            info!(
                slug,
                listener = kind,
                "trigger listener exited, deregistering"
            );
            let Some(listener) = active.listeners.remove(&slug) else {
                return;
            };
            if listener.cancel.is_cancelled() {
                return;
            }
            let now = std::time::Instant::now();
            let state = active.restarts.entry(slug.clone()).or_insert(RestartState {
                count: 0,
                next_allowed: now,
            });
            if listener.started.elapsed() >= LISTENER_HEALTHY_RUN {
                state.count = 0;
            }
            state.count = state.count.saturating_add(1);
            let delay = listener_restart_delay(state.count);
            state.next_allowed = now + delay;
            crate::metrics::inc_with(
                crate::metrics::TRIGGER_LISTENER_RESTARTS,
                &[("listener", kind)],
            );
            if !delay.is_zero() {
                warn!(
                    slug,
                    listener = kind,
                    consecutive_exits = state.count,
                    retry_in_secs = delay.as_secs(),
                    "trigger listener keeps exiting; backing off before respawn"
                );
            }
        }
    });
}

async fn stop_listener_tasks(
    active: &Arc<RwLock<ActiveTriggers>>,
    listener_tasks: &mut JoinSet<()>,
) {
    {
        let active = active.read().await;
        for (slug, listener) in &active.listeners {
            debug!(slug, "cancelling trigger listener");
            listener.cancel.cancel();
        }
    }

    let drained = timeout(std::time::Duration::from_secs(10), async {
        while let Some(result) = listener_tasks.join_next().await {
            if let Err(error) = result {
                error!(%error, "trigger listener task failed during shutdown");
            }
        }
    })
    .await;
    if drained.is_err() {
        warn!("trigger listeners did not stop within 10 seconds; aborting them");
        listener_tasks.abort_all();
        while listener_tasks.join_next().await.is_some() {}
    }
}

// The start/stop reconciliation is one cohesive pass over the desired set;
// splitting it would scatter the listener-registration invariant.
#[allow(clippy::too_many_lines)]
async fn sync_triggers(
    storage: &Arc<dyn StorageBackend>,
    active: &Arc<RwLock<ActiveTriggers>>,
    parent_cancel: &CancellationToken,
    listener_tasks: &mut JoinSet<()>,
) -> Result<(), orch8_types::error::StorageError> {
    let triggers = storage.list_all_triggers(None).await?;

    {
        // Cloned BEFORE the write guard shadows the `active` parameter — the
        // spawned listener tasks need the Arc to deregister themselves.
        let active_shared = Arc::clone(active);
        let mut active = active.write().await;

        // Build set of slugs that should be active. `Webhook` and `Event` triggers
        // are fired synchronously via HTTP routes, not by background listeners —
        // exclude them here so we don't warn about "unsupported trigger type".
        let desired: HashMap<String, &TriggerDef> = triggers
            .iter()
            .filter(|t| {
                t.enabled && !matches!(t.trigger_type, TriggerType::Webhook | TriggerType::Event)
            })
            .map(|t| (t.slug.clone(), t))
            .collect();

        // Stop listeners for removed, disabled, or changed definitions.
        // Listener bodies retain the delivery target they were started with.
        let to_remove: Vec<String> = active
            .listeners
            .iter()
            .filter(|(slug, existing)| {
                !existing.cancel.is_cancelled()
                    && desired
                        .get(*slug)
                        .is_none_or(|trigger| !existing.matches(trigger))
            })
            .map(|(slug, _)| slug.clone())
            .collect();
        for slug in to_remove {
            if let Some(listener) = active.listeners.get(&slug) {
                info!(slug, "stopping trigger listener");
                listener.cancel.cancel();
            }
            // Keep the entry until the task exits so the replacement cannot
            // consume from the same source while the old listener drains.
            active.restarts.remove(&slug);
        }
        active.restarts.retain(|slug, _| desired.contains_key(slug));

        // Start listeners for new or just-restarted triggers.
        for (slug, trigger) in &desired {
            if active.listeners.contains_key(slug) {
                continue;
            }
            if active
                .restarts
                .get(slug)
                .is_some_and(|r| r.next_allowed > std::time::Instant::now())
            {
                debug!(slug, "trigger listener restart backing off");
                continue;
            }

            let child_cancel = parent_cancel.child_token();
            let listener_id = uuid::Uuid::now_v7();
            active.listeners.insert(
                slug.clone(),
                ActiveListener::new(listener_id, child_cancel.clone(), trigger),
            );

            // Every spawned listener deregisters itself on exit: a listener
            // that fails at startup (NATS broker down, watch path missing)
            // must not linger in `active.listeners` — subsequent syncs would
            // see the slug as active and never restart it, leaving the
            // trigger silently dead until its config is edited.
            macro_rules! spawn_listener {
                ($run:expr, $kind:literal) => {{
                    spawn_deregistering_listener(
                        listener_tasks,
                        Arc::clone(&active_shared),
                        slug.clone(),
                        listener_id,
                        $kind,
                        $run,
                    );
                }};
            }

            match trigger.trigger_type {
                #[cfg(feature = "nats")]
                TriggerType::Nats => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        async move {
                            if let Err(e) = run_nats_listener(storage, trigger, cancel).await {
                                error!(error = %e, "NATS trigger listener failed");
                            }
                        },
                        "nats"
                    );
                }
                #[cfg(feature = "file-watch")]
                TriggerType::FileWatch => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        async move {
                            if let Err(e) = run_file_watch_listener(storage, trigger, cancel).await
                            {
                                error!(error = %e, "file watch trigger listener failed");
                            }
                        },
                        "file-watch"
                    );
                }
                TriggerType::ActivepiecesPoll => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        crate::ap_poll::run_ap_poll_listener(storage, trigger, cancel),
                        "activepieces-poll"
                    );
                }
                #[cfg(feature = "kafka")]
                TriggerType::Kafka => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        async move {
                            if let Err(e) =
                                crate::trigger_sources::kafka::run(storage, trigger, cancel).await
                            {
                                error!(error = %e, "kafka trigger listener failed");
                            }
                        },
                        "kafka"
                    );
                }
                #[cfg(feature = "sqs")]
                TriggerType::Sqs => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        async move {
                            if let Err(e) =
                                crate::trigger_sources::sqs::run(storage, trigger, cancel).await
                            {
                                error!(error = %e, "sqs trigger listener failed");
                            }
                        },
                        "sqs"
                    );
                }
                #[cfg(feature = "pubsub")]
                TriggerType::PubSub => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        async move {
                            if let Err(e) =
                                crate::trigger_sources::pubsub::run(storage, trigger, cancel).await
                            {
                                error!(error = %e, "pubsub trigger listener failed");
                            }
                        },
                        "pubsub"
                    );
                }
                #[cfg(feature = "redis-streams")]
                TriggerType::RedisStreams => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        async move {
                            if let Err(e) =
                                crate::trigger_sources::redis_streams::run(storage, trigger, cancel)
                                    .await
                            {
                                error!(error = %e, "redis streams trigger listener failed");
                            }
                        },
                        "redis-streams"
                    );
                }
                #[cfg(feature = "postgres-rows")]
                TriggerType::PostgresRows => {
                    let storage = Arc::clone(storage);
                    let trigger = (*trigger).clone();
                    let cancel = child_cancel;
                    spawn_listener!(
                        async move {
                            if let Err(e) =
                                crate::trigger_sources::pg_rows::run(storage, trigger, cancel).await
                            {
                                error!(error = %e, "postgres_rows trigger listener failed");
                            }
                        },
                        "postgres-rows"
                    );
                }
                _ => {
                    if crate::trigger_sources::is_compiled_in(&trigger.trigger_type) {
                        warn!(
                            slug,
                            trigger_type = %trigger.trigger_type,
                            "unsupported trigger type, skipping"
                        );
                    } else {
                        warn!(
                            slug,
                            trigger_type = %trigger.trigger_type,
                            "trigger type not compiled into this build (enable its engine cargo feature), skipping"
                        );
                    }
                    active.listeners.remove(slug);
                }
            }
        }
    }

    Ok(())
}

/// Build an in-memory `TaskInstance` for a trigger firing. Pure function — no
/// storage mutation. The caller is responsible for persisting it (either via
/// `storage.create_instance` or, for dedupe paths, via
/// `storage.create_instance_with_dedupe`).
///
/// Factored out of [`create_trigger_instance`] so `emit_event` can build the
/// instance, then pass it to `StorageBackend::create_instance_with_dedupe` in
/// a single transaction — see architectural finding #2 (close the dedupe
/// orphan window).
#[allow(clippy::needless_pass_by_value)] // `data` and `event_meta` are moved into the returned instance via json!/struct field init — taking by value matches `create_trigger_instance`'s signature.
pub(crate) fn build_trigger_instance(
    trigger: &TriggerDef,
    sequence_id: orch8_types::ids::SequenceId,
    data: serde_json::Value,
    event_meta: serde_json::Value,
    id: Option<InstanceId>,
) -> TaskInstance {
    let now = chrono::Utc::now();
    TaskInstance {
        claimed_at: None,
        sub_tenant: None,
        id: id.unwrap_or_default(),
        sequence_id,
        tenant_id: trigger.tenant_id.clone(),
        namespace: Namespace::new(trigger.namespace.clone()),
        state: InstanceState::Scheduled,
        next_fire_at: Some(now),
        priority: Priority::Normal,
        timezone: String::new(),
        metadata: serde_json::json!({
            "_trigger": trigger.slug,
            "_trigger_type": trigger.trigger_type,
            "_trigger_event": event_meta,
        }),
        context: ExecutionContext {
            data,
            ..Default::default()
        },
        concurrency_key: None,
        max_concurrency: None,
        idempotency_key: None,
        session_id: None,
        parent_instance_id: None,
        budget: None,
        created_at: now,
        updated_at: now,
    }
}

/// Resolve a trigger's sequence by `(tenant, namespace, name, version)`,
/// returning the `SequenceDefinition` or a `NotFound` error. Extracted so
/// `emit_event` can look up the sequence independently of persistence.
pub(crate) async fn resolve_trigger_sequence(
    storage: &dyn StorageBackend,
    trigger: &TriggerDef,
) -> Result<orch8_types::sequence::SequenceDefinition, crate::error::EngineError> {
    storage
        .get_sequence_by_name(
            &trigger.tenant_id,
            &Namespace::new(trigger.namespace.clone()),
            &trigger.sequence_name,
            trigger.version,
        )
        .await?
        .ok_or_else(|| {
            crate::error::EngineError::NotFound(format!(
                "sequence '{}' for trigger '{}'",
                trigger.sequence_name, trigger.slug
            ))
        })
}

/// Create an instance from a trigger event.
///
/// Resolves the sequence by name, builds a `TaskInstance` with trigger metadata,
/// and persists it. Used by both the trigger processor and the HTTP fire endpoint.
pub async fn create_trigger_instance(
    storage: &dyn StorageBackend,
    trigger: &TriggerDef,
    data: serde_json::Value,
    event_meta: serde_json::Value,
    id: Option<InstanceId>,
) -> Result<InstanceId, crate::error::EngineError> {
    let sequence = resolve_trigger_sequence(storage, trigger).await?;
    let instance = build_trigger_instance(trigger, sequence.id, data, event_meta, id);
    storage.create_instance(&instance).await?;
    crate::scheduler_wake::notify_borrowed(storage);
    info!(
        instance_id = %instance.id,
        trigger = %trigger.slug,
        "trigger created instance"
    );
    Ok(instance.id)
}

/// [`create_trigger_instance`] with a caller-supplied, deterministic
/// idempotency key (tenant-scoped unique in storage). Returns `Ok(None)`
/// when an instance with that key already exists — a re-delivered event
/// (poll batch retried after a mid-batch failure, or polled by a second
/// node) is then a no-op instead of a duplicate run.
pub(crate) async fn create_trigger_instance_idempotent(
    storage: &dyn StorageBackend,
    trigger: &TriggerDef,
    data: serde_json::Value,
    event_meta: serde_json::Value,
    idempotency_key: String,
) -> Result<Option<InstanceId>, crate::error::EngineError> {
    let sequence = resolve_trigger_sequence(storage, trigger).await?;
    let mut instance = build_trigger_instance(trigger, sequence.id, data, event_meta, None);
    instance.idempotency_key = Some(idempotency_key);
    match storage.create_instance(&instance).await {
        Ok(()) => {
            crate::scheduler_wake::notify_borrowed(storage);
            info!(
                instance_id = %instance.id,
                trigger = %trigger.slug,
                "trigger created instance"
            );
            Ok(Some(instance.id))
        }
        Err(orch8_types::error::StorageError::Conflict(_)) => {
            debug!(
                trigger = %trigger.slug,
                "trigger event already delivered (idempotency key exists), skipping"
            );
            Ok(None)
        }
        Err(e) => Err(e.into()),
    }
}

/// Attempts at creating the instance for one push-style trigger event.
const PUSH_EVENT_ATTEMPTS: u32 = 6;

/// Create the instance for a push-style trigger event (core NATS, file
/// watch), which has no broker-side redelivery: retry transient storage
/// errors (failover, pool timeout) with back-off, about 8 s in total,
/// before dropping it. A fixed instance id makes a retry after an ambiguous
/// insert a conflict instead of a duplicate. Returns whether the instance
/// exists.
#[cfg_attr(not(any(feature = "nats", feature = "file-watch")), allow(dead_code))]
async fn create_push_event_instance(
    storage: &dyn StorageBackend,
    trigger: &TriggerDef,
    data: serde_json::Value,
    meta: serde_json::Value,
    cancel: &CancellationToken,
) -> bool {
    let id = InstanceId::new();
    let mut backoff = std::time::Duration::from_millis(250);
    for attempt in 1..=PUSH_EVENT_ATTEMPTS {
        match create_trigger_instance(storage, trigger, data.clone(), meta.clone(), Some(id)).await
        {
            Ok(_) => return true,
            Err(crate::error::EngineError::Storage(
                orch8_types::error::StorageError::Conflict(_),
            )) if attempt > 1 => return true,
            Err(e) if e.is_transient_storage() && attempt < PUSH_EVENT_ATTEMPTS => {
                warn!(slug = %trigger.slug, attempt, error = %e,
                    "transient error creating a trigger instance; retrying");
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(backoff) => {}
                }
                backoff = backoff.saturating_mul(2);
            }
            Err(e) => {
                error!(slug = %trigger.slug, error = %e,
                    "failed to create an instance from a trigger event; event dropped");
                break;
            }
        }
    }
    crate::metrics::inc(crate::metrics::TRIGGER_EVENTS_DROPPED);
    false
}

// ─── NATS Trigger ────────────────────────────────────────────────────────────

#[cfg(feature = "nats")]
async fn run_nats_listener(
    storage: Arc<dyn StorageBackend>,
    trigger: TriggerDef,
    cancel: CancellationToken,
) -> Result<(), crate::error::EngineError> {
    use tokio_stream::StreamExt;

    let url = trigger
        .config
        .get("url")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("nats://localhost:4222");
    let subject = trigger
        .config
        .get("subject")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            crate::error::EngineError::InvalidConfig(
                "NATS trigger requires 'subject' in config".into(),
            )
        })?
        .to_string();

    info!(
        slug = %trigger.slug,
        url,
        subject,
        "connecting NATS trigger listener"
    );

    let client = async_nats::connect(url).await.map_err(|e| {
        crate::error::EngineError::InvalidConfig(format!("NATS connect failed: {e}"))
    })?;

    // Queue-group subscription: every engine node runs this listener, and a
    // plain `subscribe` delivered each message to ALL of them — one instance
    // per node per message. NATS load-balances a queue group, so exactly one
    // subscribed node receives each message.
    let queue_group = format!("orch8-trigger-{}", trigger.slug);
    let mut subscriber = client
        .queue_subscribe(subject.clone(), queue_group)
        .await
        .map_err(|e| {
            crate::error::EngineError::InvalidConfig(format!("NATS subscribe failed: {e}"))
        })?;

    info!(
        slug = %trigger.slug,
        subject,
        "NATS trigger listener active"
    );

    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                info!(slug = %trigger.slug, "NATS trigger listener shutting down");
                let _ = subscriber.unsubscribe().await;
                return Ok(());
            }
            msg = subscriber.next() => {
                if let Some(msg) = msg {
                    let data: serde_json::Value = serde_json::from_slice(&msg.payload)
                        .unwrap_or_else(|_| {
                            serde_json::Value::String(
                                String::from_utf8_lossy(&msg.payload).into_owned(),
                            )
                        });
                    let reply_str = msg.reply.as_ref().map(ToString::to_string);
                    let meta = serde_json::json!({
                        "subject": msg.subject.as_str(),
                        "reply": reply_str,
                    });
                    // Core NATS is at-most-once: there is no redelivery, so
                    // a storage blip is retried here before the event is lost.
                    create_push_event_instance(&*storage, &trigger, data, meta, &cancel).await;
                } else {
                    warn!(slug = %trigger.slug, "NATS subscription ended");
                    return Ok(());
                }
            }
        }
    }
}

// ─── File Watch Trigger ──────────────────────────────────────────────────────

#[cfg(feature = "file-watch")]
async fn run_file_watch_listener(
    storage: Arc<dyn StorageBackend>,
    trigger: TriggerDef,
    cancel: CancellationToken,
) -> Result<(), crate::error::EngineError> {
    use notify::{RecommendedWatcher, RecursiveMode, Watcher};
    use std::path::PathBuf;

    let path = trigger
        .config
        .get("path")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            crate::error::EngineError::InvalidConfig(
                "file_watch trigger requires 'path' in config".into(),
            )
        })?
        .to_string();

    let recursive = trigger
        .config
        .get("recursive")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);

    let mode = if recursive {
        RecursiveMode::Recursive
    } else {
        RecursiveMode::NonRecursive
    };

    info!(
        slug = %trigger.slug,
        path,
        recursive,
        "starting file watch trigger"
    );

    let (tx, mut rx) = tokio::sync::mpsc::channel(64);

    let watcher_slug = trigger.slug.clone();
    let mut watcher: RecommendedWatcher =
        notify::recommended_watcher(move |res: Result<notify::Event, notify::Error>| {
            // This closure runs on the notify backend thread (not a tokio
            // worker), so we surface problems via tracing rather than try to
            // return an error. Silent drops of either the watch error *or*
            // the forward-to-channel result would mean events vanish without
            // anyone noticing — e.g. permission revoked, filesystem
            // unmounted, or the scheduler-side receiver already dropped.
            match res {
                Ok(event) => {
                    if let Err(e) = tx.blocking_send(event) {
                        warn!(
                            slug = %watcher_slug,
                            error = %e,
                            "file watch event dropped: receiver unavailable or channel full"
                        );
                    }
                }
                Err(e) => {
                    error!(
                        slug = %watcher_slug,
                        error = %e,
                        "file watch backend reported error"
                    );
                }
            }
        })
        .map_err(|e| {
            crate::error::EngineError::InvalidConfig(format!("file watcher init failed: {e}"))
        })?;

    watcher.watch(&PathBuf::from(&path), mode).map_err(|e| {
        crate::error::EngineError::InvalidConfig(format!("file watch start failed: {e}"))
    })?;

    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                info!(slug = %trigger.slug, "file watch trigger shutting down");
                return Ok(());
            }
            event = rx.recv() => {
                if let Some(event) = event {
                    // Only fire on create/modify events.
                    if !matches!(
                        event.kind,
                        notify::EventKind::Create(_) | notify::EventKind::Modify(_)
                    ) {
                        continue;
                    }

                    let paths: Vec<String> = event
                        .paths
                        .iter()
                        .map(|p| p.to_string_lossy().into_owned())
                        .collect();

                    let data = serde_json::json!({
                        "paths": paths,
                        "kind": format!("{:?}", event.kind),
                    });
                    let meta = serde_json::json!({
                        "watched_path": path,
                        "event_kind": format!("{:?}", event.kind),
                    });

                    create_push_event_instance(&*storage, &trigger, data, meta, &cancel).await;
                } else {
                    warn!(slug = %trigger.slug, "file watch channel closed");
                    return Ok(());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch8_storage::{AdminStore, InstanceStore, SequenceStore, sqlite::SqliteStorage};
    use orch8_types::ids::SequenceId;
    use orch8_types::sequence::{SequenceDefinition, SequenceStatus};

    /// T1-GAP-125: a listener whose body panics must still deregister, or
    /// its slug stays "active" and `sync_triggers` never respawns it.
    #[tokio::test]
    async fn panicking_listener_deregisters_so_the_next_sync_respawns_it() {
        let listener_id = uuid::Uuid::now_v7();
        let active = Arc::new(RwLock::new(ActiveTriggers {
            listeners: HashMap::from([(
                "slug-a".to_string(),
                ActiveListener::new(
                    listener_id,
                    CancellationToken::new(),
                    &mk_trigger("slug-a", "seq", TriggerType::ActivepiecesPoll),
                ),
            )]),
            ..ActiveTriggers::default()
        }));
        let mut tasks = JoinSet::new();

        spawn_deregistering_listener(
            &mut tasks,
            Arc::clone(&active),
            "slug-a".into(),
            listener_id,
            "test",
            async { panic!("listener body panicked") },
        );
        while tasks.join_next().await.is_some() {}

        assert!(active.read().await.listeners.is_empty());
        // D-10: the crash is counted and the respawn backoff recorded.
        let guard = active.read().await;
        assert_eq!(guard.restarts["slug-a"].count, 1);
    }

    #[tokio::test]
    async fn repeated_panics_back_off_healthy_exit_resets_and_shutdown_clears() {
        let active = Arc::new(RwLock::new(ActiveTriggers::default()));
        let mut tasks = JoinSet::new();
        for expected in 1..=5 {
            let id = uuid::Uuid::now_v7();
            active.write().await.listeners.insert(
                "crash-loop".into(),
                ActiveListener::new(
                    id,
                    CancellationToken::new(),
                    &mk_trigger("crash-loop", "seq", TriggerType::ActivepiecesPoll),
                ),
            );
            spawn_deregistering_listener(
                &mut tasks,
                Arc::clone(&active),
                "crash-loop".into(),
                id,
                "test",
                async { panic!("repeated crash") },
            );
            while tasks.join_next().await.is_some() {}
            let guard = active.read().await;
            assert_eq!(guard.restarts["crash-loop"].count, expected);
            if expected > 1 {
                assert!(guard.restarts["crash-loop"].next_allowed > std::time::Instant::now());
            }
        }
        let id = uuid::Uuid::now_v7();
        let mut healthy = ActiveListener::new(
            id,
            CancellationToken::new(),
            &mk_trigger("crash-loop", "seq", TriggerType::ActivepiecesPoll),
        );
        healthy.started = std::time::Instant::now()
            .checked_sub(LISTENER_HEALTHY_RUN)
            .unwrap();
        active
            .write()
            .await
            .listeners
            .insert("crash-loop".into(), healthy);
        spawn_deregistering_listener(
            &mut tasks,
            Arc::clone(&active),
            "crash-loop".into(),
            id,
            "test",
            async {},
        );
        while tasks.join_next().await.is_some() {}
        assert_eq!(active.read().await.restarts["crash-loop"].count, 1);
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            stop_listener_tasks(&active, &mut tasks),
        )
        .await
        .unwrap();
        assert!(active.read().await.listeners.is_empty());
    }

    #[tokio::test]
    async fn retired_listener_cannot_deregister_a_replacement() {
        let active = Arc::new(RwLock::new(ActiveTriggers::default()));
        let retired = uuid::Uuid::now_v7();
        let replacement = uuid::Uuid::now_v7();
        active.write().await.listeners.insert(
            "replaced".into(),
            ActiveListener::new(
                replacement,
                CancellationToken::new(),
                &mk_trigger("replaced", "seq", TriggerType::ActivepiecesPoll),
            ),
        );
        let mut tasks = JoinSet::new();
        spawn_deregistering_listener(
            &mut tasks,
            Arc::clone(&active),
            "replaced".into(),
            retired,
            "test",
            async {},
        );
        while tasks.join_next().await.is_some() {}
        assert_eq!(active.read().await.listeners["replaced"].id, replacement);
        assert!(active.read().await.restarts.is_empty());
    }

    /// D-10: the respawn delay grows with consecutive exits and is capped.
    #[test]
    fn listener_restart_delay_grows_and_is_capped() {
        assert!(listener_restart_delay(1).is_zero());
        let d2 = listener_restart_delay(2);
        assert!(
            d2 >= std::time::Duration::from_secs(24) && d2 <= std::time::Duration::from_secs(36)
        );
        assert!(listener_restart_delay(4) > d2);
        assert!(
            listener_restart_delay(100)
                <= LISTENER_RESTART_MAX.mul_f64(1.2) + std::time::Duration::from_millis(1)
        );
    }

    /// D-10: a slug inside its restart backoff window is not respawned by
    /// the periodic sync.
    #[tokio::test]
    async fn sync_does_not_respawn_a_listener_inside_its_backoff_window() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let mut trigger = mk_trigger("t-backoff", "seq", TriggerType::ActivepiecesPoll);
        trigger.config = serde_json::json!({"poll_url": "https://a.example.com"});
        storage.create_trigger(&trigger).await.unwrap();
        let active = Arc::new(RwLock::new(ActiveTriggers::default()));
        active.write().await.restarts.insert(
            "t-backoff".into(),
            RestartState {
                count: 5,
                next_allowed: std::time::Instant::now() + std::time::Duration::from_secs(300),
            },
        );
        let cancel = CancellationToken::new();
        let mut listener_tasks = JoinSet::new();

        sync_triggers(&storage, &active, &cancel, &mut listener_tasks)
            .await
            .unwrap();

        assert!(
            active.read().await.listeners.is_empty(),
            "still backing off"
        );
        assert!(listener_tasks.is_empty());
        active
            .write()
            .await
            .restarts
            .get_mut("t-backoff")
            .unwrap()
            .next_allowed = std::time::Instant::now();
        sync_triggers(&storage, &active, &cancel, &mut listener_tasks)
            .await
            .unwrap();
        assert!(active.read().await.listeners.contains_key("t-backoff"));
        cancel.cancel();
        listener_tasks.abort_all();
    }

    #[tokio::test]
    async fn sync_replaces_a_listener_when_only_its_target_changes() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let mut trigger = mk_trigger("target-change", "seq", TriggerType::ActivepiecesPoll);
        storage.create_trigger(&trigger).await.unwrap();
        let cancel = CancellationToken::new();
        let original_token = cancel.child_token();
        let original_id = uuid::Uuid::now_v7();
        let active = Arc::new(RwLock::new(ActiveTriggers {
            listeners: HashMap::from([(
                trigger.slug.clone(),
                ActiveListener::new(original_id, original_token.clone(), &trigger),
            )]),
            ..ActiveTriggers::default()
        }));
        let mut tasks = JoinSet::new();

        let (allow_drain, draining) = tokio::sync::oneshot::channel();
        let listener_token = original_token.clone();
        spawn_deregistering_listener(
            &mut tasks,
            Arc::clone(&active),
            trigger.slug.clone(),
            original_id,
            "test",
            async move {
                listener_token.cancelled().await;
                draining.await.unwrap();
            },
        );

        // An update that leaves the delivery fields unchanged keeps the listener.
        storage.update_trigger(&trigger).await.unwrap();
        sync_triggers(&storage, &active, &cancel, &mut tasks)
            .await
            .unwrap();
        assert!(!original_token.is_cancelled());
        assert_eq!(active.read().await.listeners[&trigger.slug].id, original_id);

        trigger.version = Some(2);
        storage.update_trigger(&trigger).await.unwrap();
        sync_triggers(&storage, &active, &cancel, &mut tasks)
            .await
            .unwrap();
        assert!(original_token.is_cancelled());
        sync_triggers(&storage, &active, &cancel, &mut tasks)
            .await
            .unwrap();
        assert_eq!(active.read().await.listeners[&trigger.slug].id, original_id);
        assert_eq!(tasks.len(), 1);
        allow_drain.send(()).unwrap();
        tasks.join_next().await.unwrap().unwrap();
        assert!(active.read().await.restarts.is_empty());
        sync_triggers(&storage, &active, &cancel, &mut tasks)
            .await
            .unwrap();
        {
            let current = active.read().await;
            let replacement = &current.listeners[&trigger.slug];
            assert_ne!(replacement.id, original_id);
            assert!(replacement.matches(&trigger));
        }

        cancel.cancel();
        stop_listener_tasks(&active, &mut tasks).await;
    }

    fn mk_trigger(slug: &str, seq_name: &str, tt: TriggerType) -> TriggerDef {
        let now = chrono::Utc::now();
        TriggerDef {
            slug: slug.into(),
            sequence_name: seq_name.into(),
            version: None,
            tenant_id: TenantId::unchecked("t1"),
            namespace: "default".into(),
            enabled: true,
            secret: None,
            trigger_type: tt,
            config: serde_json::Value::Null,
            created_at: now,
            updated_at: now,
        }
    }

    async fn seed_sequence(storage: &SqliteStorage, name: &str) -> SequenceId {
        let id = SequenceId::new();
        let seq = SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id,
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            name: name.into(),
            version: 1,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks: vec![],
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: chrono::Utc::now(),
        };
        storage.create_sequence(&seq).await.unwrap();
        id
    }

    #[test]
    fn trigger_type_matching() {
        // Webhook triggers should be excluded from the processor (handled by HTTP API).
        let t = TriggerDef {
            slug: "test".into(),
            sequence_name: "seq".into(),
            version: None,
            tenant_id: TenantId::unchecked("t1"),
            namespace: "default".into(),
            enabled: true,
            secret: None,
            trigger_type: TriggerType::Webhook,
            config: serde_json::Value::Null,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };
        // Webhook should not be in the desired set for non-webhook processing.
        assert_eq!(t.trigger_type, TriggerType::Webhook);
    }

    #[tokio::test]
    async fn runtime_trigger_listing_is_not_bound_by_api_page_limit() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        for slug in ["first", "second", "third"] {
            let mut trigger = mk_trigger(slug, "seq", TriggerType::Event);
            trigger.enabled = false;
            storage.create_trigger(&trigger).await.unwrap();
        }

        assert_eq!(storage.list_triggers(None, 1).await.unwrap().len(), 1);
        assert_eq!(storage.list_all_triggers(None).await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn create_trigger_instance_persists_instance_with_trigger_metadata() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let seq_id = seed_sequence(&storage, "pipeline").await;

        let trigger = mk_trigger("on-push", "pipeline", TriggerType::Nats);
        let data = serde_json::json!({"branch": "main"});
        let meta = serde_json::json!({"subject": "deploy"});

        let id = create_trigger_instance(&storage, &trigger, data.clone(), meta.clone(), None)
            .await
            .unwrap();

        let stored = storage.get_instance(id).await.unwrap().unwrap();
        assert_eq!(stored.sequence_id, seq_id);
        assert_eq!(stored.state, InstanceState::Scheduled);
        assert_eq!(stored.tenant_id.as_str(), "t1");
        assert_eq!(stored.namespace.as_str(), "default");
        assert_eq!(stored.context.data, data);
        assert_eq!(stored.metadata["_trigger"], "on-push");
        assert_eq!(stored.metadata["_trigger_event"], meta);
        // _trigger_type is serialized via serde (NATS → "nats").
        assert_eq!(stored.metadata["_trigger_type"], "nats");
    }

    /// L5-16/L2-14: a push-style event survives a transient storage error
    /// for a bounded number of retries, then is dropped (and counted)
    /// instead of retrying forever; a permanent error drops it at once.
    #[tokio::test]
    async fn push_event_instance_retries_transient_errors_then_drops() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        seed_sequence(&storage, "seq").await;
        let trigger = mk_trigger("t", "seq", TriggerType::Nats);
        let cancel = CancellationToken::new();
        assert!(
            create_push_event_instance(
                &storage,
                &trigger,
                serde_json::json!({}),
                serde_json::json!({}),
                &cancel
            )
            .await
        );

        let missing = mk_trigger("t", "no-such-seq", TriggerType::Nats);
        let started = tokio::time::Instant::now();
        assert!(
            !create_push_event_instance(
                &storage,
                &missing,
                serde_json::json!({}),
                serde_json::json!({}),
                &cancel
            )
            .await
        );
        assert!(
            started.elapsed() < std::time::Duration::from_millis(200),
            "permanent: no retry"
        );

        storage.pool().close().await;
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        assert!(
            !create_push_event_instance(
                &storage,
                &trigger,
                serde_json::json!({}),
                serde_json::json!({}),
                &cancel
            )
            .await
        );
        assert!(
            started.elapsed() >= std::time::Duration::from_secs(7),
            "transient errors are retried with back-off"
        );
    }

    #[tokio::test]
    async fn create_trigger_instance_errors_when_sequence_missing() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let trigger = mk_trigger("orphan", "no-such-seq", TriggerType::Webhook);
        let err = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::Value::Null,
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, crate::error::EngineError::NotFound(_)));
    }

    #[tokio::test]
    async fn create_trigger_instance_uses_default_priority() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        seed_sequence(&storage, "seq").await;
        let trigger = mk_trigger("t", "seq", TriggerType::Event);
        let id = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::Value::Null,
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap();
        let stored = storage.get_instance(id).await.unwrap().unwrap();
        assert_eq!(stored.priority, Priority::Normal);
    }

    #[tokio::test]
    async fn create_trigger_instance_sets_next_fire_at_to_now() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        seed_sequence(&storage, "seq").await;
        let trigger = mk_trigger("t", "seq", TriggerType::Webhook);
        let before = chrono::Utc::now();
        let id = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::Value::Null,
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap();
        let after = chrono::Utc::now();
        let stored = storage.get_instance(id).await.unwrap().unwrap();
        let nfa = stored.next_fire_at.expect("next_fire_at must be set");
        assert!(
            nfa >= before && nfa <= after,
            "nfa must be within [before, after]"
        );
    }

    #[tokio::test]
    async fn create_trigger_instance_clone_independent_ids() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        seed_sequence(&storage, "seq").await;
        let trigger = mk_trigger("t", "seq", TriggerType::Webhook);
        let a = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::json!({}),
            serde_json::json!({}),
            None,
        )
        .await
        .unwrap();
        let b = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::json!({}),
            serde_json::json!({}),
            None,
        )
        .await
        .unwrap();
        assert_ne!(a, b, "each trigger firing must create a distinct instance");
    }

    #[tokio::test]
    async fn create_trigger_instance_preserves_nested_data_payload() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        seed_sequence(&storage, "seq").await;
        let trigger = mk_trigger("t", "seq", TriggerType::Webhook);
        let data = serde_json::json!({
            "deep": {"nested": {"arr": [1,2,3], "null": null, "flag": true}}
        });
        let id = create_trigger_instance(
            &storage,
            &trigger,
            data.clone(),
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap();
        let stored = storage.get_instance(id).await.unwrap().unwrap();
        assert_eq!(stored.context.data, data);
    }

    #[tokio::test]
    async fn create_trigger_instance_uses_specific_version_when_specified() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        // Seed two versions of the same sequence name.
        let v1_id = SequenceId::new();
        let v2_id = SequenceId::new();
        let now = chrono::Utc::now();
        let mk_seq = |id: SequenceId, version: i32| SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id,
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            name: "multi".into(),
            version,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks: vec![],
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: now,
        };
        storage.create_sequence(&mk_seq(v1_id, 1)).await.unwrap();
        storage.create_sequence(&mk_seq(v2_id, 2)).await.unwrap();

        let mut trigger = mk_trigger("t", "multi", TriggerType::Webhook);
        trigger.version = Some(1);
        let id = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::Value::Null,
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap();
        let stored = storage.get_instance(id).await.unwrap().unwrap();
        assert_eq!(stored.sequence_id, v1_id, "must bind to exact version 1");
    }

    #[tokio::test]
    async fn create_trigger_instance_empty_timezone_string() {
        // Trigger-fired instances have no bound timezone — assert contract.
        let storage = SqliteStorage::in_memory().await.unwrap();
        seed_sequence(&storage, "seq").await;
        let trigger = mk_trigger("t", "seq", TriggerType::Webhook);
        let id = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::Value::Null,
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap();
        let stored = storage.get_instance(id).await.unwrap().unwrap();
        assert_eq!(stored.timezone, "");
    }

    #[tokio::test]
    async fn create_trigger_instance_does_not_set_parent_or_session() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        seed_sequence(&storage, "seq").await;
        let trigger = mk_trigger("t", "seq", TriggerType::Webhook);
        let id = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::Value::Null,
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap();
        let stored = storage.get_instance(id).await.unwrap().unwrap();
        assert!(stored.parent_instance_id.is_none());
        assert!(stored.session_id.is_none());
        assert!(stored.idempotency_key.is_none());
        assert!(stored.concurrency_key.is_none());
    }

    #[tokio::test]
    async fn create_trigger_instance_namespace_isolation() {
        // A trigger scoped to namespace "prod" creates an instance in namespace "prod".
        let storage = SqliteStorage::in_memory().await.unwrap();
        let seq_id = SequenceId::new();
        storage
            .create_sequence(&SequenceDefinition {
                embed: None,
                sub_tenant: None,
                schema: None,
                schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
                id: seq_id,
                tenant_id: TenantId::unchecked("t1"),
                namespace: Namespace::new("prod"),
                name: "seq".into(),
                version: 1,
                deprecated: false,
                status: SequenceStatus::default(),
                blocks: vec![],
                interceptors: None,
                input_schema: None,
                sla: None,
                on_failure: None,
                on_cancel: None,
                placement: None,
                created_at: chrono::Utc::now(),
            })
            .await
            .unwrap();
        let mut trigger = mk_trigger("t", "seq", TriggerType::Webhook);
        trigger.namespace = "prod".into();
        let id = create_trigger_instance(
            &storage,
            &trigger,
            serde_json::Value::Null,
            serde_json::Value::Null,
            None,
        )
        .await
        .unwrap();
        let stored = storage.get_instance(id).await.unwrap().unwrap();
        assert_eq!(stored.namespace.as_str(), "prod");
        assert_eq!(stored.sequence_id, seq_id);
    }

    // M-8: editing a trigger's config in place (same slug) must restart its
    // listener — the old CancellationToken must be cancelled and a fresh one
    // issued — rather than leave the stale-config listener running forever.
    #[tokio::test]
    async fn sync_triggers_restarts_listener_when_config_changes_in_place_m8() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let mut trigger = mk_trigger("t-m8", "seq", TriggerType::ActivepiecesPoll);
        trigger.config = serde_json::json!({"poll_url": "https://a.example.com"});
        storage.create_trigger(&trigger).await.unwrap();

        let active = Arc::new(RwLock::new(ActiveTriggers::default()));
        let cancel = CancellationToken::new();
        let mut listener_tasks = JoinSet::new();

        sync_triggers(&storage, &active, &cancel, &mut listener_tasks)
            .await
            .unwrap();
        let token_v1 = {
            let active = active.read().await;
            active.listeners.get("t-m8").unwrap().cancel.clone()
        };
        assert!(
            !token_v1.is_cancelled(),
            "freshly started listener must not be cancelled"
        );

        // Edit the trigger's config in place — same slug, different config.
        trigger.config = serde_json::json!({"poll_url": "https://b.example.com"});
        storage.update_trigger(&trigger).await.unwrap();

        sync_triggers(&storage, &active, &cancel, &mut listener_tasks)
            .await
            .unwrap();

        assert!(
            token_v1.is_cancelled(),
            "M-8: the old listener must be cancelled when its config changes in place"
        );
        listener_tasks.join_next().await.unwrap().unwrap();
        sync_triggers(&storage, &active, &cancel, &mut listener_tasks)
            .await
            .unwrap();
        let token_v2 = {
            let active = active.read().await;
            active.listeners.get("t-m8").unwrap().cancel.clone()
        };
        assert!(
            !token_v2.is_cancelled(),
            "a fresh listener must be running with the new config"
        );
        stop_listener_tasks(&active, &mut listener_tasks).await;
    }

    // Contrast case: re-syncing with an UNCHANGED trigger must not restart
    // the listener (no unnecessary churn).
    #[tokio::test]
    async fn sync_triggers_leaves_listener_running_when_config_is_unchanged() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let mut trigger = mk_trigger("t-stable", "seq", TriggerType::ActivepiecesPoll);
        trigger.config = serde_json::json!({"poll_url": "https://a.example.com"});
        storage.create_trigger(&trigger).await.unwrap();

        let active = Arc::new(RwLock::new(ActiveTriggers::default()));
        let cancel = CancellationToken::new();
        let mut listener_tasks = JoinSet::new();

        sync_triggers(&storage, &active, &cancel, &mut listener_tasks)
            .await
            .unwrap();
        let token_v1 = {
            let active = active.read().await;
            active.listeners.get("t-stable").unwrap().cancel.clone()
        };

        sync_triggers(&storage, &active, &cancel, &mut listener_tasks)
            .await
            .unwrap();

        assert!(
            !token_v1.is_cancelled(),
            "re-syncing an unchanged trigger must not cancel/restart its listener"
        );
        stop_listener_tasks(&active, &mut listener_tasks).await;
    }
}
