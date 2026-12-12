//! Backend-scoped scheduler wake hints. Durable polling remains authoritative.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use orch8_storage::StorageBackend;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

use crate::backend_identity::BackendIdentity;

type Registry = HashMap<BackendIdentity, Weak<Notify>>;
static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
type CommitRegistry = HashMap<BackendIdentity, Weak<watch::Sender<u64>>>;
static COMMIT_REGISTRY: OnceLock<Mutex<CommitRegistry>> = OnceLock::new();

fn commit_registry() -> std::sync::MutexGuard<'static, CommitRegistry> {
    COMMIT_REGISTRY
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Shared commit hints for durable event replay. Each backend has at most one
/// notification listener for all event clients. Receiver drops stop that task;
/// neither the registry nor an orphaned sender retains the backend forever.
/// Hints carry no event data: readers must still query the tenant-scoped log.
pub fn subscribe_commits(storage: &Arc<dyn StorageBackend>) -> watch::Receiver<u64> {
    let mut entries = commit_registry();
    entries.retain(|owner, sender| owner.is_live() && sender.strong_count() > 0);
    let owner = BackendIdentity::new(storage);
    if let Some(sender) = entries.get(&owner).and_then(Weak::upgrade) {
        return sender.subscribe();
    }
    let (sender, receiver) = watch::channel(0);
    let sender = Arc::new(sender);
    entries.insert(owner, Arc::downgrade(&sender));
    let storage = storage.clone();
    tokio::spawn(async move {
        let cancel = CancellationToken::new();
        let listener = supervise_hints(
            cancel,
            || storage.subscribe_scheduler_wakes(),
            || {
                sender.send_modify(|generation| *generation = generation.wrapping_add(1));
            },
        );
        tokio::select! {
            () = sender.closed() => {},
            () = listener => {
                // SQLite and limited backends have local hints plus the
                // reader's missed-hint fallback, without database listeners.
                sender.closed().await;
            },
        }
    });
    receiver
}

fn notify_commits(storage: &dyn StorageBackend) {
    let mut entries = commit_registry();
    entries.retain(|owner, sender| owner.is_live() && sender.strong_count() > 0);
    for (owner, sender) in entries.iter() {
        if owner.matches_borrowed(storage)
            && let Some(sender) = sender.upgrade()
        {
            sender.send_modify(|generation| *generation = generation.wrapping_add(1));
            break;
        }
    }
}

fn registry() -> std::sync::MutexGuard<'static, Registry> {
    REGISTRY
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Subscribe to backend-local wake hints. A hint never grants a claim or
/// bypasses durable state, tenant, or concurrency checks.
#[must_use]
pub fn subscribe(storage: &Arc<dyn StorageBackend>) -> Arc<Notify> {
    for_backend(storage)
}

pub(crate) fn for_backend(storage: &Arc<dyn StorageBackend>) -> Arc<Notify> {
    let mut entries = registry();
    entries.retain(|owner, wake| owner.is_live() && wake.strong_count() > 0);
    let owner = BackendIdentity::new(storage);
    if let Some(wake) = entries.get(&owner).and_then(Weak::upgrade) {
        return wake;
    }
    let wake = Arc::new(Notify::new());
    entries.insert(owner, Arc::downgrade(&wake));
    wake
}

/// Hint after a local commit that may make work runnable. Does not retain
/// backends or allocate a queue for backends without an active scheduler.
pub fn notify(storage: &Arc<dyn StorageBackend>) {
    notify_borrowed(storage.as_ref());
}

/// Borrowed variant for engine mutation entry points. Allocation identity is
/// compared only while the backend is borrowed; wrappers stay isolated.
pub fn notify_borrowed(storage: &dyn StorageBackend) {
    notify_commits(storage);
    let mut entries = registry();
    entries.retain(|owner, wake| owner.is_live() && wake.strong_count() > 0);
    for (owner, wake) in entries.iter() {
        if owner.matches_borrowed(storage)
            && let Some(wake) = wake.upgrade()
        {
            // Broadcast to active schedulers; retain one coalesced permit for
            // the race where the next scheduling pass has not started waiting.
            wake.notify_waiters();
            wake.notify_one();
            break;
        }
    }
}

pub(crate) fn poll_interval(configured_ms: u64) -> Duration {
    Duration::from_millis(configured_ms.clamp(1, 100))
}

pub(crate) fn idle_delay(
    now: chrono::DateTime<chrono::Utc>,
    next: Option<chrono::DateTime<chrono::Utc>>,
    fallback: Duration,
) -> Duration {
    next.map_or(fallback, |deadline| {
        (deadline - now)
            .to_std()
            .unwrap_or_default()
            .max(Duration::from_millis(1))
            .min(fallback)
    })
}

fn reconnect_delay(failures: u32) -> Duration {
    Duration::from_millis(100u64.saturating_mul(1u64 << failures.min(6)).min(5000))
}

/// Dedicated supervised LISTEN task. Every successful subscription prompts a
/// durable scan, closing notification gaps on startup and reconnect.
pub(crate) async fn listen(
    storage: Arc<dyn StorageBackend>,
    wake: Arc<Notify>,
    cancel: CancellationToken,
) {
    supervise(wake, cancel, || storage.subscribe_scheduler_wakes()).await;
}

async fn supervise<F, Fut>(wake: Arc<Notify>, cancel: CancellationToken, subscribe: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<
            Output = Result<
                Option<Box<dyn orch8_storage::scheduler_wake::SchedulerWakeSubscription>>,
                orch8_types::error::StorageError,
            >,
        >,
{
    supervise_hints(cancel, subscribe, || {
        wake.notify_waiters();
        wake.notify_one();
    })
    .await;
}

async fn supervise_hints<F, Fut, Emit>(cancel: CancellationToken, mut subscribe: F, mut emit: Emit)
where
    F: FnMut() -> Fut,
    Emit: FnMut(),
    Fut: std::future::Future<
            Output = Result<
                Option<Box<dyn orch8_storage::scheduler_wake::SchedulerWakeSubscription>>,
                orch8_types::error::StorageError,
            >,
        >,
{
    let mut failures = 0u32;
    loop {
        let subscribed = tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            result = subscribe() => result,
        };
        let failure = match subscribed {
            Ok(None) => return,
            Ok(Some(mut subscription)) => {
                emit();
                let connected = tokio::time::Instant::now();
                let error = loop {
                    let result = tokio::select! {
                        biased;
                        () = cancel.cancelled() => return,
                        result = subscription.recv() => result,
                    };
                    match result {
                        Ok(()) => emit(),
                        Err(error) => break error,
                    }
                };
                if connected.elapsed() >= Duration::from_secs(30) {
                    failures = 0;
                }
                error
            }
            Err(error) => error,
        };
        failures = failures.saturating_add(1);
        let delay = reconnect_delay(failures);
        tracing::warn!(%failure, ?delay, "scheduler notification listener reconnecting");
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(delay) => {}
        }
    }
}

#[cfg(test)]
#[path = "scheduler_wake_tests.rs"]
mod tests;
