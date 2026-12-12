use super::*;

#[tokio::test]
async fn scheduler_wakes_are_backend_scoped_and_coalesce() {
    let first: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let second: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let wake = for_backend(&first);
    assert!(Arc::ptr_eq(&wake, &for_backend(&first.clone())));
    let other = for_backend(&second);
    notify(&first);
    notify_borrowed(first.as_ref());
    wake.notified().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(5), wake.notified())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(5), other.notified())
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn scheduler_idle_poll_is_nonzero_and_at_most_100ms() {
    assert_eq!(poll_interval(0), Duration::from_millis(1));
    assert_eq!(poll_interval(10), Duration::from_millis(10));
    assert_eq!(poll_interval(10_000), Duration::from_millis(100));
}

#[tokio::test(start_paused = true)]
async fn scheduler_listener_retries_with_backoff_and_cancels_promptly() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let attempts = Arc::new(AtomicUsize::new(0));
    let recorded = attempts.clone();
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    let task = tokio::spawn(async move {
        supervise(Arc::new(Notify::new()), task_cancel, || {
            recorded.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Err(orch8_types::error::StorageError::Connection(
                "offline".into(),
            )))
        })
        .await;
    });
    tokio::task::yield_now().await;
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    tokio::time::advance(Duration::from_millis(199)).await;
    tokio::task::yield_now().await;
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(reconnect_delay(u32::MAX), Duration::from_secs(5));
    cancel.cancel();
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn scheduler_listener_rescans_on_subscription_and_reconnect() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Lost;
    #[async_trait::async_trait]
    impl orch8_storage::scheduler_wake::SchedulerWakeSubscription for Lost {
        async fn recv(&mut self) -> Result<(), orch8_types::error::StorageError> {
            Err(orch8_types::error::StorageError::Connection(
                "disconnected".into(),
            ))
        }
    }
    let attempts = Arc::new(AtomicUsize::new(0));
    let recorded = attempts.clone();
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    let wake = Arc::new(Notify::new());
    let observed = wake.clone();
    let task = tokio::spawn(async move {
        supervise(wake, task_cancel, || {
            recorded.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok(Some(
                Box::new(Lost) as Box<dyn orch8_storage::scheduler_wake::SchedulerWakeSubscription>
            )))
        })
        .await;
    });
    tokio::time::timeout(Duration::from_secs(1), observed.notified())
        .await
        .unwrap();
    // Broadcast plus a retained permit can expose two wakes from one hint.
    // Hints coalesce: wait for a wake after an actual second subscription,
    // rather than treating the number of wakes as a subscription counter.
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            observed.notified().await;
            if attempts.load(Ordering::Relaxed) >= 2 {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(attempts.load(Ordering::Relaxed) >= 2);
    cancel.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn scheduler_wake_registry_does_not_retain_retired_backends() {
    let storage: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let weak = Arc::downgrade(&storage);
    let wake = for_backend(&storage);
    drop(storage);
    assert!(weak.upgrade().is_none());
    // An orphaned wake handle owns no backend or database connections.
    assert_eq!(Arc::strong_count(&wake), 1);
}

#[test]
fn scheduler_idle_delay_shortens_to_near_deadline_without_zero_delay_spin() {
    let now = chrono::Utc::now();
    let fallback = Duration::from_millis(100);
    assert_eq!(
        idle_delay(now, Some(now + chrono::Duration::milliseconds(7)), fallback),
        Duration::from_millis(7)
    );
    assert_eq!(
        idle_delay(now, Some(now + chrono::Duration::seconds(1)), fallback),
        fallback
    );
    assert_eq!(idle_delay(now, None, fallback), fallback);
    assert_eq!(
        idle_delay(now, Some(now - chrono::Duration::milliseconds(1)), fallback),
        Duration::from_millis(1)
    );
}
