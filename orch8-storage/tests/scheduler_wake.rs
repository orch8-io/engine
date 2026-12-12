//! Real `PostgreSQL` transaction/notification contract (required with `ORCH8_REQUIRE_PG=1`).
#![cfg(feature = "postgres")]
use orch8_storage::{InstanceStore, testing::backends::TestPostgres};
use std::time::Duration;

#[tokio::test]
async fn scheduler_notifications_commit_rollback_and_schema_isolation() {
    let Some(first) = TestPostgres::fresh().await else {
        return;
    };
    let Some(other) = TestPostgres::fresh().await else {
        return;
    };
    let mut subscribed = first.subscribe_scheduler_wakes().await.unwrap().unwrap();
    let mut other_subscribed = other.subscribe_scheduler_wakes().await.unwrap().unwrap();

    let mut tx = first.pool().begin().await.unwrap();
    // Statement-level trigger covers old writers even when a conditional
    // update matches no rows. A hint never authorizes work without a scan.
    sqlx::query("UPDATE task_instances SET next_fire_at = next_fire_at WHERE FALSE")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), subscribed.recv())
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), subscribed.recv())
            .await
            .is_err()
    );

    let mut tx = first.pool().begin().await.unwrap();
    sqlx::query("UPDATE task_instances SET next_fire_at = next_fire_at WHERE FALSE")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), subscribed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), other_subscribed.recv())
            .await
            .is_err()
    );

    sqlx::query("INSERT INTO signal_inbox SELECT * FROM signal_inbox WHERE FALSE")
        .execute(first.pool())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), subscribed.recv())
        .await
        .unwrap()
        .unwrap();
}
