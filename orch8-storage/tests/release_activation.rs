//! Persisted maintenance activation and physical-connection writer floor.
use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder};
use orch8_storage::{InstanceStore, SequenceStore, sqlite::SqliteStorage};
use sqlx::Connection as _;
use std::time::Duration;

#[tokio::test]
async fn sqlite_old_physical_connection_cannot_mutate_after_activation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("floor.db");
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    // This connection exists before the new schema/library initializes and
    // never receives the current connection-local protocol collation.
    let mut old = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let current =
        SqliteStorage::file_server_owned(path.to_str().unwrap(), 2, Duration::from_secs(1))
            .await
            .unwrap();
    current.require_release_activation().await.unwrap();
    let sequence = SequenceBuilder::new("writer-floor")
        .step("step", "noop")
        .build();
    current.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).build();
    current.create_instance(&instance).await.unwrap();
    let denied = sqlx::query("UPDATE task_instances SET priority=priority WHERE id=?1")
        .bind(instance.id.to_string())
        .execute(&mut old)
        .await;
    assert!(denied.unwrap_err().to_string().contains("collation"));
    sqlx::query("UPDATE task_instances SET priority=priority WHERE id=?1")
        .bind(instance.id.to_string())
        .execute(current.pool())
        .await
        .unwrap();
    assert!(
        sqlx::query("UPDATE engine_release_activation SET active=0 WHERE singleton=1")
            .execute(current.pool())
            .await
            .is_err()
    );
    old.close().await.unwrap();
    current.close().await;
}

#[tokio::test]
async fn sqlite_populated_unowned_legacy_file_refuses_before_schema_changes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legacy.db");
    let current =
        SqliteStorage::file_server_owned(path.to_str().unwrap(), 2, Duration::from_secs(1))
            .await
            .unwrap();
    let sequence = SequenceBuilder::new("legacy-upgrade")
        .step("step", "noop")
        .build();
    current.create_sequence(&sequence).await.unwrap();
    current
        .create_instance(&InstanceBuilder::for_sequence(&sequence).build())
        .await
        .unwrap();
    current.close().await;
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&path);
    let mut old = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    // Test-only reconstruction of a populated pre-180 schema: production
    // downgrade is intentionally prohibited by the activation record guards.
    let triggers:Vec<String>=sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type='trigger' AND (name LIKE 'release_writer_%' OR name LIKE 'protect_release_activation_%')").fetch_all(&mut old).await.unwrap();
    for name in triggers {
        assert!(name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TRIGGER {name}")))
            .execute(&mut old)
            .await
            .unwrap();
    }
    sqlx::query("DROP TABLE engine_release_activation")
        .execute(&mut old)
        .await
        .unwrap();
    old.close().await.unwrap();
    let error = SqliteStorage::file_path(path.to_str().unwrap())
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("exclusive stable"));
    let mut observer = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let modified: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='engine_release_activation')",
    )
    .fetch_one(&mut observer)
    .await
    .unwrap();
    assert!(!modified);
    observer.close().await.unwrap();
    let upgraded =
        SqliteStorage::file_server_owned(path.to_str().unwrap(), 2, Duration::from_secs(1))
            .await
            .unwrap();
    upgraded.require_release_activation().await.unwrap();
    upgraded.close().await;
}

#[cfg(feature = "postgres")]
#[allow(dead_code)]
#[path = "support/mod.rs"]
mod support;

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_maintenance_rejects_old_nodes_and_sessions_then_fences_snapshot_writer() {
    use orch8_storage::testing::backends::postgres_url;
    let Some(_url) = postgres_url() else {
        return;
    };
    // Dedicated DB makes the strict database-wide maintenance preflight
    // independent of parallel tests' temporary administrative connections.
    let fixture = support::ScratchPostgres::create().await.unwrap();
    let current = &fixture.storage;
    let sequence = SequenceBuilder::new("pg-floor")
        .step("step", "noop")
        .build();
    current.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).build();
    current.create_instance(&instance).await.unwrap();
    assert!(
        sqlx::query("UPDATE engine_release_activation SET active=FALSE WHERE singleton")
            .execute(current.pool())
            .await
            .is_err()
    );
    // Test-only preactivation fixture; never an exported downgrade API.
    sqlx::raw_sql("ALTER TABLE engine_release_activation DISABLE TRIGGER protect_release_activation; UPDATE engine_release_activation SET active=FALSE,activated_at=NULL; ALTER TABLE engine_release_activation ENABLE TRIGGER protect_release_activation;").execute(current.pool()).await.unwrap();
    let node = uuid::Uuid::now_v7();
    sqlx::query("INSERT INTO cluster_nodes(id,name,status,last_heartbeat_at) VALUES($1,'old','active','2000-01-01')").bind(node).execute(current.pool()).await.unwrap();
    assert!(
        current
            .activate_release()
            .await
            .unwrap_err()
            .to_string()
            .contains("non-stopped")
    );
    sqlx::query("UPDATE cluster_nodes SET status='stopped' WHERE id=$1")
        .bind(node)
        .execute(current.pool())
        .await
        .unwrap();
    let mut old = sqlx::PgConnection::connect_with(&current.pool().connect_options())
        .await
        .unwrap();
    assert!(
        current
            .activate_release()
            .await
            .unwrap_err()
            .to_string()
            .contains("unmarked")
    );
    // An explicitly tagged maintenance reader holds an N-1 repeatable-read
    // snapshot. It still lacks writer protocol and cannot mutate after cutover.
    sqlx::query("SET application_name='orch8-writer-v1'")
        .execute(&mut old)
        .await
        .unwrap();
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut old)
        .await
        .unwrap();
    let active: bool =
        sqlx::query_scalar("SELECT active FROM engine_release_activation WHERE singleton")
            .fetch_one(&mut old)
            .await
            .unwrap();
    assert!(!active);
    current.activate_release().await.unwrap();
    current.require_release_activation().await.unwrap();
    assert!(
        sqlx::query("UPDATE task_instances SET priority=priority WHERE id=$1")
            .bind(instance.id.into_uuid())
            .execute(&mut old)
            .await
            .is_err()
    );
    sqlx::query("ROLLBACK").execute(&mut old).await.unwrap();
    assert!(
        sqlx::query("UPDATE task_instances SET priority=priority WHERE id=$1")
            .bind(instance.id.into_uuid())
            .execute(&mut old)
            .await
            .is_err()
    );
    sqlx::query("UPDATE task_instances SET priority=priority WHERE id=$1")
        .bind(instance.id.into_uuid())
        .execute(current.pool())
        .await
        .unwrap();
    old.close().await.unwrap();
    fixture.drop_database().await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn concurrent_activation_does_not_quarantine_intents_created_after_cutover() {
    use orch8_storage::testing::backends::postgres_url;
    if postgres_url().is_none() {
        return;
    }
    let fixture = support::ScratchPostgres::create().await.unwrap();
    let current = &fixture.storage;
    // This test-only trigger stands in for terminal work created immediately
    // after the first cutover's quarantine, before its maintenance locks release.
    sqlx::raw_sql(
        r"
        ALTER TABLE engine_release_activation DISABLE TRIGGER protect_release_activation;
        UPDATE engine_release_activation SET active=FALSE,activated_at=NULL;
        ALTER TABLE engine_release_activation ENABLE TRIGGER protect_release_activation;
        INSERT INTO terminal_snapshots(tenant_id,instance_id,transition_version,record)
        VALUES('release-race','00000000-0000-0000-0000-000000000009',1,'{}');
        CREATE FUNCTION test_post_activation_intent() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.active AND NOT OLD.active THEN
                INSERT INTO terminal_intents(tenant_id,instance_id,transition_version,policy)
                VALUES('release-race','00000000-0000-0000-0000-000000000009',1,'cleanup');
            END IF;
            RETURN NEW;
        END; $$;
        CREATE TRIGGER test_post_activation_intent AFTER UPDATE ON engine_release_activation
        FOR EACH ROW EXECUTE FUNCTION test_post_activation_intent();
    ",
    )
    .execute(current.pool())
    .await
    .unwrap();
    let mut blocker = current.pool().begin().await.unwrap();
    sqlx::query("LOCK TABLE task_instances IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut first = Box::pin(current.activate_release());
    let mut second = Box::pin(current.activate_release());
    let both_waiting = async {
        loop {
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_locks WHERE locktype='relation' AND relation='task_instances'::regclass AND mode='ShareRowExclusiveLock' AND NOT granted")
                .fetch_one(current.pool()).await.unwrap();
            if count == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        result = &mut first => panic!("first activator escaped maintenance barrier: {result:?}"),
        result = &mut second => panic!("second activator escaped maintenance barrier: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(10), both_waiting) => result.expect("both activators must finish inactive preflight before waiting for maintenance tables"),
    }
    blocker.commit().await.unwrap();
    let (first, second) = tokio::join!(first, second);
    first.unwrap();
    second.unwrap();
    let status: String =
        sqlx::query_scalar("SELECT status FROM terminal_intents WHERE tenant_id='release-race'")
            .fetch_one(current.pool())
            .await
            .unwrap();
    assert_eq!(
        status, "pending",
        "second activator quarantined work created after successful cutover"
    );
    fixture.drop_database().await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_activation_checks_full_history_even_when_active() {
    let Some(pg) = orch8_storage::testing::backends::TestPostgres::fresh().await else {
        return;
    };
    let store = &pg.storage;
    store.activate_release().await.unwrap();
    sqlx::query("CREATE TABLE saved_history AS TABLE _sqlx_migrations")
        .execute(store.pool())
        .await
        .unwrap();
    for sql in [
        "UPDATE _sqlx_migrations SET checksum='bad' WHERE version=185",
        "UPDATE _sqlx_migrations SET success=false WHERE version=184",
        "DELETE FROM _sqlx_migrations WHERE version > 184",
        "DELETE FROM _sqlx_migrations WHERE version > 180",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(store.pool())
            .await
            .unwrap();
        assert!(matches!(
            store.activate_release().await,
            Err(orch8_types::error::StorageError::Migration(_))
        ));
        // Restore the isolated fixture for the next independent corruption.
        sqlx::query("DELETE FROM _sqlx_migrations")
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query("INSERT INTO _sqlx_migrations SELECT * FROM saved_history")
            .execute(store.pool())
            .await
            .unwrap();
    }
    store.activate_release().await.unwrap();
}
