//! A fenced cloud transfer has one narrow atomic source-finalization adapter.
use chrono::Utc;
use orch8_storage::{
    StorageBackend,
    encrypting::EncryptingStorage,
    sqlite::SqliteStorage,
    testing::{
        backends::TEST_ENCRYPTION_KEY_HEX,
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId},
    encryption::FieldEncryptor,
    instance::{InstanceState, TaskInstance},
};
use serde_json::json;
use std::sync::Arc;

const MIGRATION: &str = "b1e55877-8817-4a47-8dba-cfa0eca33bf5";
const TARGET: &str = "https://migration.example.test";
struct Fixture {
    native: Arc<SqliteStorage>,
    storage: Arc<dyn StorageBackend>,
    exported: TaskInstance,
    fenced: ContinuityExecution,
    committed: ContinuityExecution,
}
async fn fixture(encrypted: bool) -> Fixture {
    let native = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let storage: Arc<dyn StorageBackend> = if encrypted {
        Arc::new(EncryptingStorage::new(
            native.clone(),
            FieldEncryptor::from_hex_key(TEST_ENCRYPTION_KEY_HEX).unwrap(),
        ))
    } else {
        native.clone()
    };
    let sequence = SequenceBuilder::new("cloud-source-finalizer")
        .step("work", "noop")
        .build();
    storage.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Waiting)
        .data(json!({"secret":"migration-source-canary"}))
        .metadata(json!({"untouched":true}))
        .build();
    instance.context.runtime.run_id = Some("exported-run".into());
    instance.context.runtime.total_steps_executed = 7;
    storage.create_instance(&instance).await.unwrap();
    let owner = ContinuityExecution {
        tenant_id: instance.tenant_id.clone(),
        continuity_id: ContinuityId::new(),
        current_instance_id: instance.id,
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: Utc::now(),
    };
    storage
        .continuity()
        .unwrap()
        .create_continuity_execution(&owner)
        .await
        .unwrap();
    let fenced = native
        .fence_for_cloud_migration(&owner, MIGRATION)
        .await
        .unwrap()
        .unwrap();
    native
        .close_cloud_migration_signal_window(&fenced, MIGRATION, TARGET)
        .await
        .unwrap();
    let exported = storage.get_instance(instance.id).await.unwrap().unwrap();
    let committed = ContinuityExecution {
        owner_runtime_id: RuntimeId::new(),
        epoch: fenced.epoch.checked_next().unwrap(),
        updated_at: Utc::now(),
        ..fenced.clone()
    };
    Fixture {
        native,
        storage,
        exported,
        fenced,
        committed,
    }
}
async fn apply(
    f: &Fixture,
    source: &TaskInstance,
    target: &str,
) -> Result<bool, orch8_types::error::StorageError> {
    f.native
        .finalize_cloud_migration_source(source, &f.fenced, &f.committed, MIGRATION, target)
        .await
}
async fn owner(f: &Fixture) -> ContinuityExecution {
    f.storage
        .continuity()
        .unwrap()
        .get_continuity_execution(&f.fenced.tenant_id, f.fenced.continuity_id)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn migration_finalization_and_replay_preserve_exact_context_ciphertext() {
    for encrypted in [false, true] {
        let f = fixture(encrypted).await;
        let raw: String = sqlx::query_scalar("SELECT context FROM task_instances WHERE id=?1")
            .bind(f.exported.id.to_string())
            .fetch_one(f.native.pool())
            .await
            .unwrap();
        assert!(apply(&f, &f.exported, TARGET).await.unwrap());
        let current = f
            .storage
            .get_instance(f.exported.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.state, InstanceState::Paused);
        assert_eq!(current.metadata["orch8_migration"]["phase"], "committed");
        assert_eq!(current.metadata["untouched"], true);
        assert_eq!(current.context.data, f.exported.context.data);
        assert_eq!(current.context.runtime.total_steps_executed, 7);
        let after: String = sqlx::query_scalar("SELECT context FROM task_instances WHERE id=?1")
            .bind(f.exported.id.to_string())
            .fetch_one(f.native.pool())
            .await
            .unwrap();
        assert_eq!(after, raw);
        if encrypted {
            assert!(!after.contains("migration-source-canary"));
        }
        let events = f
            .storage
            .list_instance_events(&f.exported.tenant_id, f.exported.id, 0, 100)
            .await
            .unwrap();
        let event = events
            .iter()
            .find(|event| event.payload["source"] == "cloud_migration")
            .unwrap();
        assert!(!event.payload.to_string().contains("secret"));
        let mut retry_owner = f.committed.clone();
        retry_owner.updated_at = Utc::now();
        assert!(
            f.native
                .finalize_cloud_migration_source(
                    &f.exported,
                    &f.fenced,
                    &retry_owner,
                    MIGRATION,
                    TARGET
                )
                .await
                .unwrap()
        );
        assert_eq!(
            f.storage
                .get_instance(f.exported.id)
                .await
                .unwrap()
                .unwrap()
                .updated_at,
            current.updated_at
        );
        assert_eq!(
            f.storage
                .list_instance_events(&f.exported.tenant_id, f.exported.id, 0, 100)
                .await
                .unwrap()
                .len(),
            events.len()
        );
        assert!(
            !apply(&f, &f.exported, "https://foreign.example.test")
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn source_timestamp_run_claim_and_operator_stop_fence_owner_advance() {
    for encrypted in [false, true] {
        let f = fixture(encrypted).await;
        for altered in [
            TaskInstance {
                updated_at: f.exported.updated_at + chrono::Duration::seconds(1),
                ..f.exported.clone()
            },
            TaskInstance {
                claimed_at: Some(Utc::now()),
                ..f.exported.clone()
            },
        ] {
            assert!(!apply(&f, &altered, TARGET).await.unwrap());
            assert_eq!(owner(&f).await, f.fenced);
        }
        let mut wrong_run = f.exported.clone();
        wrong_run.context.runtime.run_id = Some("different-run".into());
        assert!(!apply(&f, &wrong_run, TARGET).await.unwrap());
        let mut context = f.exported.context.clone();
        context.data = json!({"owner":"concurrent"});
        f.storage
            .update_instance_context(f.exported.id, &context)
            .await
            .unwrap();
        assert!(!apply(&f, &f.exported, TARGET).await.unwrap());
        assert_eq!(owner(&f).await, f.fenced);
        let latest = f
            .storage
            .get_instance(f.exported.id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            f.storage
                .conditional_update_instance_state(
                    f.exported.id,
                    InstanceState::Waiting,
                    InstanceState::Cancelled,
                    None
                )
                .await
                .unwrap()
        );
        assert!(!apply(&f, &latest, TARGET).await.unwrap());
        assert_eq!(owner(&f).await, f.fenced);
        assert_eq!(
            f.storage
                .get_instance(f.exported.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            InstanceState::Cancelled
        );
    }
}

#[tokio::test]
async fn failed_final_event_rolls_back_owner_pause_metadata_and_receipt() {
    let f = fixture(true).await;
    sqlx::raw_sql("CREATE TRIGGER fail_cloud_event BEFORE INSERT ON instance_events WHEN json_extract(NEW.record,'$.payload.source')='cloud_migration' BEGIN SELECT RAISE(ABORT,'injected migration event failure'); END;").execute(f.native.pool()).await.unwrap();
    assert!(apply(&f, &f.exported, TARGET).await.is_err());
    assert_eq!(owner(&f).await, f.fenced);
    let source = f
        .storage
        .get_instance(f.exported.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source.state, f.exported.state);
    assert_eq!(source.updated_at, f.exported.updated_at);
    assert_eq!(source.metadata, f.exported.metadata);
    let receipts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM instance_tx_receipts WHERE instance_id=?1")
            .bind(f.exported.id.to_string())
            .fetch_one(f.native.pool())
            .await
            .unwrap();
    assert_eq!(receipts, 0);
    sqlx::query("DROP TRIGGER fail_cloud_event")
        .execute(f.native.pool())
        .await
        .unwrap();
    assert!(apply(&f, &f.exported, TARGET).await.unwrap());
}
