//! Fault injection must remain active after handing out an opaque flat session.
use orch8_storage::{InstanceStore, sqlite::SqliteStorage, testing::faulty::FaultStorage};
use std::sync::Arc;

#[tokio::test]
async fn flat_session_hooks_are_known_even_when_backend_has_no_session() {
    let storage = FaultStorage::new(Arc::new(SqliteStorage::in_memory().await.unwrap()));
    let faults = storage.faults();
    for method in [
        "flat_prepare",
        "flat_finish",
        "flat_prepare_encoded",
        "flat_finish_encoded",
    ] {
        faults.on(method).times(1).fail_transient();
    }
    assert!(storage.begin_flat_run().await.unwrap().is_none());
    assert_eq!(faults.calls("begin_flat_run"), 1);
    assert_eq!(faults.calls("flat_prepare"), 0);
}

#[cfg(feature = "postgres")]
mod postgres {
    use super::FaultStorage;
    use chrono::Utc;
    use orch8_storage::{
        StorageBackend, backend_test,
        encrypting::EncryptingStorage,
        flat_step::{FlatFinish, FlatPrepare, FlatPrepared},
        testing::{
            backends::{RawPool, TEST_ENCRYPTION_KEY_HEX, TestBackend},
            fixtures::{InstanceBuilder, SequenceBuilder},
        },
    };
    use orch8_types::{
        encryption::FieldEncryptor, error::StorageError, ids::BlockId, output::BlockOutput,
    };
    use serde_json::json;
    use std::time::Duration;
    use uuid::Uuid;
    const CANARY: &str = "flat-fault-private-canary-81732";
    async fn commands(storage: &dyn StorageBackend) -> (FlatPrepare, FlatFinish) {
        let sequence = SequenceBuilder::new("flat-fences")
            .step("work", "noop")
            .build();
        storage.create_sequence(&sequence).await.unwrap();
        let mut instance = InstanceBuilder::for_sequence(&sequence)
            .due_now()
            .data(json!({"canary":CANARY}))
            .build();
        let run_id = Uuid::now_v7().to_string();
        instance.context.runtime.run_id = Some(run_id.clone());
        storage.create_instance(&instance).await.unwrap();
        let now = Utc::now() + chrono::Duration::seconds(1);
        let running = storage
            .claim_due_instances(now, 1, 0)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(running.id, instance.id);
        let sentinel = BlockOutput {
            id: Uuid::now_v7(),
            instance_id: instance.id,
            block_id: BlockId::new("work"),
            output: json!({"sentinel":CANARY}),
            output_ref: Some("__in_progress__".into()),
            output_size: 0,
            attempt: 0,
            created_at: now,
        };
        let prepare = FlatPrepare {
            operation_id: Uuid::now_v7(),
            tenant_id: instance.tenant_id.clone(),
            instance_id: instance.id,
            claim_token: running.claimed_at.unwrap(),
            run_id: run_id.clone(),
            metadata: running.metadata,
            sentinel: sentinel.clone(),
            now,
            event: json!({"context":CANARY}),
            sentinel_event: json!({"sentinel":CANARY}),
        };
        let operation_id = Uuid::now_v7();
        let output = BlockOutput {
            id: operation_id,
            instance_id: instance.id,
            block_id: BlockId::new("work"),
            output: json!({"output":CANARY}),
            output_ref: None,
            output_size: 64,
            attempt: 0,
            created_at: now,
        };
        let finish = FlatFinish {
            max_steps: 0,
            operation_id,
            prepare_operation_id: prepare.operation_id,
            tenant_id: instance.tenant_id,
            instance_id: instance.id,
            claim_token: prepare.claim_token,
            run_id,
            sentinel_id: sentinel.id,
            output,
            now,
            output_event: json!({"output":CANARY}),
            context_event: json!({"context":CANARY}),
            sentinel_removed_event: json!({"sentinel":CANARY}),
            yield_event: json!({"yield":CANARY}),
        };
        (prepare, finish)
    }

    fn pool(b: &TestBackend) -> &sqlx::PgPool {
        let RawPool::Postgres(pool) = &b.raw else {
            panic!("PostgreSQL test")
        };
        pool
    }
    async fn output_counts(b: &TestBackend, prepare: &FlatPrepare) -> (i64, i64) {
        sqlx::query_as("SELECT COUNT(*),COUNT(*) FILTER (WHERE output_ref='__in_progress__') FROM block_outputs WHERE instance_id=$1")
 .bind(prepare.instance_id.into_uuid()).fetch_one(pool(b)).await.unwrap()
    }
    async fn event_count(b: &TestBackend, prepare: &FlatPrepare) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM instance_events WHERE instance_id=$1")
            .bind(prepare.instance_id.into_uuid())
            .fetch_one(pool(b))
            .await
            .unwrap()
    }
    async fn assert_sealed(b: &TestBackend, prepare: &FlatPrepare) {
        let raw:String=sqlx::query_scalar("SELECT string_agg(value,' ') FROM (SELECT context::text AS value FROM task_instances WHERE id=$1 UNION ALL SELECT output::text FROM block_outputs WHERE instance_id=$1 UNION ALL SELECT record::text FROM instance_events WHERE instance_id=$1) values_at_rest")
 .bind(prepare.instance_id.into_uuid()).fetch_one(pool(b)).await.unwrap();
        assert!(
            !raw.contains(CANARY),
            "sensitive payload escaped encryption: {raw}"
        );
        assert!(raw.contains("enc:v2:"));
    }
    async fn replay_faults(
        b: &TestBackend,
        storage: &dyn StorageBackend,
        faults: &orch8_storage::testing::faulty::FaultHandle,
        encoded: bool,
        encrypted: bool,
    ) {
        let (prepare, finish) = commands(storage).await;
        let prepare_hook = if encoded {
            "flat_prepare_encoded"
        } else {
            "flat_prepare"
        };
        let finish_hook = if encoded {
            "flat_finish_encoded"
        } else {
            "flat_finish"
        };
        let mut run = storage.begin_flat_run().await.unwrap().unwrap();
        faults
            .on(prepare_hook)
            .times(1)
            .fail_after_commit(StorageError::Connection("lost preparation response".into()));
        assert!(matches!(
            run.prepare(&prepare).await,
            Err(StorageError::Connection(_))
        ));
        assert_eq!(output_counts(b, &prepare).await, (1, 1));
        let prepared_events = event_count(b, &prepare).await;
        let FlatPrepared::Ready(context) = run.prepare(&prepare).await.unwrap() else {
            panic!("preparation replay")
        };
        assert_eq!(context.data["canary"], CANARY);
        assert_eq!(context.runtime.total_steps_executed, 0);
        assert_eq!(event_count(b, &prepare).await, prepared_events);
        assert_eq!(output_counts(b, &prepare).await, (1, 1));
        if encrypted {
            assert_sealed(b, &prepare).await;
        }
        faults
            .on(finish_hook)
            .times(1)
            .fail_after_commit(StorageError::Connection("lost completion response".into()));
        assert!(matches!(
            run.finish(&finish).await,
            Err(StorageError::Connection(_))
        ));
        assert_eq!(output_counts(b, &prepare).await, (1, 0));
        let finished_events = event_count(b, &prepare).await;
        let replay = run.finish(&finish).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.total_steps, 1);
        assert_eq!(output_counts(b, &prepare).await, (1, 0));
        assert_eq!(event_count(b, &prepare).await, finished_events);
        assert_eq!(faults.calls("begin_flat_run"), 1);
        assert_eq!(faults.calls(prepare_hook), 2);
        assert_eq!(faults.calls(finish_hook), 2);
        assert_eq!(faults.injected(prepare_hook), 1);
        assert_eq!(faults.injected(finish_hook), 1);
        drop(run);
        let current = storage
            .get_instance(prepare.instance_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.context.runtime.total_steps_executed, 1);
        let output = storage
            .get_block_output(prepare.instance_id, &BlockId::new("work"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(output.id, finish.output.id);
        assert_eq!(output.output, json!({"output":CANARY}));
        let events = storage
            .list_instance_events(&prepare.tenant_id, prepare.instance_id, 0, 100)
            .await
            .unwrap();
        assert!(events.iter().any(|event| event.payload["output"] == CANARY));
        assert!(
            events
                .iter()
                .any(|event| event.payload["context"] == CANARY)
        );
        if encrypted {
            assert_sealed(b, &prepare).await;
        }
    }
    backend_test!(kinds=[postgres,encrypted_postgres], async fn nested_public_faults_preserve_committed_replay_and_ciphertext(b) {
     let (storage, faults) = FaultStorage::wrap(b.storage.clone());
     replay_faults(&b, storage.as_ref(), &faults, false, b.kind.is_encrypted()).await;
     assert_eq!(faults.calls("flat_prepare_encoded"), 0);
     assert_eq!(faults.calls("flat_finish_encoded"), 0);
    });
    backend_test!(kinds=[postgres], async fn encryption_outside_faults_intercepts_encoded_session_calls(b) {
     let (faulty, faults) = FaultStorage::wrap(b.storage.clone());
     let storage = EncryptingStorage::new(faulty, FieldEncryptor::from_hex_key(TEST_ENCRYPTION_KEY_HEX).unwrap());
     replay_faults(&b, &storage, &faults, true, true).await;
     assert_eq!(faults.calls("flat_prepare"), 0);
     assert_eq!(faults.calls("flat_finish"), 0);
    });
    backend_test!(kinds=[postgres,encrypted_postgres], async fn nested_pause_and_pre_call_failure_happen_before_native_writes(b) {
     let (storage, faults) = FaultStorage::wrap(b.storage.clone());
     let (prepare, finish) = commands(storage.as_ref()).await;
     let mut run = storage.begin_flat_run().await.unwrap().unwrap();
     faults.on("flat_prepare").times(1).fail_transient();
     assert!(matches!(run.prepare(&prepare).await, Err(StorageError::Connection(_))));
     assert_eq!(output_counts(&b, &prepare).await, (0,0));
     faults.clear();
     let paused = faults.on("flat_prepare").times(1).pause();
     let request = prepare.clone();
     let task = tokio::spawn(async move { let result = run.prepare(&request).await; (run, result) });
     tokio::time::timeout(Duration::from_secs(5), paused.entered()).await.unwrap();
     assert_eq!(output_counts(&b, &prepare).await, (0,0));
     paused.release();
     let (mut run, result) = tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap();
     assert!(matches!(result.unwrap(), FlatPrepared::Ready(_)));
     assert_eq!(output_counts(&b, &prepare).await, (1,1));
     assert_eq!(run.finish(&finish).await.unwrap().total_steps, 1);
     assert_eq!(faults.calls("flat_prepare"), 2);
     assert_eq!(faults.calls("flat_finish"), 1);
    });
}
