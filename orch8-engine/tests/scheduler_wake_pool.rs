//! LISTEN must not reserve the sole runtime connection indefinitely.
use orch8_engine::testing::TestEngine;
use orch8_storage::{
    StorageBackend,
    encrypting::EncryptingStorage,
    postgres::PostgresStorage,
    testing::{
        backends::{RawPool, TEST_ENCRYPTION_KEY_HEX, TestBackend, postgres_url},
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{encryption::FieldEncryptor, ids::BlockId, instance::InstanceState};
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn production_loop_with_one_runtime_connection_advances_work_after_listen_is_established() {
    let Some(url) = postgres_url() else {
        return;
    };
    for encrypted in [false, true] {
        let backend = TestBackend::postgres().await.unwrap();
        let RawPool::Postgres(raw) = &backend.raw else {
            unreachable!()
        };
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(raw)
            .await
            .unwrap();
        let listen_query:String=sqlx::query_scalar("SELECT 'LISTEN \"orch8_scheduler_wake_' || md5(current_database() || ':' || current_schema()) || '\"'").fetch_one(raw).await.unwrap();
        let native = Arc::new(
            PostgresStorage::with_min_connections(&url, 1, 1, Some(&schema))
                .await
                .unwrap(),
        );
        let base: Arc<dyn StorageBackend> = native.clone();
        let storage = if encrypted {
            Arc::new(EncryptingStorage::new(
                base,
                FieldEncryptor::from_hex_key(TEST_ENCRYPTION_KEY_HEX).unwrap(),
            )) as Arc<dyn StorageBackend>
        } else {
            base
        };
        let engine = TestEngine::builder().storage(storage).build().await;
        let sequence = SequenceBuilder::new("one-slot-listen")
            .step("work", "noop")
            .build();
        engine.storage.create_sequence(&sequence).await.unwrap();
        let instance = InstanceBuilder::for_sequence(&sequence)
            .state(InstanceState::Paused)
            .build();
        engine.create(&instance).await;
        let now = engine.now();
        let running = engine.spawn();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let listening: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE query=$1 AND state='idle')",
                )
                .bind(&listen_query)
                .fetch_one(raw)
                .await
                .unwrap();
                if listening {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("production loop must establish the schema-specific LISTEN before admission");
        assert!(
            backend
                .storage
                .conditional_update_instance_state(
                    instance.id,
                    InstanceState::Paused,
                    InstanceState::Scheduled,
                    Some(now)
                )
                .await
                .unwrap()
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if backend
                    .storage
                    .get_instance(instance.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .state
                    == InstanceState::Completed
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("LISTEN must not starve the scheduler's one-connection pool");
        let output = running
            .storage
            .get_block_output(instance.id, &BlockId::new("work"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(output.output, serde_json::json!({}));
        tokio::time::timeout(Duration::from_secs(10), running.stop())
            .await
            .expect("listener cancellation must permit engine shutdown")
            .unwrap();
        native.pool().close().await;
    }
}
