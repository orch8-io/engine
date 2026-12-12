//! Real `PostgreSQL` protocol cost of complete production scheduler ticks.
//! Counts every frontend `Sync` and `SimpleQuery`, including prepare failures,
//! pool pings, transaction boundaries, and fixed tick overhead.
#![cfg(unix)]

#[path = "support/pg_wire.rs"]
mod pg_wire;
use orch8_engine::{
    handlers::{HandlerRegistry, builtin::register_builtins},
    testing::TestEngine,
};
use orch8_storage::{
    StorageBackend,
    encrypting::EncryptingStorage,
    postgres::PostgresStorage,
    testing::{
        backends::{RawPool, TEST_ENCRYPTION_KEY_HEX, TestBackend, postgres_url},
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    encryption::FieldEncryptor,
    ids::{BlockId, InstanceId},
    instance::InstanceState,
};
use pg_wire::{Counts, PgWire};
use serde_json::json;
use std::sync::Arc;

const CANARY: &str = "flat-wire-encrypted-canary-29871";

async fn fixture(engine: &TestEngine, steps: u32) -> InstanceId {
    let mut sequence = SequenceBuilder::new("wire-flat");
    for step in 0..steps {
        sequence = sequence.step(&format!("step_{step}"), "noop");
    }
    let sequence = sequence.build();
    engine.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence)
        .due_at(engine.now())
        .data(json!({"canary":CANARY}))
        .build();
    engine.create(&instance).await
}
async fn verify(engine: &TestEngine, id: InstanceId, steps: u32) {
    let instance = engine.instance(id).await;
    assert_eq!(instance.state, InstanceState::Completed);
    assert_eq!(instance.context.data["canary"], CANARY);
    for step in 0..steps {
        let output = engine
            .storage
            .get_block_output(id, &BlockId::new(format!("step_{step}")))
            .await
            .unwrap()
            .expect("every builtin noop must commit its output");
        assert_eq!(output.output, json!({}));
    }
}
async fn measure(
    engine: &TestEngine,
    native: &PostgresStorage,
    proxy: &PgWire,
    steps: u32,
) -> Counts {
    let id = fixture(engine, steps).await;
    proxy.settled(native.pool()).await;
    proxy.reset();
    let tick = engine.tick().await;
    let counts = proxy.settled(native.pool()).await;
    assert_eq!(
        tick.steps_executed, steps,
        "complete tick must execute every builtin noop"
    );
    // Output checks deliberately run after the measurement snapshot.
    verify(engine, id, steps).await;
    counts
}
#[tokio::test]
async fn flat_noop_postgres_wire_exchanges_per_added_step_at_most_four() {
    let Some(database_url) = postgres_url() else {
        return;
    };
    for encrypted in [false, true] {
        let backend = TestBackend::postgres()
            .await
            .expect("required PostgreSQL schema");
        let RawPool::Postgres(raw) = &backend.raw else {
            unreachable!()
        };
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(raw)
            .await
            .unwrap();
        let proxy = PgWire::start(&database_url).await;
        let native = Arc::new(
            PostgresStorage::with_min_connections(&proxy.url, 1, 1, Some(&schema))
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
        let mut handlers = HandlerRegistry::new();
        register_builtins(&mut handlers);
        let engine = TestEngine::builder()
            .storage(storage)
            .registry(handlers)
            .config(|config| {
                config.max_steps_per_instance = 1_000;
                config.max_concurrent_steps = 1;
            })
            .build()
            .await;
        let warm = fixture(&engine, 8).await;
        assert_eq!(engine.tick().await.steps_executed, 8);
        proxy.settled(native.pool()).await;
        verify(&engine, warm, 8).await;
        let short = measure(&engine, &native, &proxy, 2).await;
        let long = measure(&engine, &native, &proxy, 8).await;
        let added = i128::from(long.exchanges()) - i128::from(short.exchanges());
        eprintln!(
            "PG flat noop encrypted={encrypted}: 2-step full tick={short:?}, exchanges={}; 8-step full tick={long:?}, exchanges={}; added exchanges={added}, per-added-step={added}/6; all fixed tick overhead and pool pings included",
            short.exchanges(),
            long.exchanges()
        );
        if encrypted {
            let context: String =
                sqlx::query_scalar("SELECT context::text FROM task_instances WHERE id=$1")
                    .bind(warm.into_uuid())
                    .fetch_one(raw)
                    .await
                    .unwrap();
            assert!(
                !context.contains(CANARY),
                "canary must remain sealed at rest"
            );
            assert!(
                context.contains("enc:v2:"),
                "raw context must contain an encrypted envelope"
            );
        }
        native.pool().close().await;
        assert!(
            added <= 4 * (8 - 2),
            "steady successful flat steps exceeded four PostgreSQL wire exchanges per added step: {added}/6; short={short:?}; long={long:?}"
        );
        assert!(
            added > 0,
            "more committed steps must generate additional wire traffic"
        );
    }
}
