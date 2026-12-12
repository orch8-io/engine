//! Fast local execution must not bypass embedding/handler policy or pin a pool
//! connection while invoking arbitrary storage-using code.
use orch8_engine::{
    error::EngineError,
    handlers::{
        HandlerLookup, HandlerRegistry, HandlerResolver, ResolvedHandler,
        builtin::register_builtins,
    },
    testing::TestEngine,
};
use orch8_storage::{
    StorageBackend,
    encrypting::EncryptingStorage,
    postgres::PostgresStorage,
    testing::{
        backends::{RawPool, TEST_ENCRYPTION_KEY_HEX, TestBackend, postgres_url},
        fixtures::{InstanceBuilder, SequenceBuilder, step_with_params},
    },
};
use orch8_types::{
    encryption::FieldEncryptor,
    ids::{BlockId, InstanceId},
    instance::InstanceState,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

async fn engine(
    registry: HandlerRegistry,
    encrypted: bool,
) -> Option<(TestBackend, Arc<PostgresStorage>, TestEngine)> {
    let url = postgres_url()?;
    let backend = TestBackend::postgres().await?;
    let RawPool::Postgres(raw) = &backend.raw else {
        unreachable!()
    };
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(raw)
        .await
        .unwrap();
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
    let engine = TestEngine::builder()
        .storage(storage)
        .registry(registry)
        .config(|config| {
            config.max_concurrent_steps = 1;
            config.max_steps_per_instance = 0;
        })
        .build()
        .await;
    Some((backend, native, engine))
}
fn builtins() -> HandlerRegistry {
    let mut registry = HandlerRegistry::new();
    register_builtins(&mut registry);
    registry
}
async fn start(engine: &TestEngine, handler: &str, params: Value) -> InstanceId {
    let sequence = SequenceBuilder::new("flat-step-guards")
        .step_def(step_with_params("work", handler, params))
        .build();
    engine.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence)
        .due_at(engine.now())
        .data(json!({"answer":42}))
        .build();
    let id = engine.create(&instance).await;
    engine
        .storage
        .resources()
        .unwrap()
        .set_instance_kv(id, "probe", &json!({"from_storage":true}))
        .await
        .unwrap();
    id
}
async fn tick_output(engine: &TestEngine, id: InstanceId) -> Value {
    let tick=tokio::time::timeout(Duration::from_secs(10),engine.tick()).await.expect("handler must finish with one pool connection; no flat reservation may survive into arbitrary handler code");
    assert_eq!(tick.steps_executed, 1);
    assert_eq!(engine.instance(id).await.state, InstanceState::Completed);
    engine
        .storage
        .get_block_output(id, &BlockId::new("work"))
        .await
        .unwrap()
        .expect("handler output must commit")
        .output
}
#[tokio::test]
async fn overriding_noop_with_storage_access_completes_with_one_postgres_connection() {
    for encrypted in [false, true] {
        let mut registry = builtins();
        registry.register("noop", |ctx| async move {
            Ok(ctx.get_state("probe").await?.expect("fixture state"))
        });
        let Some((_backend, native, engine)) = engine(registry, encrypted).await else {
            return;
        };
        let id = start(&engine, "noop", json!({})).await;
        assert_eq!(tick_output(&engine, id).await, json!({"from_storage":true}));
        native.pool().close().await;
    }
}
#[tokio::test]
async fn mocked_builtin_executes_mock_storage_reads_instead_of_certified_noop() {
    for encrypted in [false, true] {
        let mut registry = builtins();
        registry.set_mock_fn("noop", |ctx| async move {
            Ok(json!({"mock":ctx.get_state("probe").await?}))
        });
        let Some((_backend, native, engine)) = engine(registry, encrypted).await else {
            return;
        };
        let id = start(&engine, "noop", json!({})).await;
        assert_eq!(
            tick_output(&engine, id).await,
            json!({"mock":{"from_storage":true}})
        );
        native.pool().close().await;
    }
}
struct ScopedNoop;
#[async_trait::async_trait]
impl HandlerResolver for ScopedNoop {
    fn contains(&self, name: &str) -> bool {
        name == "noop"
    }
    async fn resolve(
        &self,
        lookup: HandlerLookup<'_>,
    ) -> Result<Option<ResolvedHandler>, EngineError> {
        if lookup.name != "noop" {
            return Ok(None);
        }
        // Real contextual selection may itself consult storage before entry.
        let instance = lookup
            .storage
            .get_instance(lookup.instance_id)
            .await?
            .expect("owner instance");
        assert_eq!(&instance.tenant_id, lookup.tenant_id);
        Ok(Some(ResolvedHandler {
            handler: Box::new(|ctx| {
                Box::pin(async move { Ok(json!({"contextual":ctx.get_state("probe").await?})) })
            }),
            deferred_effect_admission: false,
        }))
    }
}
#[tokio::test]
async fn contextual_builtin_selection_and_storage_reads_are_respected() {
    for encrypted in [false, true] {
        let mut registry = builtins();
        registry.set_resolver(Arc::new(ScopedNoop));
        let Some((_backend, native, engine)) = engine(registry, encrypted).await else {
            return;
        };
        let id = start(&engine, "noop", json!({})).await;
        assert_eq!(
            tick_output(&engine, id).await,
            json!({"contextual":{"from_storage":true}})
        );
        native.pool().close().await;
    }
}
#[tokio::test]
async fn templated_transform_resolves_context_instead_of_returning_literal_template() {
    for encrypted in [false, true] {
        let Some((_backend, native, engine)) = engine(builtins(), encrypted).await else {
            return;
        };
        let id=start(&engine,"transform",json!({"picked":"{{context.data.answer}}","nested":{"value":"answer={{context.data.answer}}"}})).await;
        assert_eq!(
            tick_output(&engine, id).await,
            json!({"picked":42,"nested":{"value":"answer=42"}})
        );
        native.pool().close().await;
    }
}

#[tokio::test]
async fn open_transform_breaker_does_not_create_sentinels() {
    use orch8_engine::circuit_breaker::CircuitBreakerRegistry;
    for encrypted in [false, true] {
        let breaker = Arc::new(CircuitBreakerRegistry::new(1, 60));
        let registry = builtins().with_circuit_breakers(breaker.clone());
        let Some((_backend, native, engine)) = engine(registry, encrypted).await else {
            return;
        };
        let id = start(&engine, "transform", json!({"value":42})).await;
        let tenant = engine.instance(id).await.tenant_id;
        breaker.record_failure(&tenant, "transform");
        assert!(breaker.check(&tenant, "transform").is_err());
        engine.tick().await;
        assert!(
            engine.storage.get_all_outputs(id).await.unwrap().is_empty(),
            "breaker cooldown must not persist an in-progress output"
        );
        native.pool().close().await;
    }
}

#[tokio::test]
async fn recovered_over_budget_run_fails_before_skipping_committed_output() {
    use orch8_storage::testing::backends::BackendKind;
    use orch8_types::output::BlockOutput;
    for kind in [
        BackendKind::Sqlite,
        BackendKind::EncryptedSqlite,
        BackendKind::Postgres,
        BackendKind::EncryptedPostgres,
    ] {
        let Some(backend) = TestBackend::open(kind).await else {
            continue;
        };
        let engine = TestEngine::builder()
            .storage(backend.storage.clone())
            .config(|config| config.max_steps_per_instance = 1)
            .build()
            .await;
        let sequence = SequenceBuilder::new("recovered-step-ceiling")
            .step("work", "noop")
            .build();
        engine.storage.create_sequence(&sequence).await.unwrap();
        let mut instance = InstanceBuilder::for_sequence(&sequence)
            .due_at(engine.now())
            .build();
        instance.context.runtime.total_steps_executed = 2;
        let id = engine.create(&instance).await;
        engine
            .storage
            .save_block_output(&BlockOutput {
                id: uuid::Uuid::now_v7(),
                instance_id: id,
                block_id: BlockId::new("work"),
                output: json!({"committed":true}),
                output_ref: None,
                output_size: 18,
                attempt: 0,
                created_at: engine.now(),
            })
            .await
            .unwrap();
        engine.tick().await;
        assert_eq!(
            engine.instance(id).await.state,
            InstanceState::Failed,
            "recovery may not complete an over-budget run whose last output already committed"
        );
    }
}
