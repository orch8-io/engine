use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use orch8_engine::Engine;
use orch8_engine::circuit_breaker::CircuitBreakerRegistry;
use orch8_engine::handlers::HandlerRegistry;
use orch8_storage::StorageBackend;
use orch8_types::config::EngineConfig;

pub(crate) static ENGINE_FAILED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

const PUSH_PRUNE_EVERY_TICKS: u32 = 600;

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_engine(
    storage: Arc<dyn StorageBackend>,
    config: &EngineConfig,
    shutdown: CancellationToken,
    cb_registry: Arc<CircuitBreakerRegistry>,
    engine_ready: Arc<std::sync::atomic::AtomicBool>,
    federation: Option<Arc<orch8_engine::federation::FederationClient>>,
    failover: Option<super::federation_wiring::FailoverSettings>,
    liveness: Option<Arc<orch8_engine::liveness::EngineLiveness>>,
    continuity_crypto: Option<Arc<orch8_api::ContinuityCrypto>>,
) -> tokio::task::JoinHandle<()> {
    let Some(failover) = failover else {
        return spawn_engine_now(
            storage,
            config,
            shutdown,
            cb_registry,
            engine_ready,
            federation,
            liveness,
            continuity_crypto,
        );
    };
    let config = config.clone();
    engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
    tokio::spawn(async move {
        let Some(epoch) = orch8_engine::failover::wait_until_active(
            storage.as_ref(),
            &failover.region,
            failover.poll,
            &shutdown,
        )
        .await
        else {
            return;
        };
        engine_ready.store(true, std::sync::atomic::Ordering::Relaxed);
        let watch_storage = Arc::clone(&storage);
        let watch_shutdown = shutdown.clone();
        let watcher = tokio::spawn(async move {
            orch8_engine::failover::watch(
                watch_storage.as_ref(),
                &failover.region,
                epoch,
                failover.poll,
                failover.blind_window,
                &watch_shutdown,
            )
            .await
        });
        let engine = spawn_engine_now(
            storage,
            &config,
            shutdown,
            cb_registry,
            engine_ready,
            federation,
            liveness,
            continuity_crypto,
        );
        let _ = engine.await;
        let _ = watcher.await;
    })
}

#[allow(clippy::too_many_arguments)]
fn spawn_engine_now(
    storage: Arc<dyn StorageBackend>,
    config: &EngineConfig,
    shutdown: CancellationToken,
    cb_registry: Arc<CircuitBreakerRegistry>,
    engine_ready: Arc<std::sync::atomic::AtomicBool>,
    federation: Option<Arc<orch8_engine::federation::FederationClient>>,
    liveness: Option<Arc<orch8_engine::liveness::EngineLiveness>>,
    continuity_crypto: Option<Arc<orch8_api::ContinuityCrypto>>,
) -> tokio::task::JoinHandle<()> {
    if let Some(client) = federation {
        let poller_storage = Arc::clone(&storage);
        let poller_cancel = shutdown.clone();
        tokio::spawn(async move {
            orch8_engine::federation::run_poller(
                poller_storage,
                client,
                std::time::Duration::from_secs(1),
                poller_cancel,
            )
            .await;
        });
    }
    let mut handlers = HandlerRegistry::new();
    orch8_engine::handlers::builtin::register_builtins(&mut handlers);
    let mut handlers = handlers
        .with_circuit_breakers(cb_registry)
        .with_embed_sandbox(
            orch8_engine::embed_sandbox::SandboxPolicy::from_config_list(
                &config.embed.sandbox_handlers,
            ),
        );
    if let Some(crypto) = continuity_crypto {
        handlers = handlers
            .with_provenance_signer(crypto.signing_key_id.clone(), crypto.signing_key.clone());
    }
    if config.alerts.enabled {
        let alert_storage = Arc::clone(&storage);
        let alert_config = config.alerts.clone();
        let alert_cancel = shutdown.clone();
        tokio::spawn(orch8_engine::supervise(
            "alerts",
            alert_cancel.clone(),
            move || {
                let alert_storage = Arc::clone(&alert_storage);
                let alert_config = alert_config.clone();
                let alert_cancel = alert_cancel.clone();
                async move {
                    orch8_engine::alerts::run_alert_loop(alert_storage, alert_config, alert_cancel)
                        .await;
                    tracing::info!("alert evaluator loop exited");
                }
            },
        ));
    }
    let mut engine = Engine::new(storage, config.engine.clone(), handlers, shutdown.clone())
        .with_wasm_prewarm_revisions(config.node.wasm_prewarm_revisions.clone());
    if let Some(liveness) = liveness {
        engine = engine.with_liveness(liveness);
    }

    tokio::spawn(async move {
        let outcome = tokio::spawn(async move { engine.run().await }).await;
        engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
        let unexpected = !shutdown.is_cancelled();
        match outcome {
            Ok(Ok(())) if !unexpected => {}
            Ok(Ok(())) => tracing::error!("engine stopped while the server was still running"),
            Ok(Err(e)) => tracing::error!(error = %e, "Engine tick loop exited with error"),
            Err(join_err) => tracing::error!(error = %join_err, "Engine task panicked"),
        }
        if unexpected {
            ENGINE_FAILED.store(true, std::sync::atomic::Ordering::SeqCst);
            shutdown.cancel();
        }
    })
}

pub(crate) fn spawn_push_outbox_worker(
    storage: Arc<dyn StorageBackend>,
    provider: Arc<dyn orch8_push::PushProvider>,
    crypto: Option<&orch8_api::ContinuityCrypto>,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let store: Arc<dyn orch8_push::PushOutboxStore> = storage;
    let concurrency = std::env::var("ORCH8_PUSH_CONCURRENCY")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .unwrap_or(orch8_push::DEFAULT_DELIVERY_CONCURRENCY);
    let worker = orch8_push::PushOutboxWorker::new(store, provider).with_concurrency(concurrency);
    let worker = match crypto {
        Some(crypto) => worker.with_wake_signer(
            format!("push-{}", crypto.signing_key_id),
            crypto.signing_key.clone(),
        ),
        None => worker,
    };
    let retention = chrono::Duration::days(7);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut ticks: u32 = 0;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = interval.tick() => {
                    let now = chrono::Utc::now();
                    tokio::select! {
                        () = shutdown.cancelled() => break,
                        result = worker.drain_once(now) => {
                            if let Err(error) = result {
                                tracing::warn!(%error, "push outbox drain failed");
                            }
                        }
                    }
                    if ticks.is_multiple_of(PUSH_PRUNE_EVERY_TICKS) {
                        match worker.prune_once(now, retention).await {
                            Ok(0) => {}
                            Ok(n) => tracing::debug!(pruned = n, "push outbox retention sweep"),
                            Err(error) => tracing::warn!(%error, "push outbox prune failed"),
                        }
                    }
                    ticks = ticks.wrapping_add(1);
                }
            }
        }
    })
}
