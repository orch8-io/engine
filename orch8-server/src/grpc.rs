use std::sync::Arc;

use anyhow::Context;
#[cfg(unix)]
use tokio::signal::unix::SignalKind;
use tokio_util::sync::CancellationToken;

use orch8_engine::circuit_breaker::CircuitBreakerRegistry;
use orch8_grpc::Orch8ServiceServer;
use orch8_grpc::service::Orch8GrpcService;
use orch8_storage::StorageBackend;
use orch8_types::config::EngineConfig;

use super::GrpcSurface;

pub(crate) const GRPC_MAX_MESSAGE_BYTES: usize = 10 * 1024 * 1024 + 64 * 1024;
const GRPC_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const GRPC_CONCURRENCY_PER_CONNECTION: usize = 256;
const GRPC_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);
const GRPC_KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const GRPC_MAX_CONNECTION_AGE: std::time::Duration = std::time::Duration::from_secs(60 * 60);
const GRPC_MAX_CONNECTION_AGE_GRACE: std::time::Duration = std::time::Duration::from_secs(5 * 60);

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) async fn spawn_grpc_server(
    storage: Arc<dyn StorageBackend>,
    config: &EngineConfig,
    shutdown: CancellationToken,
    root_key_digest: Option<[u8; 32]>,
    require_tenant: bool,
    engine_ready: Arc<std::sync::atomic::AtomicBool>,
    surface: GrpcSurface,
    continuity_crypto: Option<Arc<orch8_api::ContinuityCrypto>>,
    circuit_breakers: Option<Arc<CircuitBreakerRegistry>>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let grpc_addr: std::net::SocketAddr = config
        .api
        .grpc_addr
        .parse()
        .context("Invalid gRPC listen address")?;

    let listener = tokio::net::TcpListener::bind(grpc_addr)
        .await
        .context("Failed to bind gRPC listener")?;

    let tls_paths = [
        config.api.grpc_tls_cert_path.as_str(),
        config.api.grpc_tls_key_path.as_str(),
        config.api.grpc_tls_client_ca_path.as_str(),
    ];
    let configured_tls_paths = tls_paths.iter().filter(|path| !path.is_empty()).count();
    if configured_tls_paths != 0 && configured_tls_paths != tls_paths.len() {
        anyhow::bail!(
            "gRPC mTLS requires grpc_tls_cert_path, grpc_tls_key_path, and grpc_tls_client_ca_path"
        );
    }
    if configured_tls_paths == 0 && !config.api.grpc_mtls_identities.trim().is_empty() {
        anyhow::bail!("grpc_mtls_identities requires gRPC mTLS transport configuration");
    }
    let workload_identities =
        orch8_grpc::auth::WorkloadIdentityRegistry::from_json(&config.api.grpc_mtls_identities)
            .map_err(anyhow::Error::msg)
            .context("Invalid grpc_mtls_identities")?;
    let (mut tls_reloader, tls_config) = if configured_tls_paths == tls_paths.len() {
        let (reloader, tls_config) = super::tls_reload::TlsReloader::load(
            &config.api.grpc_tls_cert_path,
            &config.api.grpc_tls_key_path,
            &config.api.grpc_tls_client_ca_path,
        )
        .await?;
        (Some(reloader), Some(tls_config))
    } else {
        (None, None)
    };
    let tls_reload_interval =
        std::time::Duration::from_secs(config.api.grpc_tls_reload_interval_secs);

    let mut grpc_service =
        Orch8GrpcService::with_max_context_bytes(storage.clone(), config.engine.max_context_bytes)
            .with_shutdown(shutdown.clone())
            .with_engine_ready(engine_ready.clone())
            .with_worker_completion_services(super::browser_output_max_bytes(), circuit_breakers);
    if let Some(crypto) = continuity_crypto {
        grpc_service = grpc_service
            .with_provenance_signer(crypto.signing_key_id.clone(), crypto.signing_key.clone());
    }
    let mut auth_layer =
        orch8_grpc::auth::GrpcAuthLayer::new(storage, root_key_digest, require_tenant)
            .with_workload_identities(workload_identities);
    auth_layer = match surface {
        GrpcSurface::Full => auth_layer,
        GrpcSurface::Executor => auth_layer.with_allowed_rpc_paths(super::EXECUTOR_GRPC_RPCS),
        GrpcSurface::ContinuityGateway => {
            auth_layer.with_allowed_rpc_paths(super::GATEWAY_GRPC_RPCS)
        }
        GrpcSurface::Disabled => anyhow::bail!("disabled gRPC surface cannot be spawned"),
    };
    let build_server = |tls: Option<tonic::transport::ServerTlsConfig>| {
        let mut server = tonic::transport::Server::builder()
            .timeout(GRPC_REQUEST_TIMEOUT)
            .concurrency_limit_per_connection(GRPC_CONCURRENCY_PER_CONNECTION)
            .http2_keepalive_interval(Some(GRPC_KEEPALIVE_INTERVAL))
            .http2_keepalive_timeout(Some(GRPC_KEEPALIVE_TIMEOUT))
            .max_connection_age(GRPC_MAX_CONNECTION_AGE)
            .max_connection_age_grace(GRPC_MAX_CONNECTION_AGE_GRACE);
        if let Some(tls) = tls {
            server = server
                .tls_config(tls)
                .context("Invalid gRPC mTLS certificate material")?;
        }
        anyhow::Ok(server)
    };
    let service = Orch8ServiceServer::new(grpc_service)
        .max_decoding_message_size(GRPC_MAX_MESSAGE_BYTES)
        .max_encoding_message_size(GRPC_MAX_MESSAGE_BYTES);
    let std_listener = listener.into_std().context("gRPC listener")?;
    let serve = move |tls: Option<tonic::transport::ServerTlsConfig>,
                      stop: CancellationToken|
          -> anyhow::Result<
        tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    > {
        let server = build_server(tls)?;
        let listener = tokio::net::TcpListener::from_std(std_listener.try_clone()?)?;
        let auth_layer = auth_layer.clone();
        let service = service.clone();
        Ok(tokio::spawn(async move {
            server
                .layer(auth_layer)
                .add_service(service)
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    async move { stop.cancelled().await },
                )
                .await
        }))
    };
    let mut generation_stop = shutdown.child_token();
    let mut current = serve(tls_config, generation_stop.clone())?;
    let handle = tokio::spawn(async move {
        tracing::info!("gRPC server listening on {}", grpc_addr);
        #[cfg(unix)]
        let mut sighup = tokio::signal::unix::signal(SignalKind::hangup()).ok();
        loop {
            let reload_enabled = tls_reloader.is_some();
            let tick = async {
                if reload_enabled && !tls_reload_interval.is_zero() {
                    tokio::time::sleep(tls_reload_interval).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            #[cfg(unix)]
            let hup = async {
                match sighup.as_mut() {
                    Some(s) if reload_enabled => {
                        s.recv().await;
                    }
                    _ => std::future::pending::<()>().await,
                }
            };
            #[cfg(not(unix))]
            let hup = std::future::pending::<()>();
            tokio::select! {
                result = &mut current => {
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            tracing::error!(error = %e, "gRPC server error");
                            engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "gRPC server task failed");
                            engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                    return;
                }
                () = tick => {}
                () = hup => tracing::info!("SIGHUP: checking gRPC TLS material"),
            }
            let Some(reloader) = tls_reloader.as_mut() else {
                continue;
            };
            let Some(new_tls) = reloader.poll().await else {
                continue;
            };
            let next_stop = shutdown.child_token();
            match serve(Some(new_tls), next_stop.clone()) {
                Ok(next) => {
                    tracing::info!("gRPC TLS material changed; serving with the new certificate");
                    generation_stop.cancel();
                    let old = std::mem::replace(&mut current, next);
                    generation_stop = next_stop;
                    tokio::spawn(async move {
                        if let Ok(Err(e)) = old.await {
                            tracing::warn!(error = %e, "previous gRPC generation ended with error");
                        }
                    });
                }
                Err(e) => tracing::warn!(error = %e, "gRPC TLS reload failed; keeping current"),
            }
        }
    });
    Ok(handle)
}
