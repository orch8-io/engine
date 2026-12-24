use tokio_util::sync::CancellationToken;

pub(crate) async fn begin_http_drain(
    shutdown: CancellationToken,
    engine_ready: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    shutdown.cancelled().await;
    engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
    tracing::info!("Shutting down gracefully...");
}

pub(crate) async fn serve_with_shutdown(
    http: impl std::future::Future<Output = std::io::Result<()>>,
    shutdown: &CancellationToken,
    engine_ready: &std::sync::atomic::AtomicBool,
    services: impl std::future::Future<Output = ()>,
    telemetry: impl std::future::Future<Output = ()>,
    budget: tokio::time::Duration,
) -> std::io::Result<()> {
    let mut http = std::pin::pin!(http);
    let served = tokio::select! {
        result = &mut http => Some(result),
        () = shutdown.cancelled() => None,
    };
    let deadline = tokio::time::Instant::now() + budget;
    engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
    shutdown.cancel();
    finish_process_drain(
        deadline,
        async {
            match served {
                Some(result) => result,
                None => http.await,
            }
        },
        services,
        telemetry,
    )
    .await
}

pub(crate) async fn finish_process_drain(
    deadline: tokio::time::Instant,
    http: impl std::future::Future<Output = std::io::Result<()>>,
    services: impl std::future::Future<Output = ()>,
    telemetry: impl std::future::Future<Output = ()>,
) -> std::io::Result<()> {
    let mut http_result = None;
    let mut services_drained = false;
    if tokio::time::timeout_at(deadline, async {
        tokio::join!(async { http_result = Some(http.await) }, async {
            services.await;
            services_drained = true;
        });
        telemetry.await;
    })
    .await
    .is_err()
    {
        tracing::warn!(
            http_drained = http_result.is_some(),
            services_drained,
            "Process shutdown deadline elapsed"
        );
    }
    http_result.unwrap_or(Ok(()))
}

pub(crate) async fn drain_shutdown(
    engine_handle: Option<tokio::task::JoinHandle<()>>,
    grpc_handle: Option<tokio::task::JoinHandle<()>>,
    push_outbox_handle: Option<tokio::task::JoinHandle<()>>,
    managed_control_handle: Option<tokio::task::JoinHandle<()>>,
    flush_breakers: impl std::future::Future<Output = ()>,
    drain_timeout: tokio::time::Duration,
) {
    let mut phase = "service tasks";
    if tokio::time::timeout(drain_timeout, async {
        let wait = |handle: Option<tokio::task::JoinHandle<()>>| async move {
            if let Some(handle) = handle {
                handle.await
            } else {
                Ok(())
            }
        };
        let (engine_result, grpc_result, push_result, managed_result) = tokio::join!(
            wait(engine_handle),
            wait(grpc_handle),
            wait(push_outbox_handle),
            wait(managed_control_handle)
        );
        for (service, result) in [
            ("engine", engine_result),
            ("gRPC", grpc_result),
            ("push outbox", push_result),
            ("managed control", managed_result),
        ] {
            if let Err(error) = result {
                tracing::error!(%error, %service, "service task failed while draining shutdown");
            }
        }
        phase = "circuit-breaker persistence";
        flush_breakers.await;
    })
    .await
    .is_err()
    {
        tracing::warn!(%phase, ?drain_timeout, "Shutdown drain timed out, forcing exit");
    }
}
