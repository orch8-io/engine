#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::sync::Arc;

use anyhow::Context;
use base64::Engine as _;
use clap::Parser;
#[cfg(unix)]
use tokio::signal::unix::SignalKind;
use tokio_util::sync::CancellationToken;

use axum::extract::DefaultBodyLimit;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use orch8_api::openapi::ApiDoc;
use orch8_api::{API_V1_PREFIX, AppState, build_router};
use orch8_engine::circuit_breaker::CircuitBreakerRegistry;
use orch8_storage::artifacts::{ObjectArtifactStore, S3Config};
use orch8_storage::postgres::PostgresStorage;
use orch8_storage::sqlite::SqliteStorage;
use orch8_storage::{InstanceStore, StorageBackend};
use orch8_types::config::EngineConfig;
use orch8_types::config::NodeRole;

mod config_loader;
mod cors;
mod engine_spawn;
mod federation_wiring;
mod grpc;
mod managed_control;
mod observability;
mod remote_executor;
mod shutdown;
mod telemetry;
mod tls_reload;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GrpcSurface {
    Full,
    Executor,
    ContinuityGateway,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
struct NodeAssembly {
    full_api: bool,
    continuity_gateway: bool,
    public_webhooks: bool,
    engine: bool,
    push_outbox: bool,
    grpc: GrpcSurface,
}

const EXECUTOR_GRPC_RPCS: &[&str] = &[
    "/orch8.Orch8Service/Health",
    "/orch8.Orch8Service/PollTasks",
    "/orch8.Orch8Service/CompleteTask",
    "/orch8.Orch8Service/FailTask",
    "/orch8.Orch8Service/HeartbeatTask",
    // The worker client always releases over unary ReleaseTask (the stream
    // has no release frame).
    "/orch8.Orch8Service/ReleaseTask",
    "/orch8.Orch8Service/WorkerStream",
    "/orch8.Orch8Service/ArtifactTransfer",
    "/orch8.Orch8Service/IngestTelemetryBatch",
];

const GATEWAY_GRPC_RPCS: &[&str] = &[
    "/orch8.Orch8Service/Health",
    "/orch8.Orch8Service/ArtifactTransfer",
];

impl NodeAssembly {
    const fn for_role(role: NodeRole) -> Self {
        match role {
            NodeRole::AllInOne => Self {
                full_api: true,
                continuity_gateway: false,
                public_webhooks: true,
                engine: true,
                push_outbox: true,
                grpc: GrpcSurface::Full,
            },
            NodeRole::Control => Self {
                full_api: true,
                continuity_gateway: false,
                public_webhooks: true,
                engine: false,
                push_outbox: true,
                grpc: GrpcSurface::Full,
            },
            NodeRole::Executor => Self {
                full_api: false,
                continuity_gateway: false,
                public_webhooks: false,
                engine: true,
                push_outbox: false,
                grpc: GrpcSurface::Executor,
            },
            NodeRole::Gateway => Self {
                full_api: false,
                continuity_gateway: true,
                public_webhooks: false,
                engine: false,
                push_outbox: false,
                grpc: GrpcSurface::ContinuityGateway,
            },
            NodeRole::Edge => Self {
                full_api: false,
                continuity_gateway: false,
                public_webhooks: false,
                engine: true,
                push_outbox: false,
                grpc: GrpcSurface::Disabled,
            },
        }
    }
}

fn automatic_startup_preflight(
    config: &EngineConfig,
    assembly: NodeAssembly,
) -> anyhow::Result<()> {
    let mut errors = config.validate().err().unwrap_or_default();
    if config.database.url.is_empty() {
        errors.push("database.url must be configured for startup".into());
    }
    let http_addr = config.api.http_addr.parse::<std::net::SocketAddr>();
    let grpc_addr = config.api.grpc_addr.parse::<std::net::SocketAddr>();
    if let Err(error) = &http_addr {
        errors.push(format!("api.http_addr is invalid: {error}"));
    }
    if assembly.grpc != GrpcSurface::Disabled {
        if let Err(error) = &grpc_addr {
            errors.push(format!("api.grpc_addr is invalid: {error}"));
        }
        if http_addr.as_ref().ok() == grpc_addr.as_ref().ok() && http_addr.is_ok() {
            errors.push("api.http_addr and api.grpc_addr must use different sockets".into());
        }
    }

    let tls_paths = [
        (
            "api.grpc_tls_cert_path",
            config.api.grpc_tls_cert_path.as_str(),
        ),
        (
            "api.grpc_tls_key_path",
            config.api.grpc_tls_key_path.as_str(),
        ),
        (
            "api.grpc_tls_client_ca_path",
            config.api.grpc_tls_client_ca_path.as_str(),
        ),
    ];
    let configured_tls_paths = tls_paths
        .iter()
        .filter(|(_, path)| !path.is_empty())
        .count();
    if configured_tls_paths != 0 && configured_tls_paths != tls_paths.len() {
        errors.push("gRPC TLS requires certificate, private key, and client CA paths".into());
    } else if configured_tls_paths == tls_paths.len() {
        for (field, path) in tls_paths {
            match std::fs::metadata(path) {
                Ok(metadata) if metadata.is_file() && metadata.len() > 0 => {}
                Ok(_) => errors.push(format!("{field} must reference a non-empty regular file")),
                Err(error) => errors.push(format!("{field} cannot be read at {path:?}: {error}")),
            }
        }
    }
    if let Err(error) =
        orch8_grpc::auth::WorkloadIdentityRegistry::from_json(&config.api.grpc_mtls_identities)
    {
        errors.push(format!("api.grpc_mtls_identities is invalid: {error}"));
    }

    if config.telemetry.otlp_enabled() {
        let valid = config
            .telemetry
            .otlp_endpoint
            .parse::<http::Uri>()
            .is_ok_and(|uri| {
                matches!(uri.scheme_str(), Some("http" | "https")) && uri.authority().is_some()
            });
        if !valid {
            errors.push("telemetry.otlp_endpoint must be an absolute HTTP(S) URI".into());
        }
    }
    if let Ok(encoded) = std::env::var("ORCH8_FEDERATION_PEERS")
        && let Err(error) = parse_federation_peers(&encoded)
    {
        errors.push(format!("ORCH8_FEDERATION_PEERS is invalid: {error}"));
    }
    let mobile_sync_enabled = std::env::var("ORCH8_MOBILE_SYNC_ENABLED")
        .is_ok_and(|value| matches!(value.as_str(), "1" | "true"));
    if mobile_sync_enabled && !assembly.full_api {
        errors.push("ORCH8_MOBILE_SYNC_ENABLED requires an all_in_one or control node".into());
    }

    if errors.is_empty() {
        Ok(())
    } else {
        anyhow::bail!(
            "automatic startup preflight failed:\n  - {}",
            errors.join("\n  - ")
        )
    }
}

#[derive(Parser)]
#[command(
    name = "orch8",
    version,
    about = "Orch8.io — Durable Task Sequencing Engine"
)]
struct Cli {
    /// Path to the TOML configuration file.
    #[arg(short, long, default_value = "orch8.toml")]
    config: String,

    /// Acknowledge running without API-key auth AND without encryption at
    /// rest (L-6: shorthand for --insecure-auth --insecure-storage together).
    /// Without one of these flags, startup fails when no API key or no
    /// encryption key is configured. Intended for local development only.
    #[arg(long)]
    insecure: bool,

    /// Acknowledge running without API-key auth specifically. Lets an
    /// operator accept that risk alone without also having to accept
    /// unencrypted storage (which --insecure would force).
    #[arg(long)]
    insecure_auth: bool,

    /// Acknowledge running without encryption at rest specifically. Lets an
    /// operator accept that risk alone without also having to accept
    /// unauthenticated endpoints (which --insecure would force).
    #[arg(long)]
    insecure_storage: bool,
}

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(run());
    // A blocking task that outlives the process drain must not extend it when
    // dropping the runtime. Normal service and telemetry joins are in run().
    runtime.shutdown_background();
    result
}

#[allow(clippy::too_many_lines)]
async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();
    // L-6: --insecure is shorthand for accepting both risks; the two
    // specific flags let an operator accept just one.
    let insecure_auth = cli.insecure || cli.insecure_auth;
    let insecure_storage = cli.insecure || cli.insecure_storage;

    // Load configuration: TOML file (optional) -> env vars -> defaults.
    // This is synchronous filesystem I/O; run it off the async runtime thread.
    let config_path = cli.config.clone();
    let mut config = tokio::task::spawn_blocking(move || config_loader::load_config(&config_path))
        .await
        .context("config loader panicked")??;
    // Hybrid: an executor joined to a managed engine without a database of
    // its own claims work over the worker protocol. It needs neither a
    // database, an API key, nor an encryption key (it stores nothing).
    if config.is_remote_executor() {
        return remote_executor::run(config).await;
    }
    let assembly = NodeAssembly::for_role(config.node.role);
    automatic_startup_preflight(&config, assembly)?;
    // Reject an unsafe auth configuration before any side effect (storage
    // connect + migrations, managed-control session, listeners).
    validate_auth_config(
        !config.api.api_key.is_empty(),
        config.api.require_tenant_header,
        insecure_auth,
        &config.api.cors_origins,
    )?;
    orch8_engine::alerts::validate_config(&config.alerts)
        .map_err(|e| anyhow::anyhow!("invalid [alerts] config: {e}"))?;
    // Magic links / public progress URLs are built from this base.
    orch8_engine::handlers::approval_links::set_public_base_url(&config.api.public_url);
    let managed_control = if config.node.managed_control_endpoint.is_empty() {
        None
    } else {
        let runtime_id = uuid::Uuid::parse_str(&config.node.managed_control_runtime_id)
            .map(orch8_types::continuity::RuntimeId::from_uuid)
            .context("invalid managed control runtime id")?;
        Some(managed_control::ManagedControlConfig {
            endpoint: config.node.managed_control_endpoint.clone(),
            api_key: config.node.managed_control_api_key.clone(),
            tenant_id: config.node.managed_control_tenant_id.clone(),
            worker_id: config.node.managed_control_worker_id.clone(),
            runtime_id,
            region: (!config.node.region.trim().is_empty()).then(|| config.node.region.clone()),
            kind: if config.node.role == NodeRole::Edge {
                orch8_types::continuity::RuntimeKind::Edge
            } else {
                orch8_types::continuity::RuntimeKind::Server
            },
            ca_pem: None,
            headers: config.node.managed_control_headers.clone(),
        })
    };
    config.node.managed_control_api_key = orch8_types::SecretString::default();

    // Initialize OTLP trace export (no-op unless ORCH8_OTLP_ENDPOINT /
    // [telemetry] otlp_endpoint is set) and logging.
    let otel = observability::init_observability(&config)?;
    check_browser_session_signer(&config)?;

    observability::print_startup_banner(&config, insecure_auth, insecure_storage);

    // Connect to storage backend.
    // Validate keys and vault before storage can permanently fence legacy writers.
    let wrap = prepare_encryption(&config, insecure_storage)?;
    let storage = wrap(init_storage(&config).await?);

    // Wire the step-log sink: in-process handler logs captured by StepLogLayer
    // are persisted here when their `orch8.step` span closes.
    orch8_engine::step_logs::init_step_log_sink(std::sync::Arc::clone(&storage));

    // Install Prometheus metrics recorder.
    let metrics_state = observability::init_prometheus()?;

    // Graceful shutdown token. Shared with HTTP, gRPC, engine, and any long-lived
    // request handlers (SSE streams) via `AppState`.
    let shutdown_token = CancellationToken::new();
    let managed_control_handle =
        managed_control.map(|managed| managed_control::spawn(managed, shutdown_token.clone()));
    // Metadata-only run export to a managed cloud; bounded and non-blocking.
    let _cloud_observability = orch8_engine::cloud_observability::spawn(
        &config.cloud_observability,
        storage.clone(),
        shutdown_token.clone(),
    )
    .map_err(|e| anyhow::anyhow!("invalid [cloud_observability] config: {e}"))?;
    config.cloud_observability.api_key = orch8_types::SecretString::default();

    // Inject storage so `Open` transitions survive process restarts, then
    // rehydrate any previously persisted rows. Load failures are non-fatal —
    // the registry logs and boots with an empty in-memory state.
    let cb_registry = Arc::new(
        CircuitBreakerRegistry::new(
            config.circuit_breaker.failure_threshold.max(1),
            config.circuit_breaker.cooldown_secs.max(1),
        )
        .with_storage(storage.clone()),
    );
    cb_registry.load_from_storage().await;

    // cb_registry is already inside app_state.circuit_breakers below.
    // Build HTTP router. `AppState` carries the breaker registry so the
    // worker-task HTTP handlers (`/workers/tasks/{id}/complete` and `/fail`)
    // can roll external-worker success/failure into the same registry the
    // scheduler and inspection API share.
    // Shared engine-liveness flag: `/health/ready` reads it, the engine task
    // clears it on exit so the server stops reporting ready if the scheduler dies.
    let engine_ready = Arc::new(std::sync::atomic::AtomicBool::new(true));
    // Tick heartbeat shared by the engine and the health probes (I-H11).
    let engine_liveness = assembly.engine.then(|| {
        Arc::new(orch8_engine::liveness::EngineLiveness::new(
            std::time::Duration::from_millis(config.engine.tick_interval_ms),
            std::time::Duration::from_secs(config.engine.liveness_stale_secs),
        ))
    });

    orch8_api::federation::init_allow_http_peers_from_env();

    let mut app_state = build_app_state(
        storage.clone(),
        &config,
        shutdown_token.clone(),
        cb_registry.clone(),
        engine_ready.clone(),
    )?;
    app_state.engine_liveness.clone_from(&engine_liveness);
    let federation_client =
        federation_wiring::federation_client(app_state.continuity_crypto.as_deref());
    let push_outbox_handle = assembly.push_outbox.then(|| {
        engine_spawn::spawn_push_outbox_worker(
            storage.clone(),
            app_state.push_provider.clone(),
            app_state.continuity_crypto.as_deref(),
            shutdown_token.clone(),
        )
    });
    let cors = cors::build_cors_layer(&config.api.cors_origins, &config.embed.allowed_origins);
    let require_tenant = config.api.require_tenant_header;
    let has_api_key = !config.api.api_key.is_empty();

    // Precompute the root-key digest once, then drop the cleartext key from
    // the long-lived config so the secret does not sit in memory for the
    // whole process lifetime. The digest is moved into the HTTP middleware
    // and gRPC interceptor; every later consumer uses the digest or the
    // `has_api_key` flag captured above (the startup banner already ran).
    let root_key_digest = has_api_key
        .then(|| orch8_types::auth::precompute_secret_digest(config.api.api_key.expose()));
    config.api.api_key = orch8_types::SecretString::default();

    // Spawn gRPC + signal handler before the HTTP middleware closure takes
    // ownership of the root-key digest.
    let grpc_handle = if assembly.grpc == GrpcSurface::Disabled {
        None
    } else {
        Some(
            grpc::spawn_grpc_server(
                storage.clone(),
                &config,
                shutdown_token.clone(),
                root_key_digest,
                require_tenant,
                engine_ready.clone(),
                assembly.grpc,
                app_state.continuity_crypto.clone(),
                app_state.circuit_breakers.clone(),
            )
            .await?,
        )
    };
    spawn_signal_handler(shutdown_token.clone())?;

    // Storage handle for the auth middleware: per-tenant API keys are resolved
    // by hash against the database.
    let auth_storage = storage.clone();
    let metrics_auth_storage = storage.clone();
    let mut protected_app = if assembly.full_api {
        // Circuit-breaker routes are server-owned because they share the live
        // scheduler registry. Full control surfaces retain versioned and
        // deprecated legacy mounts. Operational endpoints are assembled
        // separately below so they do not require a tenant header.
        let cb_routes = orch8_api::circuit_breakers::routes().with_state(app_state.clone());
        build_router(app_state.clone())
            .nest(API_V1_PREFIX, cb_routes.clone())
            .merge(orch8_api::mark_unversioned_deprecated(cb_routes))
    } else if assembly.continuity_gateway {
        orch8_api::build_continuity_gateway_router(app_state.clone())
    } else {
        axum::Router::new()
    };
    let rate_limiter = orch8_api::rate_limit::RateLimiter::new();
    protected_app = protected_app
        .layer(axum::middleware::from_fn_with_state(
            rate_limiter,
            orch8_api::rate_limit::rate_limit_middleware,
        ))
        .layer(axum::middleware::from_fn(move |req, next| {
            orch8_api::auth::tenant_middleware(require_tenant, req, next)
        }))
        .layer(axum::middleware::from_fn(move |req, next| {
            orch8_api::auth::api_key_middleware(auth_storage.clone(), root_key_digest, req, next)
        }));
    if assembly.full_api || assembly.continuity_gateway {
        // Signature-authenticated federation transport: the peer's envelope
        // is the credential, so it sits outside API-key/tenant middleware.
        protected_app = protected_app
            .merge(orch8_api::federation::inbound_routes().with_state(app_state.clone()));
    }
    if assembly.public_webhooks {
        protected_app =
            protected_app.merge(orch8_api::webhooks::public_routes().with_state(app_state.clone()));
        // Token-authenticated public surfaces: approval magic links, the
        // Slack interactivity endpoint, and public progress links.
        protected_app =
            protected_app.merge(orch8_api::public_routes().with_state(app_state.clone()));
    }
    let operational_app = if assembly.full_api {
        orch8_api::metrics::routes()
            .with_state(metrics_state)
            .layer(axum::middleware::from_fn(move |req, next| {
                orch8_api::auth::api_key_middleware(
                    metrics_auth_storage.clone(),
                    root_key_digest,
                    req,
                    next,
                )
            }))
            .merge(SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", ApiDoc::openapi()))
    } else {
        axum::Router::new()
    };
    let mut app = protected_app
        // Prometheus authenticates with the deployment key, but metrics are
        // operational rather than tenant-scoped and must not require
        // X-Tenant-Id. OpenAPI is public so Swagger's browser-side fetch works
        // in secured deployments without embedding secrets in the UI.
        .merge(operational_app)
        // Health probes stay public for every role and reveal no route surface.
        .merge(orch8_api::health::routes().with_state(app_state.clone()))
        .layer(axum::middleware::from_fn(
            orch8_api::request_id::request_id_middleware,
        ))
        .layer(cors)
        .layer(axum::middleware::map_response(
            |mut response: axum::response::Response| async move {
                let headers = response.headers_mut();
                headers
                    .entry("x-content-type-options")
                    .or_insert("nosniff".parse().unwrap());
                headers
                    .entry("x-frame-options")
                    .or_insert("DENY".parse().unwrap());
                response
            },
        ));

    // Apply global body limit to prevent OOM from multi-GB JSON payloads.
    // Individual routes (e.g. webhooks) may override with their own limit.
    app = app
        .layer(DefaultBodyLimit::max(10 * 1024 * 1024))
        // Bound slow request-body uploads without timing out long-lived SSE
        // response streams. A blanket response TimeoutLayer would terminate
        // valid event streams, while this layer only governs inbound bodies.
        .layer(tower_http::timeout::RequestBodyTimeoutLayer::new(
            std::time::Duration::from_secs(30),
        ));

    // Apply global concurrency limit if configured (caps in-flight requests).
    if config.api.max_concurrent_requests > 0 {
        let limit = config.api.max_concurrent_requests;
        tracing::info!(max_concurrent = limit, "API concurrency limiting enabled");
        #[allow(clippy::cast_possible_truncation)]
        let concurrency_limit = limit.min(usize::MAX as u64) as usize;
        app = app.layer(tower::limit::ConcurrencyLimitLayer::new(concurrency_limit));
    }

    // Start HTTP server.
    let http_addr: std::net::SocketAddr = config
        .api
        .http_addr
        .parse()
        .context("Invalid HTTP listen address")?;

    let listener = tokio::net::TcpListener::bind(http_addr)
        .await
        .context("Failed to bind HTTP listener")?;

    tracing::info!(
        "Health endpoints: http://{}/health/live, /health/ready",
        http_addr
    );

    let failover = federation_wiring::failover_from_env()?;
    let engine_handle = assembly.engine.then(|| {
        engine_spawn::spawn_engine(
            storage.clone(),
            &config,
            shutdown_token.clone(),
            cb_registry.clone(),
            engine_ready.clone(),
            federation_client.clone(),
            failover.clone(),
            engine_liveness.clone(),
            app_state.continuity_crypto.clone(),
        )
    });

    tracing::info!("Engine ready");

    let http = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown::begin_http_drain(
        shutdown_token.clone(),
        engine_ready.clone(),
    ));
    let budget = tokio::time::Duration::from_secs(30);
    shutdown::serve_with_shutdown(
        std::future::IntoFuture::into_future(http),
        &shutdown_token,
        &engine_ready,
        shutdown::drain_shutdown(
            engine_handle,
            grpc_handle,
            push_outbox_handle,
            managed_control_handle,
            cb_registry.flush(),
            budget,
        ),
        otel.shutdown(),
        budget,
    )
    .await
    .context("HTTP server error")?;
    if engine_spawn::ENGINE_FAILED.load(std::sync::atomic::Ordering::SeqCst) {
        // L2-01/L2-04: the engine stopped (panic, startup failure, or an
        // unexpected return) while the server was still up. Exit non-zero so
        // the orchestrator restarts the process instead of leaving a node
        // that serves the API but executes nothing.
        anyhow::bail!("engine stopped unexpectedly; exiting so the process is restarted");
    }
    tracing::info!("Shutdown complete");
    Ok(())
}

fn embed_origins_is_wildcard(embed_origins: &str) -> bool {
    embed_origins.split(',').any(|o| o.trim() == "*")
}

/// Embed tokens + license. An invalid embed secret refuses to start (never
/// a silent disable); a bad license only logs (soft enforcement).
fn build_embedded_runtime(
    config: &EngineConfig,
) -> anyhow::Result<Arc<orch8_api::embed::EmbeddedRuntime>> {
    let embedded = Arc::new(
        orch8_api::embed::EmbeddedRuntime::from_config(&config.embed, &config.license)
            .map_err(|error| anyhow::anyhow!("invalid embed configuration: {error}"))?,
    );
    if embedded.signer.is_some() && embed_origins_is_wildcard(&config.embed.allowed_origins) {
        tracing::warn!(
            "[embed] allowed_origins contains '*': any website (including sandboxed `null` \
             origins) may call /api/v1/embed/* from a browser. Embed tokens are bearer \
             credentials, so a leaked token is usable from any page; list your product's \
             origins explicitly."
        );
    }
    let license = embedded.license.info(chrono::Utc::now());
    tracing::info!(
        embed = embedded.signer.is_some(),
        embed_origins = embedded.allowed_origins.len(),
        license = ?license.status,
        edition = license.edition.as_deref().unwrap_or("-"),
        "embedded surface configured"
    );
    Ok(embedded)
}

/// `ORCH8_MOBILE_SYNC_ENABLED` and the opt-in
/// `ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS`, logged.
fn mobile_sync_flags() -> (bool, bool) {
    let flag = |name: &str| std::env::var(name).is_ok_and(|v| v == "true" || v == "1");
    let enabled = flag("ORCH8_MOBILE_SYNC_ENABLED");
    let resolve_credentials = flag("ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS");
    if enabled {
        tracing::info!("Mobile sync endpoints enabled");
    }
    if enabled && resolve_credentials {
        tracing::warn!(
            "ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS is on: any API key with the `device` \
             capability — a credential that ships inside mobile apps — can have the server \
             resolve tenant credentials:// secrets through /mobile/sync step_delegations and \
             read them back in plaintext. Turn it off unless a legacy client still needs it"
        );
    }
    (enabled, resolve_credentials)
}

fn build_app_state(
    storage: Arc<dyn StorageBackend>,
    config: &EngineConfig,
    shutdown: CancellationToken,
    cb_registry: Arc<CircuitBreakerRegistry>,
    engine_ready: Arc<std::sync::atomic::AtomicBool>,
) -> anyhow::Result<AppState> {
    let (mobile_sync_enabled, mobile_sync_resolve_credentials) = mobile_sync_flags();

    // Build the push provider from ORCH8_APNS_* / ORCH8_FCM_* env vars. With
    // nothing configured this is the Noop provider: the outbox worker then
    // sends nothing and the API stops enqueueing wakes (devices still poll).
    let (apns, fcm) = orch8_push::configs_from_env()
        .map_err(|e| anyhow::anyhow!("invalid push provider configuration: {e}"))?;
    let push_provider: Arc<dyn orch8_push::PushProvider> = Arc::from(
        orch8_push::create_provider(apns, fcm)
            .map_err(|e| anyhow::anyhow!("failed to initialize push provider: {e}"))?,
    );
    if push_provider.is_configured() {
        tracing::info!("Push provider configured");
    }

    let env_key = std::env::var("ORCH8_ENCRYPTION_KEY").unwrap_or_default();
    let master_key = if config.engine.encryption_key.is_empty() {
        env_key.as_str()
    } else {
        config.engine.encryption_key.expose()
    };
    let continuity_crypto = if master_key.is_empty() {
        None
    } else {
        match orch8_api::ContinuityCrypto::from_master_key(master_key) {
            Ok(crypto) => Some(Arc::new(crypto)),
            Err(error) => {
                // `prepare_encryption` already validated this key during startup,
                // so this is unreachable today — but the two key-resolution
                // sites are independent; degrade to "continuity disabled"
                // instead of panicking if they ever diverge.
                tracing::error!(%error, "invalid master encryption key; continuity crypto disabled");
                None
            }
        }
    };
    let federation_peers = configured_federation_peers();

    let mut trusted_signing_keys = std::collections::BTreeMap::new();
    if let Some(crypto) = continuity_crypto.as_ref() {
        trusted_signing_keys.insert(
            crypto.signing_key_id.clone(),
            base64::engine::general_purpose::STANDARD
                .encode(crypto.signing_key.verifying_key().to_bytes()),
        );
    }
    if let Ok(encoded) = std::env::var("ORCH8_CONTINUITY_TRUSTED_SIGNING_KEYS_JSON") {
        let historical: std::collections::BTreeMap<String, String> = serde_json::from_str(&encoded)
            .context(
                "invalid ORCH8_CONTINUITY_TRUSTED_SIGNING_KEYS_JSON; expected a JSON object",
            )?;
        for (key_id, public_key) in historical {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(&public_key)
                .with_context(|| format!("trusted signing key {key_id} is not valid base64"))?;
            if decoded.len() != 32 {
                anyhow::bail!(
                    "trusted signing key {key_id} must decode to 32 bytes, got {}",
                    decoded.len()
                );
            }
            trusted_signing_keys.entry(key_id).or_insert(public_key);
        }
    }

    let embedded = build_embedded_runtime(config)?;

    Ok(AppState {
        storage,
        shutdown,
        max_context_bytes: config.engine.max_context_bytes,
        externalization_mode: config.engine.externalization_mode,
        worker_lease_secs: config.engine.worker_reaper_stale_secs,
        worker_heartbeat_interval_secs: (config.engine.worker_reaper_stale_secs / 4).max(1),
        circuit_breakers: Some(cb_registry),
        stream_limiter: std::sync::Arc::new(tokio::sync::Semaphore::new(
            orch8_api::DEFAULT_MAX_CONCURRENT_STREAMS,
        )),
        publisher: None,
        push_provider,
        webhook_config: Arc::new(config.engine.webhooks.clone()),
        mobile_sync_enabled,
        mobile_sync_resolve_credentials,
        entitlements: orch8_api::entitlements::unlimited_provider(),
        builtin_handlers: std::sync::Arc::new(orch8_api::builtin_handler_names()),
        engine_ready,
        // Set by the caller once the engine role is known.
        engine_liveness: None,
        continuity_crypto,
        continuity_trusted_signing_keys: Arc::new(trusted_signing_keys),
        federation_peers: Arc::new(federation_peers),
        continuity_lab_enabled: std::env::var("ORCH8_CONTINUITY_LAB_ENABLED")
            .is_ok_and(|value| matches!(value.as_str(), "1" | "true" | "yes")),
        // Same resolution as the auth middleware (shared secret, else the
        // root-key derivation), validated at startup by
        // `check_browser_session_signer`.
        browser_sessions: Arc::new(
            orch8_api::browser_sessions::BrowserSessionSigner::configured(
                (!config.api.api_key.is_empty()).then(|| {
                    orch8_types::auth::precompute_secret_digest(config.api.api_key.expose())
                }),
            ),
        ),
        browser_output_max_bytes: browser_output_max_bytes(),
        embedded,
    })
}

/// `ORCH8_BROWSER_OUTPUT_MAX_BYTES` (default 1 MiB): bound on the serialized
/// output a browser runtime may report for one step.
fn browser_output_max_bytes() -> usize {
    match std::env::var("ORCH8_BROWSER_OUTPUT_MAX_BYTES") {
        Ok(value) => value.trim().parse::<usize>().unwrap_or_else(|error| {
            tracing::error!(%error, value, "invalid ORCH8_BROWSER_OUTPUT_MAX_BYTES; using the default");
            orch8_api::DEFAULT_BROWSER_OUTPUT_MAX_BYTES
        }),
        Err(_) => orch8_api::DEFAULT_BROWSER_OUTPUT_MAX_BYTES,
    }
}

fn configured_federation_peers() -> Vec<orch8_types::continuity_advanced::FederationPeer> {
    let Ok(encoded) = std::env::var("ORCH8_FEDERATION_PEERS") else {
        return Vec::new();
    };
    match parse_federation_peers(&encoded) {
        Ok(peers) => peers,
        Err(error) => {
            tracing::error!(%error, "ORCH8_FEDERATION_PEERS is invalid; federation disabled");
            Vec::new()
        }
    }
}

fn parse_federation_peers(
    encoded: &str,
) -> Result<Vec<orch8_types::continuity_advanced::FederationPeer>, String> {
    const MAX_PEERS: usize = 128;
    const MAX_TENANTS_PER_PEER: usize = 256;
    let mut peers =
        serde_json::from_str::<Vec<orch8_types::continuity_advanced::FederationPeer>>(encoded)
            .map_err(|error| error.to_string())?;
    if peers.len() > MAX_PEERS {
        return Err(format!(
            "at most {MAX_PEERS} federation peers may be configured"
        ));
    }
    let mut ids = std::collections::HashSet::with_capacity(peers.len());
    for peer in &mut peers {
        // Envelope verification compares against a lowercase hex digest.
        peer.trust_root_sha256.make_ascii_lowercase();
        if !ids.insert(peer.id) {
            return Err(format!("duplicate federation peer id {}", peer.id));
        }
        if peer.name.is_empty() || peer.name.len() > 128 {
            return Err(format!("federation peer {} has an invalid name", peer.id));
        }
        if !peer.endpoint.starts_with("https://") || peer.endpoint.len() > 2_048 {
            return Err(format!(
                "federation peer {} requires a bounded HTTPS endpoint",
                peer.id
            ));
        }
        if peer.allowed_tenants.is_empty() || peer.allowed_tenants.len() > MAX_TENANTS_PER_PEER {
            return Err(format!(
                "federation peer {} has an invalid tenant allowlist",
                peer.id
            ));
        }
        if peer.trust_root_sha256.len() != 64
            || !peer
                .trust_root_sha256
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(format!(
                "federation peer {} has an invalid trust-root digest",
                peer.id
            ));
        }
    }
    Ok(peers)
}

fn validate_auth_config(
    has_api_key: bool,
    require_tenant: bool,
    insecure_auth: bool,
    cors_origins: &str,
) -> anyhow::Result<()> {
    if has_api_key {
        // Refuse the dangerous combination of wildcard CORS with API-key auth.
        // A malicious page could then make authenticated cross-origin requests
        // from any origin. Use an explicit allow-list instead. Reject both a
        // bare '*' and any comma-separated item that is '*'.
        if cors_origins
            .split(',')
            .map(str::trim)
            .any(|origin| origin == "*")
        {
            anyhow::bail!(
                "CORS origins cannot contain '*' while API-key authentication is enabled. \
                 Set ORCH8_CORS_ORIGINS (or api.cors_origins) to a comma-separated list of \
                 trusted origins."
            );
        }

        // Tenant isolation is secure-by-default; disabling it makes per-resource
        // tenant checks fall open so every API-key holder shares one global scope.
        // Refuse to start unless the operator explicitly opts in.
        if !require_tenant {
            let explicitly_allowed = std::env::var("ORCH8_ALLOW_NO_TENANT_ISOLATION")
                .is_ok_and(|v| v == "true" || v == "1");
            if !explicitly_allowed {
                anyhow::bail!(
                    "Tenant isolation is disabled (require_tenant_header=false) but \
                     API-key auth is enabled. Set ORCH8_REQUIRE_TENANT_HEADER=true (the default) \
                     or set ORCH8_ALLOW_NO_TENANT_ISOLATION=1 to explicitly accept the risk."
                );
            }
            tracing::warn!(
                "ORCH8_ALLOW_NO_TENANT_ISOLATION=1: tenant header is optional and \
                 cross-tenant access checks fall open."
            );
        }
    } else if insecure_auth {
        tracing::warn!(
            "Running with --insecure-auth (or --insecure): all endpoints are unauthenticated. \
             Never use this flag in production."
        );
    } else {
        anyhow::bail!(
            "No API key configured. Set ORCH8_API_KEY (or api.api_key in the config file) \
             to enable authentication, or pass --insecure-auth (or --insecure) to explicitly \
             run without auth."
        );
    }
    Ok(())
}

/// Refuse an invalid `ORCH8_BROWSER_SESSION_SECRET` and say where the
/// browser-session signing key comes from. Without a shared secret or a root
/// key (`--insecure`), tokens only verify on the replica that minted them.
fn check_browser_session_signer(config: &EngineConfig) -> anyhow::Result<()> {
    use orch8_api::browser_sessions::{BrowserSessionSigner, SECRET_ENV, SignerSource};
    let root = (!config.api.api_key.is_empty())
        .then(|| orch8_types::auth::precompute_secret_digest(config.api.api_key.expose()));
    let (_, source) =
        BrowserSessionSigner::resolve(root).map_err(|error| anyhow::anyhow!(error))?;
    match source {
        SignerSource::SharedSecret => {
            tracing::info!("browser-session tokens are signed with {SECRET_ENV}");
        }
        SignerSource::RootKey => {
            tracing::info!(
                "browser-session tokens are signed with a key derived from the root API key"
            );
        }
        SignerSource::ProcessRandom => tracing::warn!(
            "neither {SECRET_ENV} nor a root API key is set: browser-session tokens verify \
             only on the replica that minted them. Set {SECRET_ENV} (>= 32 bytes, same on \
             every replica) for multi-replica deployments."
        ),
    }
    Ok(())
}

/// Build the durable artifact backend from config, if enabled.
/// In-memory is intentionally not selectable here — only durable backends.
fn build_artifact_store(config: &EngineConfig) -> anyhow::Result<Option<Arc<ObjectArtifactStore>>> {
    use orch8_types::config::ArtifactBackend;
    let a = &config.artifacts;
    // Typed parse — a typo in `backend` fails fast here with a clear message.
    let kind = a.backend_kind().map_err(|e| anyhow::anyhow!(e))?;
    match kind {
        ArtifactBackend::None => Ok(None),
        ArtifactBackend::Local => {
            // Require an absolute path: a relative path resolves against the
            // process CWD, which under systemd/containers is rarely what the
            // operator intends and compounds the ephemeral-FS hazard below.
            let path = std::path::Path::new(&a.path);
            if !path.is_absolute() {
                anyhow::bail!(
                    "artifacts.path must be absolute for the local backend (got {:?}); \
                     a relative path resolves against the process working directory",
                    a.path
                );
            }
            let store = ObjectArtifactStore::local(&a.path)
                .map_err(|e| anyhow::anyhow!("artifact backend (local): {e}"))?;
            // Durability of the local backend depends on the filesystem being
            // persistent. Warn loudly so cloud/ephemeral deployments don't
            // silently lose artifacts on restart — use S3/R2 there.
            tracing::warn!(
                path = %a.path,
                "Artifacts: local filesystem backend — durable ONLY on a persistent volume. \
                 On ephemeral container filesystems (Cloud Run, k8s without a PVC) artifacts \
                 are lost on restart; use the S3 backend for cloud deployments."
            );
            Ok(Some(Arc::new(store)))
        }
        ArtifactBackend::S3 => {
            let store = ObjectArtifactStore::s3(&S3Config {
                bucket: a.s3_bucket.clone(),
                region: a.s3_region.clone(),
                endpoint: a.s3_endpoint.clone(),
                access_key_id: a.s3_access_key_id.expose().to_string(),
                secret_access_key: a.s3_secret_access_key.expose().to_string(),
                allow_http: a.s3_allow_http,
            })
            .map_err(|e| anyhow::anyhow!("artifact backend (s3): {e}"))?;
            tracing::info!(bucket = %a.s3_bucket, "Artifacts: S3-compatible backend");
            Ok(Some(Arc::new(store)))
        }
    }
}

async fn init_storage(config: &EngineConfig) -> anyhow::Result<Arc<dyn StorageBackend>> {
    // Artifact store construction may touch the local filesystem; keep it off
    // the async runtime thread.
    let artifact_config = config.clone();
    let artifacts = tokio::task::spawn_blocking(move || build_artifact_store(&artifact_config))
        .await
        .context("artifact store builder panicked")??;
    if config.database.backend == "sqlite" {
        let url = config.database.url.expose();
        let mut sqlite = if url == "sqlite::memory:" || url.is_empty() {
            SqliteStorage::in_memory()
                .await
                .context("Failed to create in-memory SQLite storage")?
        } else {
            SqliteStorage::file_server_owned(
                url,
                config.database.sqlite_max_connections,
                std::time::Duration::from_millis(u64::from(config.database.sqlite_busy_timeout_ms)),
            )
            .await
            .context("Failed to open SQLite database")?
        };
        if let Some(store) = artifacts {
            sqlite = sqlite.with_artifact_store(store);
        }
        tracing::info!("Connected to SQLite");
        Ok(Arc::new(sqlite))
    } else {
        if config.database.url.is_empty() {
            anyhow::bail!(
                "database.url is empty. Set ORCH8_DATABASE_URL (or database.url in the config \
                 file) to a PostgreSQL connection string, or set backend=\"sqlite\" for local use."
            );
        }
        let mut pg = PostgresStorage::new(
            config.database.url.expose(),
            config.database.max_connections,
            config.database.search_path.as_deref(),
        )
        .await
        .context("Failed to connect to PostgreSQL")?;

        tracing::info!("Connected to PostgreSQL");

        if config.database.run_migrations {
            pg.run_migrations()
                .await
                .context("Failed to run migrations")?;
            tracing::info!("Migrations applied");
        }
        pg.activate_release().await.context("Release activation refused: a complete verified migration history and a drained old fleet/database-session maintenance window are required")?;
        if let Some(store) = artifacts {
            pg = pg.with_artifact_store(store);
        }
        Ok(Arc::new(pg))
    }
}

fn prepare_encryption(
    config: &EngineConfig,
    insecure_storage: bool,
) -> anyhow::Result<impl FnOnce(Arc<dyn StorageBackend>) -> Arc<dyn StorageBackend> + use<>> {
    let env_key = std::env::var("ORCH8_ENCRYPTION_KEY").unwrap_or_default();
    let key = if config.engine.encryption_key.is_empty() {
        &env_key
    } else {
        config.engine.encryption_key.expose()
    };
    let vault = federation_wiring::payload_vault_from_env()?;
    let encryptor = if key.is_empty() {
        // Fail closed: without a key, credentials (API keys, OAuth tokens) and
        // context.data are persisted in PLAINTEXT. A DB dump or replica leak
        // would then expose every secret. Mirror the API-key contract — refuse
        // to start unless the operator explicitly accepts the risk.
        if !insecure_storage {
            anyhow::bail!(
                "No encryption key configured: credentials and context.data would be stored \
                 in PLAINTEXT. Set ORCH8_ENCRYPTION_KEY (or engine.encryption_key in the config \
                 file) to a 64-hex-character AES-256-GCM key, or pass --insecure-storage (or \
                 --insecure) to explicitly run without encryption at rest (local development \
                 only)."
            );
        }
        if vault.is_some() {
            anyhow::bail!(
                "ORCH8_BYOK_* is configured but encryption at rest is disabled; the BYOK vault \
                 is attached to the encrypting storage layer and requires ORCH8_ENCRYPTION_KEY"
            );
        }
        tracing::warn!(
            "Running with --insecure-storage (or --insecure): encryption at rest is DISABLED — \
             credentials and context.data are stored in plaintext. Never use this in production."
        );
        None
    } else {
        let mut encryptor = orch8_types::encryption::FieldEncryptor::from_hex_key(key)
            .context("Invalid encryption key (expected 64 hex chars for AES-256-GCM)")?;

        // Support key rotation: when ORCH8_OLD_ENCRYPTION_KEY is set, the
        // encryptor will try the old key as a fallback during decryption,
        // allowing reads of rows encrypted with the previous key.
        let old_env_key = std::env::var("ORCH8_OLD_ENCRYPTION_KEY").unwrap_or_default();
        if !old_env_key.is_empty() {
            encryptor = encryptor
                .with_old_key(&old_env_key)
                .context("Invalid old encryption key (expected 64 hex chars for AES-256-GCM)")?;
            tracing::info!(
                "Encryption key rotation enabled: new writes use primary key, \
             old key retained for decryption"
            );
        }

        if !config.engine.allow_legacy_unbound_encryption {
            encryptor = encryptor.require_aad();
            tracing::info!(
                "Strict AAD encryption enabled; legacy enc:v1 context rows are rejected"
            );
        }

        tracing::info!("Encryption at rest enabled for context.data and credentials");
        Some(encryptor)
    };
    Ok(move |storage| {
        let Some(encryptor) = encryptor else {
            return storage;
        };
        let mut encrypting = orch8_storage::encrypting::EncryptingStorage::new(storage, encryptor);
        if let Some(vault) = vault {
            encrypting = encrypting.with_vault(vault);
        }
        Arc::new(encrypting) as Arc<dyn StorageBackend>
    })
}

fn spawn_signal_handler(
    shutdown: CancellationToken,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    #[cfg(unix)]
    let (mut sigint, mut sigterm) = {
        let sigint = tokio::signal::unix::signal(SignalKind::interrupt())
            .context("failed to install SIGINT handler")?;
        let sigterm = tokio::signal::unix::signal(SignalKind::terminate())
            .context("failed to install SIGTERM handler")?;
        (sigint, sigterm)
    };

    let handle = tokio::spawn(async move {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = sigint.recv() => tracing::info!("Received SIGINT"),
                _ = sigterm.recv() => tracing::info!("Received SIGTERM"),
                _ = tokio::signal::ctrl_c() => tracing::info!("Received Ctrl+C"),
            }
        }
        #[cfg(not(unix))]
        {
            if let Err(e) = tokio::signal::ctrl_c().await {
                tracing::error!(error = %e, "Ctrl+C handler error");
            } else {
                tracing::info!("Received Ctrl+C");
            }
        }
        shutdown.cancel();
    });
    Ok(handle)
}

// --- Functions extracted into submodules (config_loader, cors, engine_spawn,
// --- grpc, observability, shutdown) are re-exported below for test access.
#[cfg(test)]
use config_loader::{apply_env_overrides, apply_join_token, load_config};
#[cfg(test)]
use cors::build_cors_layer;
#[cfg(test)]
use grpc::spawn_grpc_server;
#[cfg(test)]
use shutdown::{begin_http_drain, drain_shutdown, finish_process_drain, serve_with_shutdown};

// MAX_CONFIG_FILE_BYTES re-export for tests (the const lives in config_loader now).
#[cfg(test)]
use config_loader::MAX_CONFIG_FILE_BYTES;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn http_graceful_shutdown_clears_readiness_before_reporting_drain() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let ready = Arc::new(AtomicBool::new(true));
        let shutdown = CancellationToken::new();
        let drain = tokio::spawn(begin_http_drain(shutdown.clone(), ready.clone()));
        tokio::task::yield_now().await;
        assert!(ready.load(Ordering::Relaxed));
        assert!(!drain.is_finished());
        shutdown.cancel();
        drain.await.unwrap();
        assert!(!ready.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn process_shutdown_deadline_drains_one_http_request_and_bounds_another() {
        use std::sync::{Arc, atomic::AtomicBool};
        use tokio::sync::Notify;
        use tokio::time::{Duration, Instant, timeout};

        let stalled = Arc::new(Notify::new());
        let healthy = Arc::new(Notify::new());
        let release_healthy = Arc::new(Notify::new());
        let router = axum::Router::new()
            .route(
                "/stall",
                axum::routing::get({
                    let stalled = Arc::clone(&stalled);
                    move || async move {
                        stalled.notify_one();
                        std::future::pending::<&'static str>().await
                    }
                }),
            )
            .route(
                "/healthy",
                axum::routing::get({
                    let healthy = Arc::clone(&healthy);
                    let release_healthy = Arc::clone(&release_healthy);
                    move || async move {
                        healthy.notify_one();
                        release_healthy.notified().await;
                        "ok"
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let engine_ready = Arc::new(AtomicBool::new(true));
        let budget = Duration::from_secs(2);
        let server = tokio::spawn({
            let shutdown = shutdown.clone();
            let engine_ready = Arc::clone(&engine_ready);
            async move {
                let http = axum::serve(listener, router).with_graceful_shutdown(begin_http_drain(
                    shutdown.clone(),
                    Arc::clone(&engine_ready),
                ));
                serve_with_shutdown(
                    std::future::IntoFuture::into_future(http),
                    &shutdown,
                    &engine_ready,
                    std::future::ready(()),
                    std::future::ready(()),
                    budget,
                )
                .await
            }
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let stalled_request = tokio::spawn(client.get(format!("http://{addr}/stall")).send());
        let healthy_request = tokio::spawn(client.get(format!("http://{addr}/healthy")).send());
        timeout(Duration::from_secs(5), async {
            tokio::join!(stalled.notified(), healthy.notified());
        })
        .await
        .unwrap();

        let started = Instant::now();
        shutdown.cancel();
        release_healthy.notify_one();
        let response = timeout(budget, healthy_request)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(response.text().await.unwrap(), "ok");
        timeout(budget + Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(started.elapsed() >= budget);
        assert!(!engine_ready.load(std::sync::atomic::Ordering::Relaxed));
        stalled_request.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn process_shutdown_deadline_bounds_stalled_http_while_services_drain() {
        use tokio::time::{Duration, Instant, sleep};

        let budget = Duration::from_secs(30);
        let started = Instant::now();
        let mut services_finished = false;
        let mut telemetry_started = false;
        finish_process_drain(
            started + budget,
            std::future::pending(),
            async {
                sleep(Duration::from_secs(1)).await;
                services_finished = true;
            },
            async { telemetry_started = true },
        )
        .await
        .unwrap();

        assert!(services_finished);
        assert!(!telemetry_started);
        assert_eq!(started.elapsed(), budget);
    }

    #[tokio::test(start_paused = true)]
    async fn process_shutdown_deadline_also_bounds_telemetry() {
        use tokio::time::{Duration, Instant, sleep};

        let started = Instant::now();
        let budget = Duration::from_secs(30);
        let mut telemetry_started = false;
        let http = async {
            sleep(Duration::from_secs(7)).await;
            Err(std::io::Error::other("serve failed"))
        };
        let error = finish_process_drain(started + budget, http, std::future::ready(()), async {
            telemetry_started = true;
            std::future::pending::<()>().await;
        })
        .await
        .unwrap_err();
        assert!(telemetry_started);
        assert_eq!(error.to_string(), "serve failed");
        assert_eq!(started.elapsed(), budget);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_persistence_uses_the_remaining_drain_budget() {
        let budget = tokio::time::Duration::from_secs(30);
        let started = tokio::time::Instant::now();
        let engine = tokio::spawn(async {
            tokio::time::sleep(tokio::time::Duration::from_secs(20)).await;
        });
        let mut flush_started = false;
        let mut flush_finished = false;
        let flush = async {
            flush_started = true;
            tokio::time::sleep(tokio::time::Duration::from_secs(20)).await;
            flush_finished = true;
        };
        drain_shutdown(Some(engine), None, None, None, flush, budget).await;
        assert!(flush_started);
        assert!(!flush_finished);
        assert_eq!(started.elapsed(), budget);
    }

    #[tokio::test]
    async fn shutdown_awaits_breaker_persistence_when_it_finishes_in_budget() {
        let mut persisted = false;
        drain_shutdown(
            None,
            None,
            None,
            None,
            async {
                tokio::task::yield_now().await;
                persisted = true;
            },
            tokio::time::Duration::from_secs(30),
        )
        .await;
        assert!(persisted);
    }

    /// `orch8_grpc::worker_client` releases a task over the unary
    /// `ReleaseTask` RPC (the stream has no release frame), and falls back to
    /// the unary mutation RPCs for tasks from an earlier stream session. An
    /// executor node must admit every one of them.
    #[test]
    fn executor_grpc_surface_admits_every_unary_rpc_the_worker_client_calls() {
        for rpc in [
            "/orch8.Orch8Service/CompleteTask",
            "/orch8.Orch8Service/FailTask",
            "/orch8.Orch8Service/HeartbeatTask",
            "/orch8.Orch8Service/ReleaseTask",
        ] {
            assert!(EXECUTOR_GRPC_RPCS.contains(&rpc), "executor denies {rpc}");
        }
    }

    #[tokio::test]
    async fn cors_preflight_admits_browser_session_tokens_and_is_cached() {
        use tower::Service as _;
        let mut app: axum::Router = axum::Router::new()
            .route(
                "/api/v1/workers/tasks/{id}/release",
                axum::routing::post(|| async { http::StatusCode::NO_CONTENT }),
            )
            .layer(build_cors_layer("https://shop.example", ""));
        let response = app
            .call(
                http::Request::builder()
                    .method(http::Method::OPTIONS)
                    .uri("/api/v1/workers/tasks/0190f5a0-0000-7000-8000-000000000001/release")
                    .header("origin", "https://shop.example")
                    .header("access-control-request-method", "POST")
                    .header("access-control-request-headers", "x-api-key,content-type")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let headers = response.headers();
        let allowed = headers
            .get("access-control-allow-headers")
            .unwrap()
            .to_str()
            .unwrap()
            .to_ascii_lowercase();
        assert!(allowed.contains("x-api-key") && allowed.contains("content-type"));
        assert!(allowed.contains("authorization"));
        assert_eq!(headers.get("access-control-max-age").unwrap(), "7200");
    }

    #[tokio::test]
    async fn embed_origins_are_admitted_only_on_embed_routes() {
        use tower::Service as _;
        let mut app: axum::Router = axum::Router::new()
            .route("/api/v1/embed/runs", axum::routing::get(|| async { "ok" }))
            .route(
                "/api/v1/embed/tokens",
                axum::routing::post(|| async { "ok" }),
            )
            .route("/api/v1/instances", axum::routing::get(|| async { "ok" }))
            .layer(build_cors_layer(
                "https://admin.example",
                "https://app.vendor.example",
            ));
        let mut preflight = |path: &'static str, origin: &'static str| {
            app.call(
                http::Request::builder()
                    .method(http::Method::OPTIONS)
                    .uri(path)
                    .header("origin", origin)
                    .header("access-control-request-method", "GET")
                    .header("access-control-request-headers", "authorization")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
        };
        let allowed = |response: &http::Response<axum::body::Body>| {
            response
                .headers()
                .get("access-control-allow-origin")
                .map(|v| v.to_str().unwrap().to_string())
        };
        let embed = preflight("/api/v1/embed/runs", "https://app.vendor.example")
            .await
            .unwrap();
        assert_eq!(
            allowed(&embed).as_deref(),
            Some("https://app.vendor.example")
        );
        let mgmt = preflight("/api/v1/instances", "https://app.vendor.example")
            .await
            .unwrap();
        assert_eq!(
            allowed(&mgmt),
            None,
            "embed origins must not reach the management API"
        );
        let mint = preflight("/api/v1/embed/tokens", "https://app.vendor.example")
            .await
            .unwrap();
        assert_eq!(allowed(&mint), None, "token minting is server-to-server");
        let admin = preflight("/api/v1/instances", "https://admin.example")
            .await
            .unwrap();
        assert_eq!(allowed(&admin).as_deref(), Some("https://admin.example"));
    }

    const ALL_ROLES: [NodeRole; 5] = [
        NodeRole::AllInOne,
        NodeRole::Control,
        NodeRole::Executor,
        NodeRole::Gateway,
        NodeRole::Edge,
    ];

    /// Each role assembles exactly its hardened surface set: only all-in-one
    /// and control serve the API, push outbox and public webhooks; only the
    /// gateway routes continuity; edge nodes open no listener at all.
    #[test]
    fn node_roles_select_disjoint_hardened_surfaces() {
        // (role, full_api, continuity_gateway, public_webhooks, engine, push_outbox, grpc)
        let cases = [
            (
                NodeRole::AllInOne,
                true,
                false,
                true,
                true,
                true,
                GrpcSurface::Full,
            ),
            (
                NodeRole::Control,
                true,
                false,
                true,
                false,
                true,
                GrpcSurface::Full,
            ),
            (
                NodeRole::Executor,
                false,
                false,
                false,
                true,
                false,
                GrpcSurface::Executor,
            ),
            (
                NodeRole::Gateway,
                false,
                true,
                false,
                false,
                false,
                GrpcSurface::ContinuityGateway,
            ),
            (
                NodeRole::Edge,
                false,
                false,
                false,
                true,
                false,
                GrpcSurface::Disabled,
            ),
        ];
        for (role, full_api, continuity_gateway, public_webhooks, engine, push_outbox, grpc) in
            cases
        {
            assert_eq!(
                NodeAssembly::for_role(role),
                NodeAssembly {
                    full_api,
                    continuity_gateway,
                    public_webhooks,
                    engine,
                    push_outbox,
                    grpc,
                },
                "{role:?}"
            );
        }
    }

    #[test]
    fn push_outbox_and_public_webhooks_run_only_beside_the_authenticated_api() {
        for role in ALL_ROLES {
            let assembly = NodeAssembly::for_role(role);
            assert!(
                !assembly.push_outbox || assembly.full_api,
                "{role:?} runs the push outbox without the full API"
            );
            assert_eq!(
                assembly.public_webhooks, assembly.full_api,
                "{role:?} decouples public webhooks from the authenticated API"
            );
        }
    }

    #[test]
    fn continuity_router_runs_only_on_the_gateway_grpc_surface() {
        for role in ALL_ROLES {
            let assembly = NodeAssembly::for_role(role);
            assert_eq!(
                assembly.continuity_gateway,
                assembly.grpc == GrpcSurface::ContinuityGateway,
                "{role:?} mixes the continuity router with a foreign gRPC surface"
            );
        }
    }

    /// Every `rpc` declared on `Orch8Service` in the shipped proto, as the
    /// full gRPC method path the auth layer matches on.
    fn proto_rpc_paths() -> std::collections::BTreeSet<String> {
        include_str!("../../proto/orch8.proto")
            .lines()
            .filter_map(|line| line.trim().strip_prefix("rpc "))
            .filter_map(|rest| rest.split('(').next())
            .map(|name| format!("/orch8.Orch8Service/{}", name.trim()))
            .collect()
    }

    #[test]
    fn restricted_grpc_allow_lists_name_only_real_unique_rpcs() {
        let declared = proto_rpc_paths();
        for (surface, allow_list) in [
            ("executor", EXECUTOR_GRPC_RPCS),
            ("gateway", GATEWAY_GRPC_RPCS),
        ] {
            let unique: std::collections::BTreeSet<_> = allow_list.iter().collect();
            assert_eq!(unique.len(), allow_list.len(), "{surface} has duplicates");
            for path in allow_list {
                assert!(
                    declared.contains(*path),
                    "{surface} allows {path}, which proto/orch8.proto does not declare"
                );
            }
        }
    }

    #[test]
    fn executor_surface_serves_the_remote_worker_task_lifecycle() {
        for required in [
            "/orch8.Orch8Service/Health",
            "/orch8.Orch8Service/PollTasks",
            "/orch8.Orch8Service/CompleteTask",
            "/orch8.Orch8Service/FailTask",
            "/orch8.Orch8Service/HeartbeatTask",
            "/orch8.Orch8Service/WorkerStream",
            "/orch8.Orch8Service/ArtifactTransfer",
            "/orch8.Orch8Service/IngestTelemetryBatch",
        ] {
            assert!(EXECUTOR_GRPC_RPCS.contains(&required), "missing {required}");
        }
    }

    /// `orch8-grpc/src/worker_client.rs` always releases a task through the
    /// unary `ReleaseTask`, so an executor node must accept it.
    #[test]
    fn executor_surface_lets_remote_workers_release_tasks() {
        assert!(EXECUTOR_GRPC_RPCS.contains(&"/orch8.Orch8Service/ReleaseTask"));
    }

    #[test]
    fn executor_surface_never_exposes_tenant_control_plane_rpcs() {
        let lifecycle = [
            "Health",
            "PollTasks",
            "CompleteTask",
            "FailTask",
            "HeartbeatTask",
            "ReleaseTask",
            "WorkerStream",
            "ArtifactTransfer",
            "IngestTelemetryBatch",
        ]
        .map(|name| format!("/orch8.Orch8Service/{name}"));
        for path in proto_rpc_paths()
            .into_iter()
            .filter(|path| !lifecycle.contains(path))
        {
            assert!(
                !EXECUTOR_GRPC_RPCS.contains(&path.as_str()),
                "executor must not expose control-plane {path}"
            );
        }
    }

    /// The gateway only proxies continuity artifacts and answers health
    /// probes: no task delivery, placement or control-plane RPC.
    #[test]
    fn gateway_surface_serves_only_health_and_artifact_transfer() {
        let allowed: std::collections::BTreeSet<_> = GATEWAY_GRPC_RPCS.iter().copied().collect();
        assert_eq!(
            allowed,
            [
                "/orch8.Orch8Service/Health",
                "/orch8.Orch8Service/ArtifactTransfer"
            ]
            .into_iter()
            .collect()
        );
    }

    #[test]
    fn automatic_preflight_aggregates_ports_tls_and_otlp_errors() {
        let mut config = EngineConfig::default();
        config.api.grpc_addr = config.api.http_addr.clone();
        config.api.grpc_tls_cert_path = "/definitely/missing/server.crt".into();
        config.telemetry.otlp_endpoint = "not-an-absolute-uri".into();
        let error =
            automatic_startup_preflight(&config, NodeAssembly::for_role(NodeRole::AllInOne))
                .unwrap_err()
                .to_string();
        assert!(error.contains("different sockets"));
        assert!(error.contains("certificate, private key, and client CA"));
        assert!(error.contains("absolute HTTP(S) URI"));
    }
    use serial_test::serial;

    #[test]
    fn federation_peer_trust_root_digest_is_normalised_to_lowercase() {
        let peer = serde_json::json!({
            "id": "018f0000-0000-7000-8000-000000000001",
            "name": "peer-a",
            "trust_root_sha256": "A1".repeat(32),
            "public_key": "unused-at-configuration-time",
            "endpoint": "https://peer.example",
            "allowed_tenants": ["tenant-a"],
            "revoked_at": null
        });

        let peers = parse_federation_peers(&serde_json::to_string(&[&peer]).unwrap()).unwrap();

        assert_eq!(peers[0].trust_root_sha256, "a1".repeat(32));
    }

    #[test]
    fn federation_peer_configuration_fails_closed_on_ambiguous_identity() {
        let peer = serde_json::json!({
            "id": "018f0000-0000-7000-8000-000000000001",
            "name": "peer-a",
            "trust_root_sha256": "a".repeat(64),
            "public_key": "unused-at-configuration-time",
            "endpoint": "https://peer.example",
            "allowed_tenants": ["tenant-a"],
            "revoked_at": null
        });
        assert_eq!(
            parse_federation_peers(&serde_json::to_string(&[&peer]).unwrap())
                .unwrap()
                .len(),
            1
        );
        let duplicate = serde_json::to_string(&[&peer, &peer]).unwrap();
        assert!(parse_federation_peers(&duplicate).is_err());
        let mut insecure = peer;
        insecure["endpoint"] = serde_json::json!("http://peer.example");
        assert!(parse_federation_peers(&serde_json::to_string(&[insecure]).unwrap()).is_err());
    }

    /// Endpoint set/unset env parsing in ONE test: `std::env` is process-global
    /// and tests run in parallel, so splitting these into separate tests would
    /// race on the same variables. `#[serial(otlp_env)]` additionally excludes
    /// any other test in this binary that might touch the environment
    /// concurrently — that's what makes the `unsafe` blocks below sound
    /// (`set_var`/`remove_var` require `unsafe` because concurrent access to
    /// the process environment from another thread is genuinely unsound).
    #[test]
    #[serial(otlp_env)]
    fn apply_env_overrides_telemetry_endpoint_set_and_unset() {
        #[allow(unsafe_code)]
        // SAFETY: serialized via #[serial(otlp_env)].
        unsafe {
            // Unset: defaults survive — export stays disabled.
            std::env::remove_var("ORCH8_OTLP_ENDPOINT");
            std::env::remove_var("ORCH8_OTLP_PROTOCOL");
        }
        let mut config = EngineConfig::default();
        apply_env_overrides(&mut config).unwrap();
        assert!(config.telemetry.otlp_endpoint.is_empty());
        assert_eq!(config.telemetry.otlp_protocol, "grpc");
        assert!(!config.telemetry.otlp_enabled());

        #[allow(unsafe_code)]
        // SAFETY: serialized via #[serial(otlp_env)].
        unsafe {
            // Set: env wins over the (default) config values.
            std::env::set_var("ORCH8_OTLP_ENDPOINT", "http://collector:4317");
            std::env::set_var("ORCH8_OTLP_PROTOCOL", "grpc");
        }
        let mut config = EngineConfig::default();
        apply_env_overrides(&mut config).unwrap();
        assert_eq!(config.telemetry.otlp_endpoint, "http://collector:4317");
        assert_eq!(config.telemetry.otlp_protocol, "grpc");
        assert!(config.telemetry.otlp_enabled());
        assert!(config.validate().is_ok());

        #[allow(unsafe_code)]
        // SAFETY: serialized via #[serial(otlp_env)].
        unsafe {
            std::env::remove_var("ORCH8_OTLP_ENDPOINT");
            std::env::remove_var("ORCH8_OTLP_PROTOCOL");
        }
    }

    #[test]
    fn validate_auth_config_rejects_cors_wildcard_with_api_key() {
        // Bare wildcard.
        assert!(validate_auth_config(true, true, false, "*").is_err());
        // Wildcard inside a comma-separated list.
        assert!(validate_auth_config(true, true, false, "https://app.example.com, *").is_err());
        // Valid explicit list is accepted.
        assert!(validate_auth_config(true, true, false, "https://app.example.com").is_ok());
    }

    #[test]
    fn embed_wildcard_origin_is_detected() {
        assert!(embed_origins_is_wildcard("*"));
        assert!(embed_origins_is_wildcard("https://a.example, *"));
        assert!(!embed_origins_is_wildcard(
            "https://a.example,https://b.example"
        ));
        assert!(!embed_origins_is_wildcard(""));
    }

    /// L-6: `--insecure-auth` alone must be sufficient to boot without an API
    /// key — it must not require also accepting `--insecure-storage`.
    #[test]
    fn validate_auth_config_accepts_insecure_auth_alone_without_api_key() {
        assert!(validate_auth_config(false, true, true, "").is_ok());
        assert!(
            validate_auth_config(false, true, false, "").is_err(),
            "without insecure_auth and without an API key, startup must fail"
        );
    }

    /// L-6: `--insecure-storage` alone must be sufficient to boot without an
    /// encryption key — it must not require also accepting `--insecure-auth`.
    #[tokio::test]
    async fn wrap_encryption_accepts_insecure_storage_alone_without_key() {
        let storage: Arc<dyn StorageBackend> = Arc::new(
            orch8_storage::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap(),
        );
        let config = EngineConfig::default();
        assert!(config.engine.encryption_key.is_empty());

        let wrapped = prepare_encryption(&config, true).unwrap()(storage.clone());
        assert!(Arc::ptr_eq(&storage, &wrapped));
        assert!(
            prepare_encryption(&config, false).is_err(),
            "without insecure_storage and without an encryption key, startup must fail"
        );
    }

    /// L-6: the two flags are independent -- `--insecure` (both) is not
    /// required just to accept one of the two risks.
    #[test]
    fn cli_insecure_auth_and_insecure_storage_flags_are_independent() {
        let cli = Cli::parse_from(["orch8", "--insecure-auth"]);
        assert!(cli.insecure_auth);
        assert!(!cli.insecure_storage);
        assert!(!cli.insecure);

        let cli = Cli::parse_from(["orch8", "--insecure-storage"]);
        assert!(!cli.insecure_auth);
        assert!(cli.insecure_storage);
        assert!(!cli.insecure);

        let cli = Cli::parse_from(["orch8", "--insecure"]);
        assert!(cli.insecure);
        // The individual flags are only derived from --insecure in main(),
        // not set by clap itself -- confirm the derivation logic directly.
        let insecure_auth = cli.insecure || cli.insecure_auth;
        let insecure_storage = cli.insecure || cli.insecure_storage;
        assert!(insecure_auth);
        assert!(insecure_storage);
    }

    #[test]
    fn join_token_configures_executor_managed_control() {
        let token = orch8_types::join_token::JoinToken {
            v: 1,
            endpoint: "https://control.orch8.example".into(),
            api_key: "o8k_join".into(),
            tenant_id: "acme".into(),
            runtime_id: uuid::Uuid::now_v7(),
            worker_id_prefix: "acme-dc1".into(),
            labels: std::collections::BTreeMap::from([("gpu".into(), "a10".into())]),
            region: Some("eu-west-1".into()),
            api_url: None,
            headers: std::collections::BTreeMap::new(),
        };
        let mut config = EngineConfig::default();
        apply_join_token(&mut config, &token.encode()).unwrap();
        assert_eq!(config.node.role, NodeRole::Executor);
        assert_eq!(config.node.managed_control_endpoint, token.endpoint);
        assert_eq!(config.node.managed_control_tenant_id, "acme");
        assert!(
            config
                .node
                .managed_control_worker_id
                .starts_with("acme-dc1")
        );
        assert_eq!(config.node.region, "eu-west-1");
        let errors = config.validate().err().unwrap_or_default();
        assert!(
            errors.iter().all(|e| !e.contains("managed_control")),
            "{errors:?}"
        );

        let mut edge = EngineConfig::default();
        edge.node.role = NodeRole::Edge;
        apply_join_token(&mut edge, &token.encode()).unwrap();
        assert_eq!(edge.node.role, NodeRole::Edge);

        let error = apply_join_token(&mut EngineConfig::default(), "o8x1.nope").unwrap_err();
        assert!(error.to_string().contains("ORCH8_JOIN_TOKEN"));
    }

    #[test]
    fn load_config_rejects_oversized_file() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        let oversized =
            vec![b'a'; usize::try_from(MAX_CONFIG_FILE_BYTES).unwrap_or(usize::MAX) + 1];
        std::io::Write::write_all(&mut file, &oversized).unwrap();
        let result = load_config(file.path().to_str().unwrap());
        assert!(result.is_err(), "oversized config must be rejected");
    }

    /// Numeric env overrides: a set-but-unparseable value must be ignored
    /// (keeping the configured/default value), and the legacy
    /// `ORCH8_RATE_LIMIT_RPS` alias must be consulted when the preferred
    /// `ORCH8_MAX_CONCURRENT_REQUESTS` fails to parse — not only when it is
    /// unset. Shares the `otlp_env` serial key with the other env-touching
    /// test in this binary so the two never race on process-global env vars.
    #[test]
    #[serial(otlp_env)]
    fn apply_env_overrides_ignores_invalid_numeric_and_falls_back_to_alias() {
        let default_batch = EngineConfig::default().engine.batch_size;
        let default_max_concurrent = EngineConfig::default().api.max_concurrent_requests;
        #[allow(unsafe_code)]
        // SAFETY: serialized via #[serial(otlp_env)].
        unsafe {
            std::env::set_var("ORCH8_BATCH_SIZE", "50o");
            std::env::set_var("ORCH8_MAX_CONCURRENT_REQUESTS", "abc");
            std::env::remove_var("ORCH8_RATE_LIMIT_RPS");
        }
        let mut config = EngineConfig::default();
        apply_env_overrides(&mut config).unwrap();
        assert_eq!(
            config.engine.batch_size, default_batch,
            "unparseable ORCH8_BATCH_SIZE must be ignored, keeping the default"
        );
        assert_eq!(
            config.api.max_concurrent_requests, default_max_concurrent,
            "unparseable preferred var with no alias set must keep the default"
        );

        #[allow(unsafe_code)]
        // SAFETY: serialized via #[serial(otlp_env)].
        unsafe {
            std::env::set_var("ORCH8_RATE_LIMIT_RPS", "42");
        }
        let mut config = EngineConfig::default();
        apply_env_overrides(&mut config).unwrap();
        assert_eq!(
            config.api.max_concurrent_requests, 42,
            "alias must be consulted when the preferred var fails to parse"
        );

        // A parseable preferred var always wins over the alias.
        #[allow(unsafe_code)]
        // SAFETY: serialized via #[serial(otlp_env)].
        unsafe {
            std::env::set_var("ORCH8_MAX_CONCURRENT_REQUESTS", "7");
        }
        let mut config = EngineConfig::default();
        apply_env_overrides(&mut config).unwrap();
        assert_eq!(config.api.max_concurrent_requests, 7);

        #[allow(unsafe_code)]
        // SAFETY: serialized via #[serial(otlp_env)].
        unsafe {
            std::env::remove_var("ORCH8_BATCH_SIZE");
            std::env::remove_var("ORCH8_MAX_CONCURRENT_REQUESTS");
            std::env::remove_var("ORCH8_RATE_LIMIT_RPS");
        }
    }

    /// Finding 1 regression: a gRPC bind failure (port already in use) must
    /// fail startup fast instead of leaving a half-dead node that keeps
    /// reporting ready.
    #[tokio::test]
    async fn spawn_grpc_server_fails_fast_when_port_in_use() {
        let storage: Arc<dyn StorageBackend> = Arc::new(
            orch8_storage::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap(),
        );
        let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = blocker.local_addr().unwrap().port();
        let mut config = EngineConfig::default();
        config.api.grpc_addr = format!("127.0.0.1:{port}");
        let engine_ready = Arc::new(std::sync::atomic::AtomicBool::new(true));

        let result = spawn_grpc_server(
            storage,
            &config,
            CancellationToken::new(),
            None,
            false,
            engine_ready,
            GrpcSurface::Full,
            None,
            None,
        )
        .await;
        assert!(
            result.is_err(),
            "binding an occupied port must fail fast instead of spawning a dying task"
        );
    }
}

#[cfg(test)]
mod startup_preflight_tests;
