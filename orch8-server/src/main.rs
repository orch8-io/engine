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
use tracing_subscriber::EnvFilter;

use axum::extract::DefaultBodyLimit;
use tower_http::cors::{AllowOrigin, CorsLayer};
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use orch8_api::metrics::MetricsState;
use orch8_api::openapi::ApiDoc;
use orch8_api::{API_V1_PREFIX, AppState, build_router};
use orch8_engine::Engine;
use orch8_engine::circuit_breaker::CircuitBreakerRegistry;
use orch8_engine::handlers::HandlerRegistry;
use orch8_grpc::Orch8ServiceServer;
use orch8_grpc::service::Orch8GrpcService;
use orch8_storage::artifacts::{ObjectArtifactStore, S3Config};
use orch8_storage::postgres::PostgresStorage;
use orch8_storage::sqlite::SqliteStorage;
use orch8_storage::{InstanceStore, StorageBackend};
use orch8_types::config::EngineConfig;
use orch8_types::config::NodeRole;

mod federation_wiring;
mod managed_control;
mod remote_executor;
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
    let mut config = tokio::task::spawn_blocking(move || load_config(&config_path))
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
    let otel = init_observability(&config)?;
    check_browser_session_signer(&config)?;

    print_startup_banner(&config, insecure_auth, insecure_storage);

    // Connect to storage backend.
    // Validate keys and vault before storage can permanently fence legacy writers.
    let wrap = prepare_encryption(&config, insecure_storage)?;
    let storage = wrap(init_storage(&config).await?);

    // Wire the step-log sink: in-process handler logs captured by StepLogLayer
    // are persisted here when their `orch8.step` span closes.
    orch8_engine::step_logs::init_step_log_sink(std::sync::Arc::clone(&storage));

    // Install Prometheus metrics recorder.
    let metrics_state = init_prometheus()?;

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
        spawn_push_outbox_worker(
            storage.clone(),
            app_state.push_provider.clone(),
            app_state.continuity_crypto.as_deref(),
            shutdown_token.clone(),
        )
    });
    let cors = build_cors_layer(&config.api.cors_origins, &config.embed.allowed_origins);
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
            spawn_grpc_server(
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
    protected_app = protected_app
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
        .layer(cors);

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
        spawn_engine(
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
    .with_graceful_shutdown(begin_http_drain(
        shutdown_token.clone(),
        engine_ready.clone(),
    ));
    let budget = tokio::time::Duration::from_secs(30);
    serve_with_shutdown(
        std::future::IntoFuture::into_future(http),
        &shutdown_token,
        &engine_ready,
        drain_shutdown(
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
    if ENGINE_FAILED.load(std::sync::atomic::Ordering::SeqCst) {
        // L2-01/L2-04: the engine stopped (panic, startup failure, or an
        // unexpected return) while the server was still up. Exit non-zero so
        // the orchestrator restarts the process instead of leaving a node
        // that serves the API but executes nothing.
        anyhow::bail!("engine stopped unexpectedly; exiting so the process is restarted");
    }
    tracing::info!("Shutdown complete");
    Ok(())
}

/// Set when the engine task ends before shutdown was requested; `main` turns
/// it into a non-zero exit after the graceful drain.
static ENGINE_FAILED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether `[embed] allowed_origins` contains the `*` wildcard, which makes
/// the embed routes answer CORS preflights for (and echo) any Origin,
/// including `null` (EM-13). Bearer tokens are not ambient credentials, so
/// this is a warning rather than a startup error.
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

fn init_prometheus() -> anyhow::Result<MetricsState> {
    let prometheus_handle = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = prometheus_handle.handle();
    metrics::set_global_recorder(prometheus_handle)
        .context("failed to install Prometheus recorder")?;
    // `build_recorder` spawns no upkeep: histogram samples are drained only
    // on render, so without a scraper they piled up in memory for ever.
    let upkeep = handle.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            upkeep.run_upkeep();
        }
    });
    Ok(MetricsState { handle })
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

/// Aligned with the HTTP body limit (`DefaultBodyLimit::max(10 MiB)`) plus
/// slack for the protobuf envelope around the JSON payload fields.
const GRPC_MAX_MESSAGE_BYTES: usize = 10 * 1024 * 1024 + 64 * 1024;
/// Per-RPC deadline for producing a response (streaming RPCs return their
/// response stream immediately, so this doesn't cap stream lifetime).
const GRPC_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const GRPC_CONCURRENCY_PER_CONNECTION: usize = 256;
const GRPC_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);
const GRPC_KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const GRPC_MAX_CONNECTION_AGE: std::time::Duration = std::time::Duration::from_secs(60 * 60);
const GRPC_MAX_CONNECTION_AGE_GRACE: std::time::Duration = std::time::Duration::from_secs(5 * 60);

// Every argument is an independent piece of process wiring shared with HTTP.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn spawn_grpc_server(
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

    // Bind synchronously (mirroring the HTTP listener in `main`) so a port
    // conflict or a grpc_addr == http_addr misconfiguration fails startup
    // instead of leaving a half-dead node that still reports ready.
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
        let (reloader, tls_config) = tls_reload::TlsReloader::load(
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
            .with_worker_completion_services(browser_output_max_bytes(), circuit_breakers);
    // Remote-output provenance entries are signed with the same continuity
    // key the HTTP surface uses.
    if let Some(crypto) = continuity_crypto {
        grpc_service = grpc_service
            .with_provenance_signer(crypto.signing_key_id.clone(), crypto.signing_key.clone());
    }
    let mut auth_layer =
        orch8_grpc::auth::GrpcAuthLayer::new(storage, root_key_digest, require_tenant)
            .with_workload_identities(workload_identities);
    auth_layer = match surface {
        GrpcSurface::Full => auth_layer,
        GrpcSurface::Executor => auth_layer.with_allowed_rpc_paths(EXECUTOR_GRPC_RPCS),
        GrpcSurface::ContinuityGateway => auth_layer.with_allowed_rpc_paths(GATEWAY_GRPC_RPCS),
        GrpcSurface::Disabled => anyhow::bail!("disabled gRPC surface cannot be spawned"),
    };
    // Transport limits: bound per-RPC latency, per-connection concurrency,
    // detect dead peers, and recycle connections so a single long-lived
    // client can't pin resources forever (streams get a grace window to
    // finish, then the worker reconnects).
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
    // One serve generation: shares the listening socket (a dup of the fd) so
    // a TLS reload starts the next generation before the previous one drains,
    // with no gap in accepting connections.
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
                            // The gRPC surface is dead but the process keeps running — clear
                            // the readiness flag so `/health/ready` returns 503 and the load
                            // balancer drains this node instead of routing gRPC traffic to it.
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
                    // The old generation stops accepting and drains in place.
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

#[allow(clippy::too_many_arguments)]
fn spawn_engine(
    storage: Arc<dyn StorageBackend>,
    config: &EngineConfig,
    shutdown: CancellationToken,
    cb_registry: Arc<CircuitBreakerRegistry>,
    engine_ready: Arc<std::sync::atomic::AtomicBool>,
    federation: Option<Arc<orch8_engine::federation::FederationClient>>,
    failover: Option<federation_wiring::FailoverSettings>,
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
    // Active-passive: a standby node reports not-ready and never runs the
    // scheduler until its region holds the fence; once active, losing the
    // fence (or being unable to read it past the blind window) shuts the
    // whole process down so the orchestrator restarts it as a standby.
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
    // Share the same breaker registry the HTTP API exposes, so admin resets
    // hit the same in-memory state the scheduler consults — and so the
    // engine's check/record_* calls roll up into the rows persisted by the
    // inspection endpoints.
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
        // Supervised (L2-05): a panic restarts the loop with backoff instead
        // of silently ending alert evaluation for the process lifetime.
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
        // Run the engine on its own task so a panic surfaces here as a
        // `JoinError` instead of unwinding past the readiness bookkeeping
        // below (L2-01).
        let outcome = tokio::spawn(async move { engine.run().await }).await;
        // The tick loop has exited. Whether by error, panic or clean stop,
        // the scheduler is no longer executing work — clear the readiness
        // flag so `/health/ready` returns 503 and the load balancer drains
        // this node.
        engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
        let unexpected = !shutdown.is_cancelled();
        match outcome {
            Ok(Ok(())) if !unexpected => {}
            Ok(Ok(())) => tracing::error!("engine stopped while the server was still running"),
            Ok(Err(e)) => tracing::error!(error = %e, "Engine tick loop exited with error"),
            Err(join_err) => tracing::error!(error = %join_err, "Engine task panicked"),
        }
        if unexpected {
            // Fail fast: stop the whole process (HTTP, gRPC, workers) and
            // exit non-zero so the orchestrator restarts it, rather than
            // keep serving an API whose scheduler is dead (L2-01/L2-04).
            ENGINE_FAILED.store(true, std::sync::atomic::Ordering::SeqCst);
            shutdown.cancel();
        }
    })
}

/// Push-outbox retention sweep cadence (in 1s drain ticks): keeps
/// `push_wake_outbox` bounded even when no provider is configured.
const PUSH_PRUNE_EVERY_TICKS: u32 = 600;

fn spawn_push_outbox_worker(
    storage: Arc<dyn StorageBackend>,
    provider: Arc<dyn orch8_push::PushProvider>,
    crypto: Option<&orch8_api::ContinuityCrypto>,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let store: Arc<dyn orch8_push::PushOutboxStore> = storage;
    // `ORCH8_PUSH_CONCURRENCY`: simultaneous provider calls per drain
    // (default 32, clamped 1..=256).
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
                    // Shutdown must not wait out a slow provider call: dropping
                    // the drain aborts in-flight sends, whose leases expire and
                    // are re-driven by the next node/run.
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

async fn begin_http_drain(
    shutdown: CancellationToken,
    engine_ready: Arc<std::sync::atomic::AtomicBool>,
) {
    shutdown.cancelled().await;
    engine_ready.store(false, std::sync::atomic::Ordering::Relaxed);
    tracing::info!("Shutting down gracefully...");
}

async fn serve_with_shutdown(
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

async fn finish_process_drain(
    deadline: tokio::time::Instant,
    http: impl std::future::Future<Output = std::io::Result<()>>,
    services: impl std::future::Future<Output = ()>,
    telemetry: impl std::future::Future<Output = ()>,
) -> std::io::Result<()> {
    // Give telemetry only the time left after both the HTTP server and the
    // background services have drained.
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

async fn drain_shutdown(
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
        // Flush only after the writers have stopped, using the time left in
        // the original drain budget.
        phase = "circuit-breaker persistence";
        flush_breakers.await;
    })
    .await
    .is_err()
    {
        tracing::warn!(%phase, ?drain_timeout, "Shutdown drain timed out, forcing exit");
    }
}

/// Maximum config file size (1 MiB). Prevents local `DoS` from a maliciously
/// large config file being read entirely into memory at startup.
const MAX_CONFIG_FILE_BYTES: u64 = 1_048_576;

fn load_config(path: &str) -> anyhow::Result<EngineConfig> {
    let mut config = match std::fs::metadata(path) {
        Ok(metadata) => {
            let size = metadata.len();
            if size > MAX_CONFIG_FILE_BYTES {
                anyhow::bail!(
                    "Config file at {path} is {size} bytes, exceeding the maximum of {MAX_CONFIG_FILE_BYTES} bytes"
                );
            }
            let contents = std::fs::read_to_string(path)
                .with_context(|| format!("Failed to read config file {path}"))?;
            toml::from_str::<EngineConfig>(&contents).context("Failed to parse config TOML")?
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // Not an error — config file is optional.
            eprintln!("No config file found at {path}, using defaults + env vars");
            EngineConfig::default()
        }
        Err(e) => {
            // File exists but can't be read — that's a real error.
            return Err(anyhow::anyhow!("Failed to read config file {path}: {e}"));
        }
    };
    apply_env_overrides(&mut config)?;
    Ok(config)
}

/// Parse a numeric env override. A set-but-unparseable value is warned about
/// and ignored (keeping the configured/default value) instead of being
/// silently swallowed — a typo like `ORCH8_BATCH_SIZE=50o` must be visible to
/// the operator. Uses `eprintln!` because `load_config` runs before the
/// tracing subscriber is installed, so a `tracing::warn!` here would be
/// dropped (mirrors the "no config file" notice in `load_config`).
fn env_parse<T: std::str::FromStr>(name: &str) -> Option<T> {
    let val = std::env::var(name).ok()?;
    if let Ok(n) = val.parse::<T>() {
        Some(n)
    } else {
        eprintln!(
            "Warning: {name}={val:?} is not a valid number; ignoring it and keeping the configured/default value"
        );
        None
    }
}

/// Decode an executor join token into `[node]`: role `executor` (unless the
/// operator explicitly chose `edge`), managed-control identity, labels and
/// region. The worker id suffix is the container/host name so every replica
/// gets a distinct, stable identity.
fn apply_join_token(config: &mut EngineConfig, raw: &str) -> anyhow::Result<()> {
    let token = orch8_types::join_token::JoinToken::parse(raw)
        .map_err(|e| anyhow::anyhow!("ORCH8_JOIN_TOKEN is invalid: {e}"))?;
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .unwrap_or_default();
    let keep_edge = config.node.role == NodeRole::Edge;
    token.apply_to_config(config, &host);
    if keep_edge {
        config.node.role = NodeRole::Edge;
    }
    Ok(())
}

/// `[executor]` (remote executor mode) environment overrides.
fn apply_executor_env_overrides(config: &mut EngineConfig) -> anyhow::Result<()> {
    if let Ok(val) = std::env::var("ORCH8_EXECUTOR_TRANSPORT") {
        config.executor.transport = serde_json::from_value(serde_json::Value::String(val))
            .context("ORCH8_EXECUTOR_TRANSPORT must be auto, grpc, or http")?;
    }
    if let Ok(val) = std::env::var("ORCH8_EXECUTOR_API_URL") {
        config.executor.api_url = val;
    }
    if let Ok(val) = std::env::var("ORCH8_EXECUTOR_CA_CERT") {
        config.executor.ca_cert_path = val;
    }
    if let Ok(val) = std::env::var("ORCH8_EXECUTOR_HANDLERS") {
        config.executor.handlers = val
            .split(',')
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .map(ToOwned::to_owned)
            .collect();
    }
    if let Some(n) = env_parse("ORCH8_EXECUTOR_MAX_CONCURRENT_TASKS") {
        config.executor.max_concurrent_tasks = n;
    }
    if let Some(n) = env_parse("ORCH8_EXECUTOR_POLL_INTERVAL_MS") {
        config.executor.poll_interval_ms = n;
    }
    if let Some(n) = env_parse("ORCH8_EXECUTOR_DRAIN_TIMEOUT_SECS") {
        config.executor.drain_timeout_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_EXECUTOR_HEARTBEAT_SECS") {
        config.executor.heartbeat_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_EXECUTOR_EXTERNALIZE_BYTES") {
        config.executor.externalize_bytes = n;
    }
    if let Ok(val) = std::env::var("ORCH8_CREDENTIALS_DIR") {
        config.executor.credentials_dir = val;
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn apply_env_overrides(config: &mut EngineConfig) -> anyhow::Result<()> {
    if let Ok(value) = std::env::var("ORCH8_WASM_PREWARM_REVISIONS") {
        config.node.wasm_prewarm_revisions = value
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(|id| uuid::Uuid::parse_str(id).map(orch8_types::ids::SequenceId::from_uuid))
            .collect::<Result<_, _>>()
            .context("ORCH8_WASM_PREWARM_REVISIONS must contain comma-separated sequence UUIDs")?;
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_BACKEND") {
        config.artifacts.backend = val;
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_PATH") {
        config.artifacts.path = val;
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_S3_BUCKET") {
        config.artifacts.s3_bucket = val;
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_S3_REGION") {
        config.artifacts.s3_region = val;
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_S3_ENDPOINT") {
        config.artifacts.s3_endpoint = val;
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_S3_ACCESS_KEY_ID") {
        config.artifacts.s3_access_key_id = val.into();
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_S3_SECRET_ACCESS_KEY") {
        config.artifacts.s3_secret_access_key = val.into();
    }
    if let Ok(val) = std::env::var("ORCH8_ARTIFACT_S3_ALLOW_HTTP") {
        config.artifacts.s3_allow_http = val == "true" || val == "1";
    }
    if let Some(secs) = env_parse("ORCH8_ARTIFACT_RETENTION_SECS") {
        config.engine.artifact_retention_secs = secs;
    }
    if let Some(secs) = env_parse("ORCH8_INSTANCE_RETENTION_SECS") {
        config.engine.instance_retention_secs = secs;
    }
    if let Some(n) = env_parse("ORCH8_CIRCUIT_BREAKER_FAILURE_THRESHOLD") {
        config.circuit_breaker.failure_threshold = n;
    }
    if let Some(secs) = env_parse("ORCH8_CIRCUIT_BREAKER_COOLDOWN_SECS") {
        config.circuit_breaker.cooldown_secs = secs;
    }
    if let Ok(val) = std::env::var("ORCH8_STORAGE_BACKEND") {
        config.database.backend = val;
    }
    if let Ok(url) = std::env::var("ORCH8_DATABASE_URL") {
        config.database.url = url.into();
    }
    if let Some(n) = env_parse("ORCH8_DATABASE_MAX_CONNECTIONS") {
        config.database.max_connections = n;
    }
    if let Ok(val) = std::env::var("ORCH8_LOG_LEVEL") {
        config.logging.level = val;
    }
    if let Ok(val) = std::env::var("ORCH8_LOG_JSON") {
        config.logging.json = val == "true" || val == "1";
    }
    if let Ok(val) = std::env::var("ORCH8_OTLP_ENDPOINT") {
        config.telemetry.otlp_endpoint = val;
    }
    if let Ok(val) = std::env::var("ORCH8_OTLP_PROTOCOL") {
        config.telemetry.otlp_protocol = val;
    }
    if let Ok(val) = std::env::var("ORCH8_HTTP_ADDR") {
        config.api.http_addr = val;
    }
    if let Ok(val) = std::env::var("ORCH8_GRPC_ADDR") {
        config.api.grpc_addr = val;
    }
    if let Ok(val) = std::env::var("ORCH8_NODE_ROLE") {
        config.node.role = serde_json::from_value(serde_json::Value::String(val))
            .context("ORCH8_NODE_ROLE must be all_in_one, control, executor, gateway, or edge")?;
    }
    // Executor join token (contract: `o8x1.<b64url(json)>`). Applied before
    // the individual ORCH8_MANAGED_CONTROL_* variables so those still win.
    if let Ok(raw) = std::env::var("ORCH8_JOIN_TOKEN")
        && !raw.trim().is_empty()
    {
        apply_join_token(config, &raw)?;
    }
    if let Ok(val) = std::env::var("ORCH8_MANAGED_CONTROL_ENDPOINT") {
        config.node.managed_control_endpoint = val;
    }
    if let Ok(val) = std::env::var("ORCH8_MANAGED_CONTROL_API_KEY") {
        config.node.managed_control_api_key = val.into();
    }
    if let Ok(val) = std::env::var("ORCH8_MANAGED_CONTROL_TENANT_ID") {
        config.node.managed_control_tenant_id = val;
    }
    if let Ok(val) = std::env::var("ORCH8_MANAGED_CONTROL_WORKER_ID") {
        config.node.managed_control_worker_id = val;
    }
    if let Ok(val) = std::env::var("ORCH8_MANAGED_CONTROL_RUNTIME_ID") {
        config.node.managed_control_runtime_id = val;
    }
    apply_executor_env_overrides(config)?;
    if let Ok(val) = std::env::var("ORCH8_CLOUD_OBSERVABILITY_ENDPOINT") {
        config.cloud_observability.endpoint = val;
    }
    if let Ok(val) = std::env::var("ORCH8_CLOUD_OBSERVABILITY_API_KEY") {
        config.cloud_observability.api_key = val.into();
    }
    if let Ok(val) = std::env::var("ORCH8_CLOUD_OBSERVABILITY_ENGINE_ID") {
        config.cloud_observability.engine_id = val;
    }
    if let Some(n) = env_parse("ORCH8_CLOUD_OBSERVABILITY_INTERVAL_MS") {
        config.cloud_observability.interval_ms = n;
    }
    if let Ok(val) = std::env::var("ORCH8_GRPC_TLS_CERT_PATH") {
        config.api.grpc_tls_cert_path = val;
    }
    if let Ok(val) = std::env::var("ORCH8_GRPC_TLS_KEY_PATH") {
        config.api.grpc_tls_key_path = val;
    }
    if let Ok(val) = std::env::var("ORCH8_GRPC_TLS_CLIENT_CA_PATH") {
        config.api.grpc_tls_client_ca_path = val;
    }
    if let Some(n) = env_parse("ORCH8_GRPC_TLS_RELOAD_INTERVAL_SECS") {
        config.api.grpc_tls_reload_interval_secs = n;
    }
    if let Ok(val) = std::env::var("ORCH8_GRPC_MTLS_IDENTITIES") {
        config.api.grpc_mtls_identities = val;
    }
    if let Ok(val) = std::env::var("ORCH8_CORS_ORIGINS") {
        config.api.cors_origins = val;
    }
    if let Ok(val) = std::env::var(orch8_api::embed::token::SECRET_ENV) {
        config.embed.token_secret = val.into();
    }
    if let Ok(val) = std::env::var("ORCH8_EMBED_TOKEN_SECRET_PREVIOUS") {
        config.embed.token_secret_previous = val.into();
    }
    if let Ok(val) = std::env::var(orch8_api::embed::token::ALLOWED_ORIGINS_ENV) {
        config.embed.allowed_origins = val;
    }
    if let Ok(val) = std::env::var("ORCH8_EMBED_SANDBOX_HANDLERS") {
        config.embed.sandbox_handlers = val;
    }
    if let Ok(val) = std::env::var(orch8_api::license::LICENSE_KEY_ENV) {
        config.license.key = val.into();
    }
    if let Some(n) = env_parse("ORCH8_TICK_INTERVAL_MS") {
        config.engine.tick_interval_ms = n;
    }
    if let Some(n) = env_parse("ORCH8_CRON_TICK_SECS") {
        config.engine.cron_tick_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_LIVENESS_STALE_SECS") {
        config.engine.liveness_stale_secs = n;
    }
    // Crash-recovery window (`engine.stale_instance_threshold_secs`): a
    // `running` instance whose lease has not been renewed for this long is
    // reclaimed. Lets crash/restart E2E suites recover in seconds.
    if let Some(n) = env_parse("ORCH8_STALE_INSTANCE_THRESHOLD_SECS") {
        config.engine.stale_instance_threshold_secs = n;
    }
    // Reaper cadence/threshold overrides. Defaults (tick 30s / stale 60s for
    // worker tasks, 60s / 120s for nodes) are sane for production but make
    // reclamation tests wait minutes; the E2E harness sets these low so the
    // worker-reaper suites run in seconds.
    if let Some(n) = env_parse("ORCH8_WORKER_REAPER_TICK_SECS") {
        config.engine.worker_reaper_tick_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_WORKER_REAPER_STALE_SECS") {
        config.engine.worker_reaper_stale_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_NODE_REAPER_TICK_SECS") {
        config.engine.node_reaper_tick_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_NODE_REAPER_STALE_SECS") {
        config.engine.node_reaper_stale_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_BATCH_SIZE") {
        config.engine.batch_size = n;
    }
    if let Some(n) = env_parse("ORCH8_MAX_INSTANCES_PER_TENANT") {
        config.engine.max_instances_per_tenant = n;
    }
    if let Some(n) = env_parse("ORCH8_MAX_CONCURRENT_STEPS") {
        config.engine.max_concurrent_steps = n;
    }
    if let Some(n) = env_parse("ORCH8_EXTERNALIZE_THRESHOLD") {
        config.engine.externalize_output_threshold = n;
    }
    if let Ok(val) = std::env::var("ORCH8_WEBHOOK_URLS") {
        config.engine.webhooks.urls = val.split(',').map(|s| s.trim().to_string()).collect();
    }
    if let Ok(val) = std::env::var("ORCH8_WEBHOOK_SECRET") {
        config.engine.webhooks.secret = (!val.is_empty()).then(|| val.into());
    }
    if let Some(secs) = env_parse("ORCH8_WEBHOOK_RETRY_WINDOW_SECS") {
        config.engine.webhooks.retry_window_secs = secs;
    }
    if let Some(secs) = env_parse("ORCH8_WEBHOOK_PARKED_RETENTION_SECS") {
        config.engine.webhooks.parked_retention_secs = secs;
    }
    if let Ok(val) = std::env::var("ORCH8_API_KEY") {
        config.api.api_key = val.into();
    }
    if let Ok(val) = std::env::var("ORCH8_PUBLIC_URL") {
        config.api.public_url = val.trim().to_string();
    }
    if let Some(enabled) = env_parse::<bool>("ORCH8_ALERTS_ENABLED") {
        config.alerts.enabled = enabled;
    }
    if let Some(n) = env_parse("ORCH8_ALERTS_EVAL_INTERVAL_SECS") {
        config.alerts.eval_interval_secs = n;
    }
    // `ORCH8_MAX_CONCURRENT_REQUESTS` is the preferred name; the older
    // `ORCH8_RATE_LIMIT_RPS` is still accepted as an alias (Perf#10). The
    // alias is consulted when the preferred var is unset OR fails to parse
    // (the parse failure itself is warned about inside `env_parse`).
    if let Some(n) =
        env_parse("ORCH8_MAX_CONCURRENT_REQUESTS").or_else(|| env_parse("ORCH8_RATE_LIMIT_RPS"))
    {
        config.api.max_concurrent_requests = n;
    }
    if let Ok(val) = std::env::var("ORCH8_REQUIRE_TENANT_HEADER") {
        config.api.require_tenant_header = val == "true" || val == "1";
    }
    if let Ok(val) = std::env::var("ORCH8_RUN_MIGRATIONS") {
        config.database.run_migrations = val == "true" || val == "1";
    }
    if let Ok(val) = std::env::var("ORCH8_DATABASE_SEARCH_PATH")
        && !val.is_empty()
    {
        config.database.search_path = Some(val);
    }
    Ok(())
}

/// Initialize OTLP trace export, then the tracing subscriber (which needs the
/// OpenTelemetry layer at construction time). Returns the guard used to flush
/// buffered spans on shutdown — inert when no OTLP endpoint is configured.
fn init_observability(config: &EngineConfig) -> anyhow::Result<telemetry::OtelGuard> {
    let otel = telemetry::init(&config.telemetry)?;
    init_logging(&config.logging, &otel);
    if otel.is_enabled() {
        tracing::info!(
            endpoint = %config.telemetry.otlp_endpoint,
            protocol = "grpc",
            "OTLP trace export enabled"
        );
    }
    Ok(otel)
}

fn init_logging(config: &orch8_types::config::LoggingConfig, otel: &telemetry::OtelGuard) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let filter = match EnvFilter::try_from_default_env() {
        Ok(f) => f,
        Err(e) => {
            // The subscriber isn't installed yet, so a `tracing::warn!` here
            // would be silently dropped — report straight to stderr. An unset
            // RUST_LOG is the normal case and stays quiet.
            if let Ok(rust_log) = std::env::var("RUST_LOG") {
                eprintln!(
                    "warning: RUST_LOG={rust_log:?} is invalid ({e}); falling back to configured log level {:?}",
                    config.level
                );
            }
            EnvFilter::new(&config.level)
        }
    };

    // Write logs to stderr so stdout stays clean for well-behaved pipe
    // consumers. When the server is spawned as a child process (e.g. the
    // e2e test harness) stdout is often left unconsumed; routing tracing
    // output to stderr prevents the stdout pipe buffer from filling up
    // (~64KB on macOS/Linux) and blocking the scheduler's tick loop on
    // its next log write.
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_target(true)
        .with_thread_ids(false)
        .with_file(false)
        .with_line_number(false);

    // The OTel layer is `None` when no OTLP endpoint is configured (or the
    // `otlp` feature is off) — `Option<Layer>` composes as a no-op, keeping
    // the zero-config subscriber identical to the pre-OTLP stack.
    let registry = tracing_subscriber::registry()
        .with(filter)
        .with(otel.layer())
        // Capture in-process handler logs scoped to each `orch8.step` span and
        // persist them to `step_logs` (the storage sink is wired separately).
        .with(orch8_engine::step_logs::StepLogLayer);

    if config.json {
        registry.with(fmt_layer.json()).init();
    } else {
        registry.with(fmt_layer).init();
    }
}

fn print_startup_banner(config: &EngineConfig, insecure_auth: bool, insecure_storage: bool) {
    let version = env!("CARGO_PKG_VERSION");
    let backend = &config.database.backend;
    let http = &config.api.http_addr;
    let grpc = &config.api.grpc_addr;
    let auth = if insecure_auth {
        "disabled (--insecure-auth)"
    } else if config.api.api_key.is_empty() {
        "none"
    } else {
        "api-key"
    };
    let encryption_key_set = !config.engine.encryption_key.is_empty()
        || std::env::var("ORCH8_ENCRYPTION_KEY").is_ok_and(|k| !k.is_empty());
    let encryption = if encryption_key_set {
        "AES-256-GCM"
    } else if insecure_storage {
        "off (--insecure-storage)"
    } else {
        "off"
    };
    let tenant = if config.api.require_tenant_header {
        "required"
    } else {
        "optional"
    };
    let tick = config.engine.tick_interval_ms;
    let batch = config.engine.batch_size;
    let concurrency = config.engine.max_concurrent_steps;
    let role = config.node.role;

    tracing::info!("Starting Orch8.io engine v{version}");
    tracing::info!("  role={role:?}  storage={backend}  http={http}  grpc={grpc}");
    tracing::info!("  auth={auth}  encryption={encryption}  tenant-header={tenant}");
    tracing::info!("  tick={tick}ms  batch={batch}  max-concurrent-steps={concurrency}");
    tracing::info!("© Oleksii Vasylenko Tecnologia LTDA — BUSL-1.1 — https://orch8.io");
}

fn parse_cors_origins(origins: &str) -> Vec<http::HeaderValue> {
    origins
        .split(',')
        .map(str::trim)
        .filter(|o| !o.is_empty())
        .filter_map(|o| match o.trim_end_matches('/').parse() {
            Ok(value) => Some(value),
            Err(error) => {
                tracing::warn!(origin = %o, %error, "Ignoring unparseable CORS origin");
                None
            }
        })
        .collect()
}

/// Browser-callable embed paths (token minting stays server-to-server).
fn is_embed_cors_path(path: &str) -> bool {
    let path = path.strip_prefix(API_V1_PREFIX).unwrap_or(path);
    path.starts_with("/embed/") && !path.starts_with("/embed/tokens")
}

/// CORS for the API. `origins` (`api.cors_origins`) apply to every route;
/// `embed_origins` (`[embed] allowed_origins`) are admitted only on the
/// embed-token routes, so an embedding site never gains CORS access to the
/// management API.
fn build_cors_layer(origins: &str, embed_origins: &str) -> CorsLayer {
    use http::Method;
    use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderName};

    let layer = CorsLayer::new()
        // Cache preflights (browsers cap this at ~2h) so a browser runtime's
        // `fetch(…, {keepalive: true})` release during `pagehide` is not
        // blocked on a fresh preflight round-trip.
        .max_age(std::time::Duration::from_secs(7_200))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            CONTENT_TYPE,
            AUTHORIZATION,
            HeaderName::from_static("x-api-key"),
            // Tenant header is required by `tenant_middleware` — browsers
            // that don't see it in the preflight `Access-Control-Allow-Headers`
            // response strip it from the actual request and the API returns
            // 400 BAD_REQUEST, which looks like an auth bug to the SPA.
            HeaderName::from_static("x-tenant-id"),
            HeaderName::from_static("x-orch8-sub-tenant"),
            // Trigger secret + replay-protection headers — webhooks called
            // from browsers (dashboard test fire, SaaS-embedded widgets) need
            // these to survive the preflight.
            HeaderName::from_static("x-trigger-secret"),
            HeaderName::from_static("x-trigger-timestamp"),
            HeaderName::from_static("x-trigger-nonce"),
            HeaderName::from_static("x-orch8-signature"),
        ])
        .expose_headers([HeaderName::from_static(orch8_api::license::LICENSE_HEADER)]);

    let api_any = origins.trim() == "*";
    if embed_origins.trim().is_empty() {
        return if api_any {
            layer.allow_origin(AllowOrigin::any())
        } else {
            layer.allow_origin(parse_cors_origins(origins))
        };
    }
    let api_list = parse_cors_origins(origins);
    let embed_any = embed_origins.trim() == "*";
    let embed_list = parse_cors_origins(embed_origins);
    layer.allow_origin(AllowOrigin::predicate(move |origin, parts| {
        api_any
            || api_list.contains(origin)
            || (is_embed_cors_path(parts.uri.path()) && (embed_any || embed_list.contains(origin)))
    }))
}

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
