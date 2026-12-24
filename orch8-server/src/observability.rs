use orch8_api::metrics::MetricsState;
use orch8_types::config::EngineConfig;
use tracing_subscriber::EnvFilter;

pub(crate) fn init_prometheus() -> anyhow::Result<MetricsState> {
    let prometheus_handle = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = prometheus_handle.handle();
    metrics::set_global_recorder(prometheus_handle)
        .context("failed to install Prometheus recorder")?;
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

pub(crate) fn init_observability(
    config: &EngineConfig,
) -> anyhow::Result<super::telemetry::OtelGuard> {
    let otel = super::telemetry::init(&config.telemetry)?;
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

pub(crate) fn init_logging(
    config: &orch8_types::config::LoggingConfig,
    otel: &super::telemetry::OtelGuard,
) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let filter = match EnvFilter::try_from_default_env() {
        Ok(f) => f,
        Err(e) => {
            if let Ok(rust_log) = std::env::var("RUST_LOG") {
                eprintln!(
                    "warning: RUST_LOG={rust_log:?} is invalid ({e}); falling back to configured log level {:?}",
                    config.level
                );
            }
            EnvFilter::new(&config.level)
        }
    };

    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_target(true)
        .with_thread_ids(false)
        .with_file(false)
        .with_line_number(false);

    let registry = tracing_subscriber::registry()
        .with(filter)
        .with(otel.layer())
        .with(orch8_engine::step_logs::StepLogLayer);

    if config.json {
        registry.with(fmt_layer.json()).init();
    } else {
        registry.with(fmt_layer).init();
    }
}

pub(crate) fn print_startup_banner(
    config: &EngineConfig,
    insecure_auth: bool,
    insecure_storage: bool,
) {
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

use anyhow::Context;
