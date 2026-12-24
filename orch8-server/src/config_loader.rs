use anyhow::Context;
use orch8_types::config::{EngineConfig, NodeRole};

pub(crate) const MAX_CONFIG_FILE_BYTES: u64 = 1_048_576;

pub(crate) fn load_config(path: &str) -> anyhow::Result<EngineConfig> {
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
            eprintln!("No config file found at {path}, using defaults + env vars");
            EngineConfig::default()
        }
        Err(e) => {
            return Err(anyhow::anyhow!("Failed to read config file {path}: {e}"));
        }
    };
    apply_env_overrides(&mut config)?;
    Ok(config)
}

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

pub(crate) fn apply_join_token(config: &mut EngineConfig, raw: &str) -> anyhow::Result<()> {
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

pub(crate) fn apply_env_overrides(config: &mut EngineConfig) -> anyhow::Result<()> {
    apply_artifact_env(config)?;
    apply_database_env(config);
    apply_logging_telemetry_env(config);
    apply_api_env(config);
    apply_node_env(config)?;
    apply_executor_env_overrides(config)?;
    apply_cloud_observability_env(config);
    apply_tls_env(config);
    apply_embed_license_env(config);
    apply_engine_env(config);
    Ok(())
}

fn apply_artifact_env(config: &mut EngineConfig) -> anyhow::Result<()> {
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
    Ok(())
}

fn apply_database_env(config: &mut EngineConfig) {
    if let Ok(val) = std::env::var("ORCH8_STORAGE_BACKEND") {
        config.database.backend = val;
    }
    if let Ok(url) = std::env::var("ORCH8_DATABASE_URL") {
        config.database.url = url.into();
    }
    if let Some(n) = env_parse("ORCH8_DATABASE_MAX_CONNECTIONS") {
        config.database.max_connections = n;
    }
    if let Ok(val) = std::env::var("ORCH8_RUN_MIGRATIONS") {
        config.database.run_migrations = val == "true" || val == "1";
    }
    if let Ok(val) = std::env::var("ORCH8_DATABASE_SEARCH_PATH")
        && !val.is_empty()
    {
        config.database.search_path = Some(val);
    }
}

fn apply_logging_telemetry_env(config: &mut EngineConfig) {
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
}

fn apply_api_env(config: &mut EngineConfig) {
    if let Ok(val) = std::env::var("ORCH8_HTTP_ADDR") {
        config.api.http_addr = val;
    }
    if let Ok(val) = std::env::var("ORCH8_GRPC_ADDR") {
        config.api.grpc_addr = val;
    }
    if let Ok(val) = std::env::var("ORCH8_API_KEY") {
        config.api.api_key = val.into();
    }
    if let Ok(val) = std::env::var("ORCH8_PUBLIC_URL") {
        config.api.public_url = val.trim().to_string();
    }
    if let Ok(val) = std::env::var("ORCH8_CORS_ORIGINS") {
        config.api.cors_origins = val;
    }
    if let Ok(val) = std::env::var("ORCH8_REQUIRE_TENANT_HEADER") {
        config.api.require_tenant_header = val == "true" || val == "1";
    }
    if let Some(n) =
        env_parse("ORCH8_MAX_CONCURRENT_REQUESTS").or_else(|| env_parse("ORCH8_RATE_LIMIT_RPS"))
    {
        config.api.max_concurrent_requests = n;
    }
    if let Some(enabled) = env_parse::<bool>("ORCH8_ALERTS_ENABLED") {
        config.alerts.enabled = enabled;
    }
    if let Some(n) = env_parse("ORCH8_ALERTS_EVAL_INTERVAL_SECS") {
        config.alerts.eval_interval_secs = n;
    }
}

fn apply_node_env(config: &mut EngineConfig) -> anyhow::Result<()> {
    if let Ok(val) = std::env::var("ORCH8_NODE_ROLE") {
        config.node.role = serde_json::from_value(serde_json::Value::String(val))
            .context("ORCH8_NODE_ROLE must be all_in_one, control, executor, gateway, or edge")?;
    }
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
    Ok(())
}

fn apply_cloud_observability_env(config: &mut EngineConfig) {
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
}

fn apply_tls_env(config: &mut EngineConfig) {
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
}

fn apply_embed_license_env(config: &mut EngineConfig) {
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
}

fn apply_engine_env(config: &mut EngineConfig) {
    if let Some(n) = env_parse("ORCH8_TICK_INTERVAL_MS") {
        config.engine.tick_interval_ms = n;
    }
    if let Some(n) = env_parse("ORCH8_CRON_TICK_SECS") {
        config.engine.cron_tick_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_LIVENESS_STALE_SECS") {
        config.engine.liveness_stale_secs = n;
    }
    if let Some(n) = env_parse("ORCH8_STALE_INSTANCE_THRESHOLD_SECS") {
        config.engine.stale_instance_threshold_secs = n;
    }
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
}
