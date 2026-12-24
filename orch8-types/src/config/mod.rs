mod alerts;
mod api;
mod artifacts;
mod cloud;
mod database;
mod embed;
mod executor;
mod node;
mod scheduler;
mod secret;

pub use alerts::{AlertsConfig, CircuitBreakerConfig, ConfiguredAlertRule};
pub use api::{ApiConfig, LoggingConfig, TelemetryConfig};
pub use artifacts::{ArtifactBackend, ArtifactConfig};
pub use cloud::{CloudObservabilityConfig, LicenseConfig};
pub use database::DatabaseConfig;
pub use embed::EmbedConfig;
pub use executor::{ExecutorConfig, ExecutorTransport};
pub use node::{NODE_HEARTBEAT_INTERVAL_SECS, NodeConfig, NodeRole};
pub use scheduler::{ExternalizationMode, SchedulerConfig, WebhookConfig};
pub use secret::{REDACTED_PLACEHOLDER, SecretString};

const fn default_true() -> bool {
    true
}

use serde::{Deserialize, Serialize};

/// Top-level configuration. Layered: TOML file -> env vars -> CLI flags.
///
/// Every config section uses `deny_unknown_fields` (M3): a typo such as
/// `encryption-key` for `encryption_key` used to be ignored silently, which
/// meant "no encryption at rest" without any startup error. Documented
/// aliases (e.g. `api.rate_limit_rps`) remain accepted.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    #[serde(default)]
    pub node: NodeConfig,
    #[serde(default)]
    pub database: DatabaseConfig,
    #[serde(default)]
    pub engine: SchedulerConfig,
    #[serde(default)]
    pub api: ApiConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    #[serde(default)]
    pub artifacts: ArtifactConfig,
    #[serde(default)]
    pub telemetry: TelemetryConfig,
    #[serde(default)]
    pub alerts: AlertsConfig,
    #[serde(default)]
    pub circuit_breaker: CircuitBreakerConfig,
    #[serde(default)]
    pub embed: EmbedConfig,
    #[serde(default)]
    pub license: LicenseConfig,
    #[serde(default)]
    pub cloud_observability: CloudObservabilityConfig,
    #[serde(default)]
    pub executor: ExecutorConfig,
}

impl EngineConfig {
    #[must_use]
    pub fn is_remote_executor(&self) -> bool {
        self.node.role == NodeRole::Executor
            && !self.node.managed_control_endpoint.trim().is_empty()
            && self.database.url.is_empty()
    }

    #[allow(clippy::too_many_lines)]
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();

        if self.node.wasm_prewarm_revisions.len() > 64 {
            errors.push("node.wasm_prewarm_revisions accepts at most 64 revisions".into());
        }
        if self.node.role == NodeRole::Gateway {
            if self.api.api_key.is_empty() {
                errors.push("node.role=gateway requires api.api_key".into());
            }
            if !self.api.require_tenant_header {
                errors.push("node.role=gateway requires api.require_tenant_header=true".into());
            }
            if self.engine.encryption_key.is_empty() {
                errors.push("node.role=gateway requires engine.encryption_key".into());
            }
            if self.api.grpc_tls_cert_path.is_empty()
                || self.api.grpc_tls_key_path.is_empty()
                || self.api.grpc_tls_client_ca_path.is_empty()
            {
                errors.push("node.role=gateway requires gRPC mTLS certificate paths".into());
            }
            if self
                .api
                .http_addr
                .parse::<std::net::SocketAddr>()
                .map_or(true, |address| !address.ip().is_loopback())
            {
                errors.push(
                    "node.role=gateway requires api.http_addr on loopback behind a TLS proxy"
                        .into(),
                );
            }
        }
        if !self.node.managed_control_headers.is_empty() {
            if self.node.managed_control_endpoint.is_empty() {
                errors.push(
                    "node.managed_control_headers requires node.managed_control_endpoint".into(),
                );
            }
            if let Err(crate::join_token::JoinTokenError::Field { reason, .. }) =
                crate::join_token::validate_routing_headers(&self.node.managed_control_headers)
            {
                errors.push(format!("node.managed_control_headers: {reason}"));
            }
        }
        if !self.node.managed_control_endpoint.is_empty() {
            if !matches!(self.node.role, NodeRole::Executor | NodeRole::Edge) {
                errors.push(
                    "node.managed_control_endpoint requires node.role=executor or edge".into(),
                );
            }
            if !self.node.managed_control_endpoint.starts_with("https://") {
                errors.push("node.managed_control_endpoint must use HTTPS".into());
            }
            if self.node.managed_control_api_key.is_empty()
                || self.node.managed_control_tenant_id.trim().is_empty()
                || self.node.managed_control_worker_id.trim().is_empty()
                || self
                    .node
                    .managed_control_runtime_id
                    .parse::<uuid::Uuid>()
                    .is_err()
            {
                errors.push(
                    "managed control requires API key, tenant, worker id, and UUID runtime id"
                        .into(),
                );
            }
        }

        if self.is_remote_executor() {
            self.executor.validate_into(&mut errors);
        }

        // Database
        match self.database.backend.as_str() {
            "postgres" | "sqlite" => {}
            other => errors.push(format!(
                "database.backend: unknown backend \"{other}\" (expected \"postgres\" or \"sqlite\")"
            )),
        }
        if self.database.max_connections == 0 {
            errors.push("database.max_connections must be > 0".into());
        }
        if self.database.sqlite_max_connections == 0 {
            errors.push("database.sqlite_max_connections must be > 0".into());
        }
        if !(1..=i32::MAX as u32).contains(&self.database.sqlite_busy_timeout_ms) {
            errors.push("database.sqlite_busy_timeout_ms must be between 1 and 2147483647".into());
        }
        // Engine / scheduler
        if self.engine.tick_interval_ms == 0 {
            errors.push("engine.tick_interval_ms must be > 0".into());
        }
        if self.engine.batch_size == 0 {
            errors.push("engine.batch_size must be > 0".into());
        }
        if self.engine.max_concurrent_steps == 0 {
            errors.push("engine.max_concurrent_steps must be > 0".into());
        }
        for (name, seconds) in [
            (
                "worker_reaper_tick_secs",
                self.engine.worker_reaper_tick_secs,
            ),
            ("node_reaper_tick_secs", self.engine.node_reaper_tick_secs),
            ("cron_tick_secs", self.engine.cron_tick_secs),
        ] {
            if seconds == 0 {
                errors.push(format!("engine.{name} must be > 0"));
            }
        }
        if self.engine.worker_reaper_stale_secs < 2 {
            errors.push("engine.worker_reaper_stale_secs must be >= 2".into());
        }
        if self.engine.node_reaper_stale_secs <= NODE_HEARTBEAT_INTERVAL_SECS {
            errors.push(format!(
                "engine.node_reaper_stale_secs must be greater than the node heartbeat interval ({NODE_HEARTBEAT_INTERVAL_SECS}s)"
            ));
        }
        if self.engine.webhooks.timeout_secs == 0 {
            errors.push("engine.webhooks.timeout_secs must be > 0".into());
        }
        if self.engine.stale_instance_threshold_secs > 0 && self.engine.tick_interval_ms > 0 {
            match self.engine.stale_instance_threshold_secs.checked_mul(1000) {
                Some(stale_ms) if stale_ms <= self.engine.tick_interval_ms => {
                    errors.push(
                        "engine.stale_instance_threshold_secs must be greater than tick_interval_ms"
                            .into(),
                    );
                }
                None => {
                    errors.push("engine.stale_instance_threshold_secs is too large".into());
                }
                _ => {}
            }
        }
        if !self.engine.encryption_key.is_empty()
            && (self.engine.encryption_key.expose().len() != 64
                || !self
                    .engine
                    .encryption_key
                    .expose()
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit()))
        {
            errors.push("engine.encryption_key must be exactly 64 hexadecimal characters".into());
        }

        if let Err(error) = self.artifacts.backend_kind() {
            errors.push(error);
        }

        // Logging
        match self.logging.level.as_str() {
            "trace" | "debug" | "info" | "warn" | "error" => {}
            other => errors.push(format!(
                "logging.level: unknown level \"{other}\" (expected trace/debug/info/warn/error)"
            )),
        }

        // Telemetry
        if self.telemetry.otlp_enabled() {
            match self.telemetry.otlp_protocol.as_str() {
                "grpc" | "" => {}
                other => errors.push(format!(
                    "telemetry.otlp_protocol: unsupported protocol \"{other}\" (only \"grpc\" is supported)"
                )),
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use database::default_database_url;

    #[test]
    fn secret_string_debug_never_reveals_value() {
        let s = SecretString::new("super-secret-token-123".into());
        let debug_out = format!("{s:?}");
        assert!(debug_out.contains("[REDACTED]"));
        assert!(!debug_out.contains("super-secret-token-123"));
    }

    #[test]
    fn secret_string_debug_shows_empty_distinctly() {
        let s = SecretString::default();
        let debug_out = format!("{s:?}");
        assert_eq!(debug_out, "SecretString(\"\")");
        assert!(!debug_out.contains("[REDACTED]"));
    }

    #[test]
    fn secret_string_display_matches_redact() {
        let empty = SecretString::default();
        assert_eq!(format!("{empty}"), "");

        let non_empty = SecretString::from("hunter2");
        assert_eq!(format!("{non_empty}"), "[REDACTED]");
    }

    #[test]
    fn secret_string_serialize_redacts_non_empty() {
        let s = SecretString::from("api-key-xyz");
        let json = serde_json::to_string(&s).unwrap();
        assert_eq!(json, "\"[REDACTED]\"");
    }

    #[test]
    fn secret_string_serialize_preserves_empty() {
        let empty = SecretString::default();
        assert_eq!(serde_json::to_string(&empty).unwrap(), "\"\"");
    }

    #[test]
    fn secret_string_deserialize_transparent() {
        let s: SecretString = serde_json::from_str("\"abc123\"").unwrap();
        assert_eq!(s.expose(), "abc123");
    }

    #[test]
    fn secret_string_deserialize_rejects_redaction_placeholder() {
        let err = serde_json::from_str::<SecretString>("\"[REDACTED]\"").unwrap_err();
        assert!(
            err.to_string().contains("redaction placeholder"),
            "unexpected error: {err}"
        );
        let s: SecretString = serde_json::from_str("\"[REDACTEDX]\"").unwrap();
        assert_eq!(s.expose(), "[REDACTEDX]");
    }

    #[test]
    fn secret_string_expose_returns_actual_value() {
        let s = SecretString::from("real-value");
        assert_eq!(s.expose(), "real-value");
    }

    #[test]
    fn secret_string_eq_is_constant_time_equiv() {
        let a = SecretString::from("hunter2");
        let b = SecretString::from("hunter2");
        let c = SecretString::from("hunter3");

        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_ne!(a, SecretString::from("hunter2-extra"));
    }

    #[test]
    fn secret_string_redact_distinguishes_empty() {
        assert_eq!(SecretString::default().redact(), "");
        assert_eq!(SecretString::from("x").redact(), "[REDACTED]");
    }

    #[test]
    fn secret_string_is_empty() {
        assert!(SecretString::default().is_empty());
        assert!(SecretString::from("").is_empty());
        assert!(!SecretString::from("a").is_empty());
    }

    #[test]
    fn default_database_url_is_empty_not_leaky() {
        let url = default_database_url();
        assert!(
            url.is_empty(),
            "default database URL must be empty — operators must supply a real value"
        );
    }

    #[test]
    fn engine_config_default_has_safe_values() {
        let cfg = EngineConfig::default();
        assert!(cfg.database.url.is_empty());
        assert!(cfg.api.api_key.is_empty());
        assert!(cfg.engine.encryption_key.is_empty());
        assert!(cfg.api.require_tenant_header);
    }

    #[test]
    fn database_config_parses_from_json() {
        let json = r#"{
            "database": {
                "backend": "sqlite",
                "url": "sqlite::memory:",
                "max_connections": 4
            }
        }"#;
        let cfg: EngineConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.database.backend, "sqlite");
        assert_eq!(cfg.database.url.expose(), "sqlite::memory:");
        assert_eq!(cfg.database.max_connections, 4);
        assert!(!cfg.database.run_migrations);
    }

    #[test]
    fn api_config_accepts_legacy_rate_limit_rps_alias() {
        let json = r#"{ "rate_limit_rps": 500 }"#;
        let cfg: ApiConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.max_concurrent_requests, 500);
    }

    #[test]
    fn api_config_prefers_canonical_name() {
        let json = r#"{ "max_concurrent_requests": 750 }"#;
        let cfg: ApiConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.max_concurrent_requests, 750);
    }

    #[test]
    fn externalization_mode_default_is_threshold_64k() {
        let cfg = SchedulerConfig::default();
        assert!(matches!(
            cfg.externalization_mode,
            ExternalizationMode::Threshold { bytes: 65536 }
        ));
    }

    #[test]
    fn externalization_mode_parses_tagged_json() {
        let mode: ExternalizationMode =
            serde_json::from_str(r#"{"type":"threshold","bytes":32768}"#).unwrap();
        assert!(matches!(
            mode,
            ExternalizationMode::Threshold { bytes: 32768 }
        ));

        let mode: ExternalizationMode = serde_json::from_str(r#"{"type":"never"}"#).unwrap();
        assert!(matches!(mode, ExternalizationMode::Never));

        let mode: ExternalizationMode =
            serde_json::from_str(r#"{"type":"always_outputs"}"#).unwrap();
        assert!(matches!(mode, ExternalizationMode::AlwaysOutputs));
    }

    #[test]
    fn externalization_mode_context_threshold_accessor() {
        assert_eq!(
            ExternalizationMode::Threshold { bytes: 4096 }.context_threshold(),
            Some(4096)
        );
        assert_eq!(ExternalizationMode::Never.context_threshold(), None);
        assert_eq!(ExternalizationMode::AlwaysOutputs.context_threshold(), None);
    }

    #[test]
    fn externalization_mode_always_externalize_outputs_accessor() {
        assert!(ExternalizationMode::AlwaysOutputs.always_externalize_outputs());
        assert!(!ExternalizationMode::Never.always_externalize_outputs());
        assert!(!ExternalizationMode::Threshold { bytes: 1024 }.always_externalize_outputs());
    }

    #[test]
    fn unknown_config_keys_are_rejected() {
        for value in [
            serde_json::json!({"engine": {"encryption-key": "00"}}),
            serde_json::json!({"engnie": {}}),
            serde_json::json!({"database": {"urll": "x"}}),
            serde_json::json!({"api": {"api-key": "k"}}),
            serde_json::json!({"engine": {"webhooks": {"timeout": 5}}}),
            serde_json::json!({"node": {"rol": "control"}}),
            serde_json::json!({"logging": {"lvl": "info"}}),
            serde_json::json!({"telemetry": {"endpoint": "x"}}),
            serde_json::json!({"artifacts": {"bucket_name": "x"}}),
        ] {
            let err = serde_json::from_value::<EngineConfig>(value.clone()).unwrap_err();
            assert!(err.to_string().contains("unknown field"), "{value}: {err}");
        }
        let cfg: EngineConfig =
            serde_json::from_value(serde_json::json!({"api": {"rate_limit_rps": 7}})).unwrap();
        assert_eq!(cfg.api.max_concurrent_requests, 7);
    }

    #[test]
    fn validate_rejects_unsafe_zero_leases_and_timeouts() {
        for (value, needle) in [
            (
                serde_json::json!({"engine": {"worker_reaper_stale_secs": 0}}),
                "worker_reaper_stale_secs",
            ),
            (
                serde_json::json!({"engine": {"worker_reaper_stale_secs": 1}}),
                "worker_reaper_stale_secs",
            ),
            (
                serde_json::json!({"engine": {"node_reaper_stale_secs": 0}}),
                "node_reaper_stale_secs",
            ),
            (
                serde_json::json!({"engine": {"node_reaper_stale_secs": 10}}),
                "node_reaper_stale_secs",
            ),
            (
                serde_json::json!({"engine": {"webhooks": {"timeout_secs": 0}}}),
                "webhooks.timeout_secs",
            ),
        ] {
            let cfg: EngineConfig = serde_json::from_value(value.clone()).unwrap();
            let errs = cfg.validate().unwrap_err();
            assert!(errs.iter().any(|e| e.contains(needle)), "{value}: {errs:?}");
        }
        let cfg: EngineConfig = serde_json::from_value(
            serde_json::json!({"engine": {"worker_reaper_stale_secs": 2, "node_reaper_stale_secs": 11}}),
        )
        .unwrap();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn documented_toml_snippets_parse() {
        for (name, doc) in [
            (
                "CONFIGURATION.md",
                include_str!("../../../docs/CONFIGURATION.md"),
            ),
            ("NODE_ROLES.md", include_str!("../../../docs/NODE_ROLES.md")),
            (
                "EXTERNALIZATION.md",
                include_str!("../../../docs/EXTERNALIZATION.md"),
            ),
            (
                "GRPC_WORKER_STREAM.md",
                include_str!("../../../docs/GRPC_WORKER_STREAM.md"),
            ),
        ] {
            let mut rest = doc;
            while let Some(start) = rest.find("```toml") {
                let body = &rest[start + 7..];
                let end = body.find("```").expect("unterminated fence");
                let snippet = &body[..end];
                if toml::from_str::<EngineConfig>(snippet).is_err() {
                    for alternative in snippet.split("\n\n") {
                        if let Err(error) = toml::from_str::<EngineConfig>(alternative) {
                            panic!("{name}: snippet failed to parse: {error}\n{alternative}");
                        }
                    }
                }
                rest = &body[end + 3..];
            }
        }
    }

    #[test]
    fn validate_default_config_passes() {
        let cfg = EngineConfig::default();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn validate_catches_zero_tick_interval() {
        let mut cfg = EngineConfig::default();
        cfg.engine.tick_interval_ms = 0;
        let errs = cfg.validate().unwrap_err();
        assert!(errs.iter().any(|e| e.contains("tick_interval_ms")));
    }

    #[test]
    fn validate_catches_zero_batch_size() {
        let mut cfg = EngineConfig::default();
        cfg.engine.batch_size = 0;
        let errs = cfg.validate().unwrap_err();
        assert!(errs.iter().any(|e| e.contains("batch_size")));
    }

    #[test]
    fn validate_rejects_zero_background_intervals() {
        for field in [
            "worker_reaper_tick_secs",
            "node_reaper_tick_secs",
            "cron_tick_secs",
        ] {
            let cfg: EngineConfig =
                serde_json::from_value(serde_json::json!({"engine": {field: 0}})).unwrap();
            assert_eq!(
                cfg.validate().unwrap_err(),
                [format!("engine.{field} must be > 0")]
            );
            let cfg: EngineConfig =
                serde_json::from_value(serde_json::json!({"engine": {field: 1}})).unwrap();
            assert!(cfg.validate().is_ok());
        }
    }

    #[test]
    fn validate_rejects_unknown_artifact_backend() {
        let mut cfg = EngineConfig::default();
        cfg.artifacts.backend = "s33".into();
        assert_eq!(
            cfg.validate().unwrap_err(),
            [cfg.artifacts.backend_kind().unwrap_err()]
        );
    }

    #[test]
    fn validate_catches_unknown_backend() {
        let mut cfg = EngineConfig::default();
        cfg.database.backend = "mysql".into();
        let errs = cfg.validate().unwrap_err();
        assert!(errs.iter().any(|e| e.contains("mysql")));
    }

    #[test]
    fn validate_catches_bad_log_level() {
        let mut cfg = EngineConfig::default();
        cfg.logging.level = "verbose".into();
        let errs = cfg.validate().unwrap_err();
        assert!(errs.iter().any(|e| e.contains("verbose")));
    }

    #[test]
    fn validate_catches_bad_encryption_key_length() {
        let mut cfg = EngineConfig::default();
        cfg.engine.encryption_key = SecretString::from("tooshort");
        let errs = cfg.validate().unwrap_err();
        assert!(errs.iter().any(|e| e.contains("encryption_key")));
    }

    #[test]
    fn validate_catches_stale_less_than_tick() {
        let mut cfg = EngineConfig::default();
        cfg.engine.tick_interval_ms = 5000;
        cfg.engine.stale_instance_threshold_secs = 4;
        let errs = cfg.validate().unwrap_err();
        assert!(errs.iter().any(|e| e.contains("stale_instance_threshold")));
    }

    #[test]
    fn validate_catches_stale_threshold_overflow() {
        let mut cfg = EngineConfig::default();
        cfg.engine.tick_interval_ms = 1;
        cfg.engine.stale_instance_threshold_secs = u64::MAX;
        let errs = cfg.validate().unwrap_err();
        assert!(errs.iter().any(|e| e.contains("stale_instance_threshold")));
    }

    #[test]
    fn validate_collects_multiple_errors() {
        let mut cfg = EngineConfig::default();
        cfg.engine.tick_interval_ms = 0;
        cfg.engine.batch_size = 0;
        cfg.database.backend = "mysql".into();
        let errs = cfg.validate().unwrap_err();
        assert!(
            errs.len() >= 3,
            "expected at least 3 errors, got {}",
            errs.len()
        );
    }

    #[test]
    fn secret_string_from_string_and_str() {
        let from_string = SecretString::from("from-string".to_string());
        assert_eq!(from_string.expose(), "from-string");

        let from_str = SecretString::from("from-str");
        assert_eq!(from_str.expose(), "from-str");

        let new = SecretString::new("new-method".to_string());
        assert_eq!(new.expose(), "new-method");
    }

    #[test]
    fn secret_string_display_shows_redacted() {
        let secret = SecretString::from("my-secret");
        assert_eq!(format!("{secret}"), "[REDACTED]");

        let empty = SecretString::default();
        assert_eq!(format!("{empty}"), "");
    }

    #[test]
    fn secret_string_creation_and_redaction() {
        let secret = SecretString::new("top-secret".to_string());
        assert_eq!(secret.expose(), "top-secret");
        assert_eq!(format!("{secret}"), "[REDACTED]");
        assert_eq!(secret.redact(), "[REDACTED]");
    }

    #[test]
    fn externalization_mode_json_roundtrip_never() {
        let original = ExternalizationMode::Never;
        let json = serde_json::to_string(&original).unwrap();
        let roundtripped: ExternalizationMode = serde_json::from_str(&json).unwrap();
        assert_eq!(original, roundtripped);
    }

    #[test]
    fn externalization_mode_json_roundtrip_threshold() {
        let original = ExternalizationMode::Threshold { bytes: 8192 };
        let json = serde_json::to_string(&original).unwrap();
        let roundtripped: ExternalizationMode = serde_json::from_str(&json).unwrap();
        assert_eq!(original, roundtripped);
    }

    #[test]
    fn externalization_mode_json_roundtrip_always_outputs() {
        let original = ExternalizationMode::AlwaysOutputs;
        let json = serde_json::to_string(&original).unwrap();
        let roundtripped: ExternalizationMode = serde_json::from_str(&json).unwrap();
        assert_eq!(original, roundtripped);
    }

    #[test]
    fn scheduler_config_defaults() {
        let cfg = SchedulerConfig::default();
        assert_eq!(cfg.tick_interval_ms, 100);
        assert_eq!(cfg.batch_size, 256);
        assert_eq!(cfg.max_concurrent_steps, 128);
        assert_eq!(cfg.shutdown_grace_period_secs, 30);
        assert_eq!(cfg.stale_instance_threshold_secs, 300);
        assert_eq!(cfg.max_instances_per_tenant, 0);
        assert_eq!(cfg.externalize_output_threshold, 0);
        assert!(cfg.encryption_key.is_empty());
        assert_eq!(
            cfg.max_context_bytes,
            crate::context::DEFAULT_MAX_CONTEXT_BYTES
        );
        assert!(matches!(
            cfg.externalization_mode,
            ExternalizationMode::Threshold { bytes: 65536 }
        ));
        assert_eq!(cfg.worker_reaper_tick_secs, 30);
        assert_eq!(cfg.worker_reaper_stale_secs, 60);
        assert_eq!(cfg.node_reaper_tick_secs, 60);
        assert_eq!(cfg.node_reaper_stale_secs, 120);
        assert_eq!(cfg.cron_tick_secs, 10);
        assert_eq!(cfg.max_steps_per_instance, 0);
    }

    #[test]
    fn scheduler_config_deserializes_from_json() {
        let json = r#"{
            "tick_interval_ms": 50,
            "batch_size": 128
        }"#;
        let cfg: SchedulerConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.tick_interval_ms, 50);
        assert_eq!(cfg.batch_size, 128);
        assert_eq!(cfg.max_concurrent_steps, 128);
        assert_eq!(cfg.shutdown_grace_period_secs, 30);
    }

    #[test]
    fn api_config_defaults() {
        let cfg = ApiConfig::default();
        assert_eq!(cfg.grpc_addr, "127.0.0.1:50051");
        assert_eq!(cfg.http_addr, "127.0.0.1:8080");
        assert_eq!(cfg.cors_origins, "");
        assert!(cfg.api_key.is_empty());
        assert!(cfg.require_tenant_header);
        assert_eq!(cfg.max_concurrent_requests, 1024);
    }

    #[test]
    fn api_config_deserializes_from_json() {
        let json = r#"{
            "grpc_addr": "0.0.0.0:50051",
            "http_addr": "0.0.0.0:8080",
            "cors_origins": "*"
        }"#;
        let cfg: ApiConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.grpc_addr, "0.0.0.0:50051");
        assert_eq!(cfg.http_addr, "0.0.0.0:8080");
        assert_eq!(cfg.cors_origins, "*");
        assert!(cfg.api_key.is_empty());
    }

    #[test]
    fn webhook_config_defaults() {
        let cfg = WebhookConfig::default();
        assert!(cfg.urls.is_empty());
        assert_eq!(cfg.timeout_secs, 10);
        assert_eq!(cfg.max_retries, 3);
    }

    #[test]
    fn webhook_config_deserializes_from_json() {
        let json = r#"{
            "urls": ["https://example.com/hook"],
            "timeout_secs": 5
        }"#;
        let cfg: WebhookConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.urls, vec!["https://example.com/hook"]);
        assert_eq!(cfg.timeout_secs, 5);
        assert_eq!(cfg.max_retries, 3);
    }

    #[test]
    fn engine_config_defaults_exhaustive() {
        let cfg = EngineConfig::default();
        assert_eq!(cfg.database.backend, "postgres");
        assert!(cfg.database.url.is_empty());
        assert_eq!(cfg.database.max_connections, 64);
        assert!(!cfg.database.run_migrations);
        assert_eq!(cfg.database.search_path, None);
        assert_eq!(cfg.engine.tick_interval_ms, 100);
        assert_eq!(cfg.api.grpc_addr, "127.0.0.1:50051");
        assert_eq!(cfg.logging.level, "info");
        assert!(!cfg.logging.json);
    }

    #[test]
    fn engine_config_deserializes_from_json() {
        let json = r#"{
            "database": { "backend": "sqlite", "max_connections": 8 },
            "engine": { "tick_interval_ms": 200, "batch_size": 512 },
            "api": { "http_addr": "0.0.0.0:9000" },
            "logging": { "level": "debug", "json": true }
        }"#;
        let cfg: EngineConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.database.backend, "sqlite");
        assert_eq!(cfg.database.max_connections, 8);
        assert_eq!(cfg.engine.tick_interval_ms, 200);
        assert_eq!(cfg.engine.batch_size, 512);
        assert_eq!(cfg.api.http_addr, "0.0.0.0:9000");
        assert_eq!(cfg.logging.level, "debug");
        assert!(cfg.logging.json);
    }

    #[test]
    fn database_config_defaults() {
        let cfg = DatabaseConfig::default();
        assert_eq!(cfg.backend, "postgres");
        assert!(cfg.url.is_empty());
        assert_eq!(cfg.max_connections, 64);
        assert!(!cfg.run_migrations);
        assert_eq!(cfg.search_path, None);
    }

    #[test]
    fn database_config_deserializes_from_json() {
        let json = r#"{
            "backend": "sqlite",
            "url": "sqlite::memory:",
            "max_connections": 4,
            "run_migrations": false,
            "search_path": "public"
        }"#;
        let cfg: DatabaseConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.backend, "sqlite");
        assert_eq!(cfg.url.expose(), "sqlite::memory:");
        assert_eq!(cfg.max_connections, 4);
        assert!(!cfg.run_migrations);
        assert_eq!(cfg.search_path, Some("public".to_string()));
    }

    #[test]
    fn logging_config_defaults() {
        let cfg = LoggingConfig::default();
        assert_eq!(cfg.level, "info");
        assert!(!cfg.json);
    }

    #[test]
    fn logging_config_deserializes_from_json() {
        let json = r#"{"level": "warn", "json": true}"#;
        let cfg: LoggingConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.level, "warn");
        assert!(cfg.json);
    }

    #[test]
    fn telemetry_config_defaults_to_disabled() {
        let cfg = TelemetryConfig::default();
        assert!(cfg.otlp_endpoint.is_empty());
        assert_eq!(cfg.otlp_protocol, "grpc");
        assert!(!cfg.otlp_enabled());
        let engine_cfg = EngineConfig::default();
        assert!(!engine_cfg.telemetry.otlp_enabled());
        assert!(engine_cfg.validate().is_ok());
    }

    #[test]
    fn telemetry_config_parses_endpoint_from_toml_section() {
        let toml_src = r#"
            [telemetry]
            otlp_endpoint = "http://localhost:4317"
        "#;
        let cfg: EngineConfig = toml::from_str(toml_src).unwrap();
        assert_eq!(cfg.telemetry.otlp_endpoint, "http://localhost:4317");
        assert_eq!(cfg.telemetry.otlp_protocol, "grpc");
        assert!(cfg.telemetry.otlp_enabled());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn telemetry_config_missing_section_means_disabled() {
        let cfg: EngineConfig = toml::from_str("[logging]\nlevel = \"info\"\n").unwrap();
        assert!(!cfg.telemetry.otlp_enabled());
    }

    #[test]
    fn telemetry_validation_rejects_unknown_protocol_only_when_enabled() {
        let mut cfg = EngineConfig::default();
        cfg.telemetry.otlp_protocol = "carrier-pigeon".into();
        assert!(cfg.validate().is_ok());
        cfg.telemetry.otlp_endpoint = "http://localhost:4317".into();
        let errors = cfg.validate().unwrap_err();
        assert!(
            errors.iter().any(|e| e.contains("otlp_protocol")),
            "expected otlp_protocol error, got: {errors:?}"
        );
    }

    #[test]
    fn config_deserialization_from_json_string_for_key_fields() {
        let json = r#"{
            "database": { "url": "postgres://user:pass@localhost/db" },
            "engine": { "encryption_key": "aabbccdd11223344556677889900aabbccdd11223344556677889900aabbccdd" },
            "api": { "api_key": "secret-api-key" }
        }"#;
        let cfg: EngineConfig = serde_json::from_str(json).unwrap();
        assert_eq!(
            cfg.database.url.expose(),
            "postgres://user:pass@localhost/db"
        );
        assert_eq!(
            cfg.engine.encryption_key.expose(),
            "aabbccdd11223344556677889900aabbccdd11223344556677889900aabbccdd"
        );
        assert_eq!(cfg.api.api_key.expose(), "secret-api-key");
    }

    #[test]
    fn node_role_defaults_and_deserializes_fail_closed() {
        assert_eq!(EngineConfig::default().node.role, NodeRole::AllInOne);
        let gateway: EngineConfig = toml::from_str("[node]\nrole = \"gateway\"\n").unwrap();
        assert_eq!(gateway.node.role, NodeRole::Gateway);
        assert!(toml::from_str::<EngineConfig>("[node]\nrole = \"mystery\"\n").is_err());
    }

    #[test]
    fn gateway_role_requires_hardened_identity_and_crypto() {
        let mut cfg = EngineConfig::default();
        cfg.node.role = NodeRole::Gateway;
        let errors = cfg.validate().unwrap_err();
        assert!(errors.iter().any(|error| error.contains("api.api_key")));
        assert!(
            errors
                .iter()
                .any(|error| error.contains("engine.encryption_key"))
        );
        assert!(errors.iter().any(|error| error.contains("gRPC mTLS")));

        cfg.api.api_key = "root-key".into();
        cfg.engine.encryption_key = "11".repeat(32).into();
        cfg.api.grpc_tls_cert_path = "/run/tls/server.crt".into();
        cfg.api.grpc_tls_key_path = "/run/tls/server.key".into();
        cfg.api.grpc_tls_client_ca_path = "/run/tls/client-ca.crt".into();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn managed_control_is_https_authenticated_and_role_scoped() {
        let mut cfg = EngineConfig::default();
        cfg.node.managed_control_endpoint = "http://control.example.com".into();
        let errors = cfg.validate().unwrap_err();
        assert!(
            errors
                .iter()
                .any(|error| error.contains("executor or edge"))
        );
        assert!(errors.iter().any(|error| error.contains("HTTPS")));

        cfg.node.role = NodeRole::Edge;
        cfg.node.managed_control_endpoint = "https://control.example.com".into();
        cfg.node.managed_control_api_key = "managed-secret".into();
        cfg.node.managed_control_tenant_id = "acme".into();
        cfg.node.managed_control_worker_id = "edge-1".into();
        cfg.node.managed_control_runtime_id = uuid::Uuid::now_v7().to_string();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn remote_executor_mode_is_a_joined_executor_without_a_database() {
        let mut cfg = EngineConfig::default();
        cfg.node.role = NodeRole::Executor;
        assert!(!cfg.is_remote_executor(), "not joined");
        cfg.node.managed_control_endpoint = "https://control.example.com".into();
        cfg.node.managed_control_api_key = "managed-secret".into();
        cfg.node.managed_control_tenant_id = "acme".into();
        cfg.node.managed_control_worker_id = "acme-dc1-host".into();
        cfg.node.managed_control_runtime_id = uuid::Uuid::now_v7().to_string();
        assert!(cfg.is_remote_executor());
        assert!(cfg.validate().is_ok());

        cfg.executor.handlers = vec!["http_request".into(), "set_state".into()];
        cfg.executor.api_url = "http://plain.example.com".into();
        let errors = cfg.validate().unwrap_err();
        assert!(
            errors.iter().any(|e| e.contains("`set_state`")),
            "{errors:?}"
        );
        assert!(errors.iter().any(|e| e.contains("api_url")), "{errors:?}");

        cfg.database.url = "postgres://db/orch8".into();
        assert!(
            !cfg.is_remote_executor(),
            "a local database keeps shared-DB mode"
        );
        cfg.node.role = NodeRole::Edge;
        cfg.database.url = SecretString::default();
        assert!(!cfg.is_remote_executor());

        let parsed: EngineConfig =
            toml::from_str("[executor]\ntransport = \"http\"\nhandlers = [\"http_request\"]\n")
                .unwrap();
        assert_eq!(parsed.executor.transport, ExecutorTransport::Http);
        assert_eq!(parsed.executor.max_concurrent_tasks, 16);
    }

    #[test]
    fn sqlite_file_tuning_defaults_and_validation() {
        let mut config = EngineConfig::default();
        assert_eq!(config.database.sqlite_max_connections, 8);
        assert_eq!(config.database.sqlite_busy_timeout_ms, 5_000);
        config.database.sqlite_max_connections = 0;
        config.database.sqlite_busy_timeout_ms = u32::MAX;
        let errors = config.validate().unwrap_err();
        assert!(
            errors
                .iter()
                .any(|error| error.contains("sqlite_max_connections"))
        );
        assert!(
            errors
                .iter()
                .any(|error| error.contains("sqlite_busy_timeout_ms"))
        );
    }
}
