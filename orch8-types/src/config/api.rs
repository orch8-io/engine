use serde::{Deserialize, Serialize};

use super::SecretString;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiConfig {
    #[serde(default = "default_grpc_addr")]
    pub grpc_addr: String,
    #[serde(default)]
    pub grpc_tls_cert_path: String,
    #[serde(default)]
    pub grpc_tls_key_path: String,
    #[serde(default)]
    pub grpc_tls_client_ca_path: String,
    #[serde(default = "default_grpc_tls_reload_interval_secs")]
    pub grpc_tls_reload_interval_secs: u64,
    #[serde(default)]
    pub grpc_mtls_identities: String,
    #[serde(default = "default_http_addr")]
    pub http_addr: String,
    #[serde(default = "default_cors_origins")]
    pub cors_origins: String,
    #[serde(default)]
    pub api_key: SecretString,
    #[serde(default = "default_require_tenant_header")]
    pub require_tenant_header: bool,
    #[serde(default = "default_max_concurrent_requests", alias = "rate_limit_rps")]
    pub max_concurrent_requests: u64,
    #[serde(default)]
    pub public_url: String,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            grpc_addr: default_grpc_addr(),
            grpc_tls_cert_path: String::new(),
            grpc_tls_key_path: String::new(),
            grpc_tls_client_ca_path: String::new(),
            grpc_tls_reload_interval_secs: default_grpc_tls_reload_interval_secs(),
            grpc_mtls_identities: String::new(),
            http_addr: default_http_addr(),
            cors_origins: default_cors_origins(),
            api_key: SecretString::default(),
            require_tenant_header: default_require_tenant_header(),
            max_concurrent_requests: default_max_concurrent_requests(),
            public_url: String::new(),
        }
    }
}

const fn default_cors_origins() -> String {
    String::new()
}

const fn default_max_concurrent_requests() -> u64 {
    1024
}

const fn default_require_tenant_header() -> bool {
    true
}

fn default_grpc_addr() -> String {
    "127.0.0.1:50051".to_string()
}

fn default_http_addr() -> String {
    "127.0.0.1:8080".to_string()
}

const fn default_grpc_tls_reload_interval_secs() -> u64 {
    30
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
    #[serde(default)]
    pub json: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            json: false,
        }
    }
}

fn default_log_level() -> String {
    "info".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    #[serde(default)]
    pub otlp_endpoint: String,
    #[serde(default = "default_otlp_protocol")]
    pub otlp_protocol: String,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            otlp_endpoint: String::new(),
            otlp_protocol: default_otlp_protocol(),
        }
    }
}

impl TelemetryConfig {
    pub fn otlp_enabled(&self) -> bool {
        !self.otlp_endpoint.is_empty()
    }
}

fn default_otlp_protocol() -> String {
    "grpc".to_string()
}
