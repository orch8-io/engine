use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutorTransport {
    #[default]
    Auto,
    Grpc,
    Http,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutorConfig {
    #[serde(default)]
    pub transport: ExecutorTransport,
    #[serde(default)]
    pub api_url: String,
    #[serde(default)]
    pub ca_cert_path: String,
    #[serde(default)]
    pub handlers: Vec<String>,
    #[serde(default = "default_executor_concurrency")]
    pub max_concurrent_tasks: u32,
    #[serde(default = "default_executor_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default)]
    pub credentials_dir: String,
    #[serde(default = "default_executor_drain_timeout_secs")]
    pub drain_timeout_secs: u64,
    #[serde(default = "default_executor_externalize_bytes")]
    pub externalize_bytes: u64,
    #[serde(default)]
    pub heartbeat_secs: u64,
}

impl ExecutorConfig {
    pub(crate) fn validate_into(&self, errors: &mut Vec<String>) {
        if self.max_concurrent_tasks == 0 || self.max_concurrent_tasks > 256 {
            errors.push("executor.max_concurrent_tasks must be within 1..=256".into());
        }
        if self.poll_interval_ms == 0 {
            errors.push("executor.poll_interval_ms must be > 0".into());
        }
        for handler in &self.handlers {
            if !crate::sequence::REMOTE_EXECUTABLE_BUILTINS.contains(&handler.as_str()) {
                errors.push(format!(
                    "executor.handlers: `{handler}` is not a remote-executable built-in \
                     (expected one of {:?})",
                    crate::sequence::REMOTE_EXECUTABLE_BUILTINS
                ));
            }
        }
        if !self.api_url.is_empty() && !self.api_url.starts_with("https://") {
            errors.push("executor.api_url must use HTTPS".into());
        }
    }
}

const fn default_executor_concurrency() -> u32 {
    16
}

const fn default_executor_poll_interval_ms() -> u64 {
    500
}

const fn default_executor_drain_timeout_secs() -> u64 {
    25
}

const fn default_executor_externalize_bytes() -> u64 {
    64 * 1024
}

impl Default for ExecutorConfig {
    fn default() -> Self {
        Self {
            transport: ExecutorTransport::default(),
            api_url: String::new(),
            ca_cert_path: String::new(),
            handlers: Vec::new(),
            max_concurrent_tasks: default_executor_concurrency(),
            poll_interval_ms: default_executor_poll_interval_ms(),
            credentials_dir: String::new(),
            drain_timeout_secs: default_executor_drain_timeout_secs(),
            externalize_bytes: default_executor_externalize_bytes(),
            heartbeat_secs: 0,
        }
    }
}
