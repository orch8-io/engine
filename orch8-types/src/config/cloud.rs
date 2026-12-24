use serde::{Deserialize, Serialize};

use super::SecretString;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LicenseConfig {
    #[serde(default)]
    pub key: SecretString,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudObservabilityConfig {
    #[serde(default)]
    pub endpoint: String,
    #[serde(default)]
    pub api_key: SecretString,
    #[serde(default)]
    pub engine_id: String,
    #[serde(default = "default_cloud_observability_interval_ms")]
    pub interval_ms: u64,
    #[serde(default = "default_cloud_observability_buffer")]
    pub max_buffered_events: usize,
}

impl Default for CloudObservabilityConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            api_key: SecretString::default(),
            engine_id: String::new(),
            interval_ms: default_cloud_observability_interval_ms(),
            max_buffered_events: default_cloud_observability_buffer(),
        }
    }
}

impl CloudObservabilityConfig {
    #[must_use]
    pub fn enabled(&self) -> bool {
        !self.endpoint.trim().is_empty()
    }
}

const fn default_cloud_observability_interval_ms() -> u64 {
    5_000
}

const fn default_cloud_observability_buffer() -> usize {
    10_000
}
