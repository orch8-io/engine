use serde::{Deserialize, Serialize};

use super::SecretString;
use super::default_true;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ExternalizationMode {
    Never,
    Threshold { bytes: u32 },
    AlwaysOutputs,
}

impl Default for ExternalizationMode {
    fn default() -> Self {
        Self::Threshold { bytes: 64 * 1024 }
    }
}

impl ExternalizationMode {
    #[must_use]
    pub const fn context_threshold(&self) -> Option<u32> {
        match self {
            Self::Never | Self::AlwaysOutputs => None,
            Self::Threshold { bytes } => Some(*bytes),
        }
    }

    #[must_use]
    pub const fn always_externalize_outputs(&self) -> bool {
        matches!(self, Self::AlwaysOutputs)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookConfig {
    #[serde(default)]
    pub urls: Vec<String>,
    #[serde(default = "default_webhook_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_webhook_max_retries")]
    pub max_retries: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<SecretString>,
    #[serde(default = "default_webhook_retry_window_secs")]
    pub retry_window_secs: u64,
    #[serde(default = "default_webhook_parked_retention_secs")]
    pub parked_retention_secs: u64,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            urls: Vec::new(),
            timeout_secs: default_webhook_timeout_secs(),
            max_retries: default_webhook_max_retries(),
            secret: None,
            retry_window_secs: default_webhook_retry_window_secs(),
            parked_retention_secs: default_webhook_parked_retention_secs(),
        }
    }
}

const fn default_webhook_retry_window_secs() -> u64 {
    86_400
}

const fn default_webhook_parked_retention_secs() -> u64 {
    14 * 86_400
}

const fn default_webhook_timeout_secs() -> u64 {
    10
}

const fn default_webhook_max_retries() -> u32 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulerConfig {
    #[serde(default = "default_tick_interval_ms")]
    pub tick_interval_ms: u64,
    #[serde(default = "default_batch_size")]
    pub batch_size: u32,
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent_steps: u32,
    #[serde(default = "default_grace_period")]
    pub shutdown_grace_period_secs: u64,
    #[serde(default = "default_stale_threshold")]
    pub stale_instance_threshold_secs: u64,
    #[serde(default)]
    pub max_instances_per_tenant: u32,
    #[serde(default)]
    pub webhooks: WebhookConfig,
    #[serde(default)]
    pub externalize_output_threshold: u32,
    #[serde(default)]
    pub encryption_key: SecretString,
    #[serde(default = "default_true")]
    pub allow_legacy_unbound_encryption: bool,
    #[serde(default = "default_max_context_bytes")]
    pub max_context_bytes: u32,
    #[serde(default)]
    pub externalization_mode: ExternalizationMode,
    #[serde(default = "default_worker_reaper_tick_secs")]
    pub worker_reaper_tick_secs: u64,
    #[serde(default = "default_worker_reaper_stale_secs")]
    pub worker_reaper_stale_secs: u64,
    #[serde(default = "default_node_reaper_tick_secs")]
    pub node_reaper_tick_secs: u64,
    #[serde(default = "default_node_reaper_stale_secs")]
    pub node_reaper_stale_secs: u64,
    #[serde(default = "default_cron_tick_secs")]
    pub cron_tick_secs: u64,
    #[serde(default)]
    pub max_steps_per_instance: u32,
    #[serde(skip)]
    pub clock: crate::clock::SharedClock,
    #[serde(default)]
    pub artifact_retention_secs: u64,
    #[serde(default)]
    pub instance_retention_secs: u64,
    #[serde(default = "default_liveness_stale_secs")]
    pub liveness_stale_secs: u64,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            tick_interval_ms: default_tick_interval_ms(),
            batch_size: default_batch_size(),
            max_concurrent_steps: default_max_concurrent(),
            shutdown_grace_period_secs: default_grace_period(),
            stale_instance_threshold_secs: default_stale_threshold(),
            max_instances_per_tenant: 0,
            webhooks: WebhookConfig::default(),
            externalize_output_threshold: 0,
            encryption_key: SecretString::default(),
            allow_legacy_unbound_encryption: true,
            max_context_bytes: default_max_context_bytes(),
            externalization_mode: ExternalizationMode::default(),
            worker_reaper_tick_secs: default_worker_reaper_tick_secs(),
            worker_reaper_stale_secs: default_worker_reaper_stale_secs(),
            node_reaper_tick_secs: default_node_reaper_tick_secs(),
            node_reaper_stale_secs: default_node_reaper_stale_secs(),
            cron_tick_secs: default_cron_tick_secs(),
            max_steps_per_instance: 0,
            clock: crate::clock::SharedClock::default(),
            artifact_retention_secs: 0,
            instance_retention_secs: 0,
            liveness_stale_secs: default_liveness_stale_secs(),
        }
    }
}

const fn default_liveness_stale_secs() -> u64 {
    300
}

const fn default_worker_reaper_tick_secs() -> u64 {
    30
}

const fn default_worker_reaper_stale_secs() -> u64 {
    60
}

const fn default_node_reaper_tick_secs() -> u64 {
    60
}

const fn default_node_reaper_stale_secs() -> u64 {
    120
}

const fn default_cron_tick_secs() -> u64 {
    10
}

const fn default_max_context_bytes() -> u32 {
    crate::context::DEFAULT_MAX_CONTEXT_BYTES
}

const fn default_tick_interval_ms() -> u64 {
    100
}

const fn default_batch_size() -> u32 {
    256
}

const fn default_max_concurrent() -> u32 {
    128
}

const fn default_grace_period() -> u64 {
    30
}

const fn default_stale_threshold() -> u64 {
    300
}
