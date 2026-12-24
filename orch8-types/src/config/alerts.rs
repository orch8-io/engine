use serde::{Deserialize, Serialize};

use super::default_true;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerConfig {
    #[serde(default = "default_breaker_failure_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_breaker_cooldown_secs")]
    pub cooldown_secs: u64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: default_breaker_failure_threshold(),
            cooldown_secs: default_breaker_cooldown_secs(),
        }
    }
}

const fn default_breaker_failure_threshold() -> u32 {
    5
}

const fn default_breaker_cooldown_secs() -> u64 {
    60
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_alert_eval_interval_secs")]
    pub eval_interval_secs: u64,
    #[serde(default = "default_pagerduty_events_url")]
    pub pagerduty_events_url: String,
    #[serde(default)]
    pub rules: Vec<ConfiguredAlertRule>,
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            eval_interval_secs: default_alert_eval_interval_secs(),
            pagerduty_events_url: default_pagerduty_events_url(),
            rules: Vec::new(),
        }
    }
}

const fn default_alert_eval_interval_secs() -> u64 {
    30
}

fn default_pagerduty_events_url() -> String {
    "https://events.pagerduty.com/v2/enqueue".into()
}

const fn default_alert_cooldown_secs() -> u64 {
    crate::alert::DEFAULT_COOLDOWN_SECS
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfiguredAlertRule {
    pub name: String,
    pub tenant_id: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub condition: crate::alert::AlertCondition,
    pub destination: crate::alert::AlertDestination,
    #[serde(default = "default_alert_cooldown_secs")]
    pub cooldown_secs: u64,
}
