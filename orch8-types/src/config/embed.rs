use serde::{Deserialize, Serialize};

use super::SecretString;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbedConfig {
    #[serde(default)]
    pub token_secret: SecretString,
    #[serde(default)]
    pub token_secret_previous: SecretString,
    #[serde(default)]
    pub allowed_origins: String,
    #[serde(default)]
    pub sandbox_handlers: String,
    #[serde(default = "default_embed_max_sequences")]
    pub max_sequences_per_sub_tenant: u32,
    #[serde(default = "default_embed_max_versions")]
    pub max_versions_per_sequence: u32,
    #[serde(default = "default_embed_max_concurrent")]
    pub default_max_concurrent_per_sub_tenant: u32,
    #[serde(default = "default_embed_max_monthly")]
    pub default_max_executions_per_month_per_sub_tenant: u64,
    #[serde(default = "default_embed_rate_per_sec")]
    pub rate_limit_per_sec: u32,
    #[serde(default = "default_embed_rate_burst")]
    pub rate_limit_burst: u32,
}

const fn default_embed_max_sequences() -> u32 {
    200
}
const fn default_embed_max_versions() -> u32 {
    100
}
const fn default_embed_max_concurrent() -> u32 {
    100
}
const fn default_embed_max_monthly() -> u64 {
    100_000
}
const fn default_embed_rate_per_sec() -> u32 {
    20
}
const fn default_embed_rate_burst() -> u32 {
    60
}

impl Default for EmbedConfig {
    fn default() -> Self {
        Self {
            token_secret: SecretString::default(),
            token_secret_previous: SecretString::default(),
            allowed_origins: String::new(),
            sandbox_handlers: String::new(),
            max_sequences_per_sub_tenant: default_embed_max_sequences(),
            max_versions_per_sequence: default_embed_max_versions(),
            default_max_concurrent_per_sub_tenant: default_embed_max_concurrent(),
            default_max_executions_per_month_per_sub_tenant: default_embed_max_monthly(),
            rate_limit_per_sec: default_embed_rate_per_sec(),
            rate_limit_burst: default_embed_rate_burst(),
        }
    }
}
