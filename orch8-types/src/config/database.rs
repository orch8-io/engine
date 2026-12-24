use serde::{Deserialize, Serialize};

use super::SecretString;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// Storage backend: "postgres" (default) or "sqlite".
    #[serde(default = "default_backend")]
    pub backend: String,
    /// Connection URL (may contain credentials — redacted in logs).
    #[serde(default = "default_database_url")]
    pub url: SecretString,
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// Maximum size of the file-backed `SQLite` pool.
    #[serde(default = "default_sqlite_max_connections")]
    pub sqlite_max_connections: u32,
    /// Time a file-backed `SQLite` writer may wait for a database lock.
    #[serde(default = "default_sqlite_busy_timeout_ms")]
    pub sqlite_busy_timeout_ms: u32,
    #[serde(default)]
    pub run_migrations: bool,
    /// Postgres schema to use for this instance (schema-per-instance isolation).
    #[serde(default)]
    pub search_path: Option<String>,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            backend: default_backend(),
            url: default_database_url(),
            max_connections: default_max_connections(),
            sqlite_max_connections: default_sqlite_max_connections(),
            sqlite_busy_timeout_ms: default_sqlite_busy_timeout_ms(),
            run_migrations: false,
            search_path: None,
        }
    }
}

fn default_backend() -> String {
    "postgres".to_string()
}

pub(super) fn default_database_url() -> SecretString {
    SecretString::default()
}

const fn default_max_connections() -> u32 {
    64
}

const fn default_sqlite_max_connections() -> u32 {
    8
}

const fn default_sqlite_busy_timeout_ms() -> u32 {
    5_000
}
