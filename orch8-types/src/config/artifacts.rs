use serde::{Deserialize, Serialize};

use super::SecretString;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactBackend {
    None,
    Local,
    S3,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactConfig {
    #[serde(default = "default_artifact_backend")]
    pub backend: String,
    #[serde(default = "default_artifact_path")]
    pub path: String,
    #[serde(default)]
    pub s3_bucket: String,
    #[serde(default)]
    pub s3_region: String,
    #[serde(default)]
    pub s3_endpoint: String,
    #[serde(default)]
    pub s3_access_key_id: SecretString,
    #[serde(default)]
    pub s3_secret_access_key: SecretString,
    #[serde(default)]
    pub s3_allow_http: bool,
}

impl Default for ArtifactConfig {
    fn default() -> Self {
        Self {
            backend: default_artifact_backend(),
            path: default_artifact_path(),
            s3_bucket: String::new(),
            s3_region: String::new(),
            s3_endpoint: String::new(),
            s3_access_key_id: SecretString::default(),
            s3_secret_access_key: SecretString::default(),
            s3_allow_http: false,
        }
    }
}

impl ArtifactConfig {
    pub fn backend_kind(&self) -> Result<ArtifactBackend, String> {
        match self.backend.as_str() {
            "none" | "" => Ok(ArtifactBackend::None),
            "local" => Ok(ArtifactBackend::Local),
            "s3" => Ok(ArtifactBackend::S3),
            other => Err(format!(
                "unknown artifacts.backend: {other:?} (expected none|local|s3)"
            )),
        }
    }
}

fn default_artifact_backend() -> String {
    "none".to_string()
}

fn default_artifact_path() -> String {
    "orch8-artifacts".to_string()
}
