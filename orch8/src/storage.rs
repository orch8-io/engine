use std::path::{Path, PathBuf};
use std::sync::Arc;

use orch8_storage::StorageBackend;
use orch8_storage::artifacts::ObjectArtifactStore;
use orch8_storage::postgres::PostgresStorage;
use orch8_storage::sqlite::SqliteStorage;

use crate::error::Error;

/// Storage backend selection for [`crate::EngineBuilder::storage`].
///
/// Construct with [`Storage::sqlite`], [`Storage::sqlite_in_memory`] or
/// [`Storage::postgres`]. The connection is opened — and the schema applied —
/// when [`crate::EngineBuilder::build`] runs.
#[derive(Clone)]
pub struct Storage {
    kind: StorageKind,
    artifacts: Option<ArtifactStorage>,
}

impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Storage")
            .field("kind", &self.kind)
            .field("artifacts", &self.artifacts)
            .finish()
    }
}

#[derive(Clone)]
pub(crate) enum StorageKind {
    SqliteFile(PathBuf),
    SqliteInMemory(Option<crate::SharedClock>),
    Postgres(String),
}

#[derive(Debug, Clone)]
enum ArtifactStorage {
    Local(PathBuf),
    Memory,
}

impl std::fmt::Debug for StorageKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageKind::SqliteFile(path) => f.debug_tuple("SqliteFile").field(path).finish(),
            StorageKind::SqliteInMemory(_) => f.write_str("SqliteInMemory"),
            StorageKind::Postgres(url) => {
                f.write_str("Postgres(")?;
                f.write_str(&redacted_connection_url(url))?;
                f.write_str(")")
            }
        }
    }
}

/// Strip credentials from a Postgres connection URL for logging/Debug
/// output: the userinfo password *and* sensitive query parameters such as
/// `?password=` / `?sslpassword=` (libpq accepts both forms).
fn redacted_connection_url(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut parsed) => {
            if parsed.password().is_some() {
                let _ = parsed.set_password(None);
            }
            if let Some(query) = parsed.query() {
                let redacted =
                    orch8_types::redaction::RedactionPolicy::default().redact_form(query);
                parsed.set_query(Some(&redacted));
            }
            parsed.to_string()
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

/// Concrete connection ownership retained so an explicit engine close can
/// await pool shutdown after the execution loop has stopped.
pub(crate) enum ConnectedStorage {
    Sqlite(Arc<SqliteStorage>),
    Postgres(Arc<PostgresStorage>),
}

impl ConnectedStorage {
    pub(crate) fn backend(&self) -> Arc<dyn StorageBackend> {
        match self {
            Self::Sqlite(storage) => Arc::clone(storage) as Arc<dyn StorageBackend>,
            Self::Postgres(storage) => Arc::clone(storage) as Arc<dyn StorageBackend>,
        }
    }

    pub(crate) async fn close(&self) {
        match self {
            Self::Sqlite(storage) => storage.pool().close().await,
            Self::Postgres(storage) => storage.pool().close().await,
        }
    }
}

impl std::ops::Deref for ConnectedStorage {
    type Target = dyn StorageBackend;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Sqlite(storage) => storage.as_ref(),
            Self::Postgres(storage) => storage.as_ref(),
        }
    }
}

impl Storage {
    /// File-backed `SQLite` at `path` (WAL mode). The file and the bundled
    /// schema are created on first use — durable across process restarts.
    pub fn sqlite(path: impl AsRef<Path>) -> Self {
        Self {
            kind: StorageKind::SqliteFile(path.as_ref().to_path_buf()),
            artifacts: None,
        }
    }

    /// In-memory `SQLite`. All state is lost when the engine is dropped —
    /// intended for tests and ephemeral workloads.
    #[must_use]
    pub fn sqlite_in_memory() -> Self {
        Self {
            kind: StorageKind::SqliteInMemory(None),
            artifacts: None,
        }
    }

    pub(crate) fn contract_sandbox(clock: crate::SharedClock) -> Self {
        Self {
            kind: StorageKind::SqliteInMemory(Some(clock)),
            artifacts: None,
        }
    }

    /// `PostgreSQL` at `url` (e.g. `postgres://user:pass@host/db`). Migrations
    /// are applied on build, mirroring `orch8-server` startup.
    pub fn postgres(url: impl Into<String>) -> Self {
        Self {
            kind: StorageKind::Postgres(url.into()),
            artifacts: None,
        }
    }

    /// Attach a durable local artifact directory for capsules and large
    /// outputs. Recommended for embedded production runtimes.
    #[must_use]
    pub fn artifacts_local(mut self, path: impl AsRef<Path>) -> Self {
        self.artifacts = Some(ArtifactStorage::Local(path.as_ref().to_path_buf()));
        self
    }

    /// Attach an ephemeral in-memory artifact store. Tests/dev only: capsule
    /// payloads disappear when the process exits.
    #[must_use]
    pub fn artifacts_in_memory(mut self) -> Self {
        self.artifacts = Some(ArtifactStorage::Memory);
        self
    }

    /// Open the backend and make sure its schema is in place.
    pub(crate) async fn connect(self) -> Result<ConnectedStorage, Error> {
        let artifact_store = match self.artifacts {
            Some(ArtifactStorage::Local(path)) => {
                let path = path.to_str().ok_or_else(|| {
                    orch8_types::error::StorageError::Unsupported(
                        "artifact directory must be valid UTF-8".into(),
                    )
                })?;
                Some(Arc::new(ObjectArtifactStore::local(path)?))
            }
            Some(ArtifactStorage::Memory) => Some(Arc::new(ObjectArtifactStore::memory())),
            None => None,
        };
        match self.kind {
            StorageKind::SqliteFile(path) => {
                let path = path.to_str().ok_or_else(|| {
                    Error::Config("SQLite database path must be valid UTF-8".into())
                })?;
                let mut storage = SqliteStorage::file_path(path).await?;
                if let Some(store) = artifact_store {
                    storage = storage.with_artifact_store(store);
                }
                Ok(ConnectedStorage::Sqlite(Arc::new(storage)))
            }
            StorageKind::SqliteInMemory(node_clock) => {
                let mut storage = SqliteStorage::in_memory().await?;
                if let Some(clock) = node_clock {
                    storage = storage.with_execution_tree_clock(clock);
                }
                if let Some(store) = artifact_store {
                    storage = storage.with_artifact_store(store);
                }
                Ok(ConnectedStorage::Sqlite(Arc::new(storage)))
            }
            StorageKind::Postgres(url) => {
                // Same pool sizing default as the server's DatabaseConfig.
                let mut storage = PostgresStorage::new(&url, 64, None).await?;
                if let Some(store) = artifact_store {
                    storage = storage.with_artifact_store(store);
                }
                storage.run_migrations().await?;
                Ok(ConnectedStorage::Postgres(Arc::new(storage)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_debug_redacts_password() {
        let storage = Storage::postgres("postgres://user:secret@host/db");
        let debug = format!("{storage:?}");
        assert!(
            !debug.contains("secret"),
            "password must not appear in Debug: {debug}"
        );
        assert!(
            debug.contains("user@host"),
            "user/host should still appear: {debug}"
        );
    }

    #[test]
    fn postgres_debug_redacts_query_password() {
        let storage = Storage::postgres("postgres://user@host/db?sslmode=require&password=hunter2");
        let debug = format!("{storage:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
        assert!(debug.contains("sslmode=require"), "{debug}");
        assert!(debug.contains("user@host"), "{debug}");
    }

    #[test]
    fn sqlite_debug_does_not_leak_path() {
        // Sqlite path is not a secret, but we verify Debug is well-formed.
        let storage = Storage::sqlite("/tmp/orch8.db");
        let debug = format!("{storage:?}");
        assert!(
            debug.contains("/tmp/orch8.db"),
            "path should appear: {debug}"
        );
    }

    #[test]
    fn postgres_debug_handles_passwordless_and_invalid_urls() {
        let passwordless = format!("{:?}", Storage::postgres("postgres://user@host/db"));
        assert!(passwordless.contains("postgres://user@host/db"));

        let invalid = format!("{:?}", Storage::postgres("not a connection URL"));
        assert!(invalid.contains("Postgres(<invalid-url>)"));
        assert!(!invalid.contains("not a connection URL"));
    }

    #[tokio::test]
    async fn in_memory_storage_connects_with_artifacts_disabled_by_default() {
        let backend = Storage::sqlite_in_memory().connect().await.unwrap();

        assert!(!backend.resources().unwrap().artifacts_enabled());
        let error = async { backend.resources()?.get_artifact("missing/key").await }
            .await
            .expect_err("disabled artifacts must fail loudly");
        assert!(error.to_string().contains("not configured"));
    }

    #[tokio::test]
    async fn in_memory_artifact_configuration_round_trips_bytes() {
        let backend = Storage::sqlite_in_memory()
            .artifacts_in_memory()
            .connect()
            .await
            .unwrap();
        let instance_id = orch8_types::ids::InstanceId::new();

        assert!(backend.resources().unwrap().artifacts_enabled());
        let artifact = async {
            backend
                .resources()?
                .put_artifact(
                    instance_id,
                    "application/octet-stream",
                    bytes::Bytes::from_static(b"artifact payload"),
                )
                .await
        }
        .await
        .unwrap();
        assert_eq!(
            async { backend.resources()?.get_artifact(&artifact.key).await }
                .await
                .unwrap()
                .unwrap(),
            b"artifact payload"
        );
    }

    #[tokio::test]
    async fn file_storage_and_local_artifacts_survive_reconnection() {
        let root = std::env::temp_dir().join(format!("orch8-facade-{}", uuid::Uuid::new_v4()));
        let database = root.join("engine.db");
        let artifacts = root.join("artifacts");
        std::fs::create_dir_all(&root).unwrap();
        let instance_id = orch8_types::ids::InstanceId::new();

        let backend = Storage::sqlite(&database)
            .artifacts_local(&artifacts)
            .connect()
            .await
            .unwrap();
        let artifact = async {
            backend
                .resources()?
                .put_artifact(
                    instance_id,
                    "text/plain",
                    bytes::Bytes::from_static(b"persistent"),
                )
                .await
        }
        .await
        .unwrap();
        drop(backend);

        let reopened = Storage::sqlite(&database)
            .artifacts_local(&artifacts)
            .connect()
            .await
            .unwrap();
        assert!(reopened.resources().unwrap().artifacts_enabled());
        assert_eq!(
            async { reopened.resources()?.get_artifact(&artifact.key).await }
                .await
                .unwrap()
                .unwrap(),
            b"persistent"
        );

        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sqlite_database_path_must_be_valid_utf8() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let invalid_path = PathBuf::from(OsString::from_vec(vec![0xff]));
        let result = Storage::sqlite(invalid_path).connect().await;
        let Err(error) = result else {
            panic!("non-UTF-8 database paths must not be silently rewritten");
        };
        assert!(matches!(error, Error::Config(_)));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_artifact_directory_must_be_valid_utf8() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let invalid_path = PathBuf::from(OsString::from_vec(vec![0xff]));
        let result = Storage::sqlite_in_memory()
            .artifacts_local(invalid_path)
            .connect()
            .await;
        let Err(error) = result else {
            panic!("non-UTF-8 artifact paths must be rejected");
        };

        assert!(error.to_string().contains("valid UTF-8"));
    }
}
